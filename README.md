# go-plat-mysql
database: mysql




./mysql-tools --tool-type=import --json-config=./import.json

## schemawatch：表结构变化监控

定时读取表结构并与上一次比较，有变化时调用 `Handler`。

### 完整示例

```go
package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"regexp"
	"time"

	"ariga.io/atlas/sql/schema"
	_ "github.com/go-sql-driver/mysql"
	"github.com/magic-lib/go-plat-mysql/schemawatch"
	"github.com/magic-lib/go-plat-mysql/sqlcomm"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	// DSN 从环境变量读取，不要写进代码
	db, err := sqlcomm.MysqlConnect(os.Getenv("MYSQL_DSN"), 5*time.Second)
	if err != nil {
		log.Fatal("连接数据库失败") // err 里带有完整 DSN（含密码），不要直接打印
	}
	defer db.Close()

	w, err := schemawatch.New(db, schemawatch.Config{
		Interval: time.Minute,
		Tables:   []string{"member"},
		Include:  []*regexp.Regexp{regexp.MustCompile(`^order_`)},
		Exclude:  []*regexp.Regexp{regexp.MustCompile(`_bak$`)},
		ExcludeEvents: []schemawatch.EventType{
			schemawatch.EventTableAutoIncrement, // 插入数据就会触发；整个 ExcludeEvents 不填时默认排除它，填了就要自己写上
			schemawatch.EventColumnComment,
		},
		Handler: onSchemaChange,
	})
	if err != nil {
		log.Fatal(err)
	}
	w.Run(ctx) // 阻塞到 ctx 结束；在已有服务里用 go w.Run(ctx)
}

func onSchemaChange(ctx context.Context, events []schemawatch.Event) error {
	for _, e := range events {
		log.Printf("[%s] %s.%s %s", e.Type, e.Database, e.Table, e.Name)

		// 需要变化前后的详情时，按类型取原始变化
		if c, ok := e.Change.(*schema.ModifyColumn); ok {
			log.Printf("  类型 %s -> %s", c.From.Type.Raw, c.To.Type.Raw)
		}
	}
	return nil
}
```

把 `order_item.name` 从 `varchar(20)` 改成 `varchar(50)` 时输出（省略日志时间）：

```
[column_modify] mydb.order_item name
  类型 varchar(20) -> varchar(50)
```

### 配置项

| 字段 | 作用 | 不填时 |
|---|---|---|
| `Database` | 监控的库名 | 用连接当前所在的库 |
| `Interval` | 检查间隔 | 1 分钟 |
| `Tables` | 固定表名 | 和 `Include` 都不填时监控全部表 |
| `Include` | 包含的表名正则，与 `Tables` 命中一个即可 | 同上 |
| `Exclude` | 排除的表名正则，优先级最高 | 不排除 |
| `ExcludeEvents` | 不触发的事件类型，全部类型见 `schemawatch/event.go`。填了就完全按填的来，仍要排除自增计数需自己写上 `EventTableAutoIncrement` | 只排除 `EventTableAutoIncrement` |
| `Handler` | 处理变化的方法 | 必填 |

### 运行方式

- `w.Run(ctx)`：启动时先检查一次，之后按间隔循环；单次检查失败只记日志，下次继续。
- `w.Check(ctx)`：只检查一次并返回错误，适合接入已有的定时任务。要一直用同一个 `w`，重新 `New` 会丢掉上次的结构。

### 注意事项

- 第一次检查只记录当前结构，不触发事件；服务重启后会重新记录，停机期间的变化不会通知。
- `Handler` 返回 error 时，这批变化下次检查会重新触发，处理逻辑要能接受重复。
- `Handler` 执行期间不会进行下一次检查，耗时操作建议异步处理；不要在 `Handler` 里调用 `w.Check`，会死锁。
- 多实例部署时每个实例都会触发，需要自行去重，或只让一个实例运行。
- 表或字段改名显示为“删除 + 新增”；只调整字段顺序不会触发。
- MySQL 8.0 默认会缓存自增计数，`table_auto_increment` 事件最多可能晚 24 小时。
- 数据库账号需要有被监控表的 `SELECT` 权限。
