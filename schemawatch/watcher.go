// Package schemawatch 定时检查 MySQL 库的表结构，发生变化时触发事件
package schemawatch

import (
	"context"
	"database/sql"
	"fmt"
	"regexp"
	"slices"
	"sync"
	"time"

	"ariga.io/atlas/sql/mysql"
	"ariga.io/atlas/sql/schema"
	"github.com/magic-lib/go-plat-utils/logs"
)

const defaultInterval = time.Minute

// Config 监控配置
type Config struct {
	Database string        // 监控的库名，为空则使用连接当前所在的库
	Interval time.Duration // 检查间隔，默认1分钟

	// Tables 和 Include 是“或”的关系，都为空表示监控全部表；Exclude 优先级最高
	Tables  []string         // 固定表名
	Include []*regexp.Regexp // 包含的表名正则
	Exclude []*regexp.Regexp // 排除的表名正则

	// ExcludeEvents 不触发的事件类型，为空时默认排除 EventTableAutoIncrement；
	// 不为空时完全按传入的来，仍要排除自增计数需自己加上
	ExcludeEvents []EventType

	// Handler 每次检查有变化时调用一次，events 为本次的全部变化。
	// 返回 error 时，本次变化会在下次检查时重新触发
	Handler func(ctx context.Context, events []Event) error
}

// Watcher 表结构监控
type Watcher struct {
	db        *sql.DB
	inspector schema.Inspector
	differ    schema.Differ
	cfg       Config

	mu sync.Mutex
	// shortcut: 基线只存在内存，进程停止期间的变化不会触发；需要时再持久化
	last *schema.Schema
}

// New 创建表结构监控
func New(db *sql.DB, cfg Config) (*Watcher, error) {
	if db == nil {
		return nil, fmt.Errorf("数据库连接不能为空")
	}
	if cfg.Handler == nil {
		return nil, fmt.Errorf("事件处理方法 Handler 不能为空")
	}
	cfg.setDefaults()
	drv, err := mysql.Open(db)
	if err != nil {
		return nil, fmt.Errorf("初始化 atlas 失败: %w", err)
	}
	return &Watcher{db: db, inspector: drv, differ: drv, cfg: cfg}, nil
}

// setDefaults 补上没有填写的配置
func (c *Config) setDefaults() {
	if c.Interval <= 0 {
		c.Interval = defaultInterval
	}
	if len(c.ExcludeEvents) == 0 {
		c.ExcludeEvents = []EventType{EventTableAutoIncrement} // 插入数据就会触发，默认排除
	}
}

// Run 按间隔循环检查，阻塞直到 ctx 结束；单次检查失败只记录日志，下次继续
func (w *Watcher) Run(ctx context.Context) {
	ticker := time.NewTicker(w.cfg.Interval)
	defer ticker.Stop()
	for {
		if err := w.Check(ctx); err != nil && ctx.Err() == nil {
			logs.CtxLogger(ctx).Error("schemawatch check error:", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// Check 立即检查一次；首次调用只记录基线，不触发事件
func (w *Watcher) Check(ctx context.Context) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	current, err := w.inspect(ctx)
	if err != nil {
		return err
	}
	return w.compare(ctx, current)
}

func (w *Watcher) compare(ctx context.Context, current *schema.Schema) error {
	if w.last == nil {
		w.last = current
		return nil
	}
	// 两边都来自数据库，必须声明已规范化，否则 atlas 会忽略外键自动创建的索引
	changes, err := w.differ.SchemaDiff(w.last, current, schema.DiffNormalized())
	if err != nil {
		return fmt.Errorf("比较表结构失败: %w", err)
	}
	events := append(toEvents(current.Name, changes), columnAttrEvents(w.last, current, changes)...)
	events = slices.DeleteFunc(events, func(e Event) bool {
		return slices.Contains(w.cfg.ExcludeEvents, e.Type)
	})
	if len(events) > 0 {
		if err := w.cfg.Handler(ctx, events); err != nil {
			return fmt.Errorf("处理表结构变化事件失败: %w", err)
		}
	}
	w.last = current
	return nil
}

// match 判断表是否需要监控
func (w *Watcher) match(table string) bool {
	hit := func(re *regexp.Regexp) bool { return re.MatchString(table) }
	if slices.ContainsFunc(w.cfg.Exclude, hit) {
		return false
	}
	if len(w.cfg.Tables) == 0 && len(w.cfg.Include) == 0 {
		return true
	}
	return slices.Contains(w.cfg.Tables, table) || slices.ContainsFunc(w.cfg.Include, hit)
}

// inspect 读取需要监控的表的当前结构
func (w *Watcher) inspect(ctx context.Context) (*schema.Schema, error) {
	tables, err := w.tableNames(ctx)
	if err != nil {
		return nil, fmt.Errorf("查询表名失败: %w", err)
	}
	opts := &schema.InspectOptions{Tables: tables}
	if len(tables) == 0 {
		opts.Mode = schema.InspectSchemas // Tables 为空时 atlas 会读取全部表
	}
	current, err := w.inspector.InspectSchema(ctx, w.cfg.Database, opts)
	if err != nil {
		return nil, fmt.Errorf("读取表结构失败: %w", err)
	}
	for _, t := range current.Tables {
		if len(t.Columns) == 0 { // 读取过程中表被删除，等下次检查，避免误报字段删除
			return nil, fmt.Errorf("读取表结构失败: 表 %s 在读取过程中发生变化", t.Name)
		}
	}
	return current, nil
}

func (w *Watcher) tableNames(ctx context.Context) ([]string, error) {
	rows, err := w.db.QueryContext(ctx, `
		SELECT TABLE_NAME FROM INFORMATION_SCHEMA.TABLES
		WHERE TABLE_SCHEMA = COALESCE(NULLIF(?, ''), DATABASE())
		  AND TABLE_TYPE = 'BASE TABLE'
	`, w.cfg.Database)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()

	var tables []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, err
		}
		if w.match(name) {
			tables = append(tables, name)
		}
	}
	return tables, rows.Err()
}
