package schemawatch

import (
	"context"
	"errors"
	"reflect"
	"regexp"
	"testing"

	"ariga.io/atlas/sql/mysql"
	"ariga.io/atlas/sql/schema"
)

func TestMatch(t *testing.T) {
	tests := []struct {
		name string
		cfg  Config
		want map[string]bool
	}{
		{"默认监控全部", Config{}, map[string]bool{"orders": true}},
		{"固定表或正则", Config{
			Tables:  []string{"member"},
			Include: []*regexp.Regexp{regexp.MustCompile(`^order_`)},
		}, map[string]bool{"member": true, "member_ext": false, "order_item": true}},
		{"排除优先", Config{
			Tables:  []string{"order_bak"},
			Exclude: []*regexp.Regexp{regexp.MustCompile(`_bak$`)},
		}, map[string]bool{"order_bak": false}},
	}
	for _, tt := range tests {
		w := &Watcher{cfg: tt.cfg}
		for table, want := range tt.want {
			if got := w.match(table); got != want {
				t.Errorf("%s: match(%q) = %v, want %v", tt.name, table, got, want)
			}
		}
	}
}

func newTestSchema(tables ...*schema.Table) *schema.Schema {
	return schema.New("db").AddTables(tables...)
}

func newOrders(autoInc int64, columns ...*schema.Column) *schema.Table {
	return schema.NewTable("orders").AddAttrs(&mysql.AutoIncrement{V: autoInc}).AddColumns(columns...)
}

func TestSetDefaults(t *testing.T) {
	tests := []struct {
		name     string
		in, want []EventType
	}{
		{"不传", nil, []EventType{EventTableAutoIncrement}},
		{"空切片", []EventType{}, []EventType{EventTableAutoIncrement}},
		{"传了就按传的来", []EventType{EventColumnComment}, []EventType{EventColumnComment}},
	}
	for _, tt := range tests {
		cfg := Config{ExcludeEvents: tt.in}
		cfg.setDefaults()
		if !reflect.DeepEqual(cfg.ExcludeEvents, tt.want) || cfg.Interval != defaultInterval {
			t.Errorf("%s: got %v %v, want %v", tt.name, cfg.ExcludeEvents, cfg.Interval, tt.want)
		}
	}
}

func TestCompare(t *testing.T) {
	ctx := context.Background()
	var (
		got        []string
		handlerErr error
	)
	w := &Watcher{differ: mysql.DefaultDiff, cfg: Config{
		ExcludeEvents: []EventType{EventTableAutoIncrement},
		Handler: func(_ context.Context, events []Event) error {
			got = nil
			for _, e := range events {
				got = append(got, string(e.Type)+":"+e.Table+"."+e.Name)
			}
			return handlerErr
		},
	}}
	check := func(step string, s *schema.Schema, want ...string) {
		t.Helper()
		got = nil
		if err := w.compare(ctx, s); !errors.Is(err, handlerErr) {
			t.Fatalf("%s: err = %v", step, err)
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("%s: events = %v, want %v", step, got, want)
		}
	}

	check("首次只记录基线", newTestSchema(newOrders(5, schema.NewIntColumn("id", "int"))))
	check("自增变化被排除", newTestSchema(newOrders(9, schema.NewIntColumn("id", "int"))))

	changed := func() *schema.Schema {
		return newTestSchema(
			newOrders(9, schema.NewIntColumn("id", "bigint").SetComment("主键"), schema.NewIntColumn("uid", "int")),
			schema.NewTable("member").AddColumns(schema.NewIntColumn("id", "int")),
		)
	}
	want := []string{"column_comment:orders.id", "column_modify:orders.id", "column_add:orders.uid", "table_add:member."}
	handlerErr = errors.New("handler failed")
	check("处理失败", changed(), want...)
	handlerErr = nil
	check("失败后重新触发", changed(), want...)
	check("无变化不触发", changed())

	s := changed()
	s.Tables[0].Columns[0].AddAttrs(&mysql.AutoIncrement{})
	check("字段自增属性变化", s, "column_modify:orders.id")
	check("删除表", newTestSchema(s.Tables[0]), "table_drop:member.")
}
