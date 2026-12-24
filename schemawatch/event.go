package schemawatch

import (
	"ariga.io/atlas/sql/mysql"
	"ariga.io/atlas/sql/schema"
)

// EventType 表结构变化类型
type EventType string

const (
	EventTableAdd           EventType = "table_add"
	EventTableDrop          EventType = "table_drop"
	EventTableAutoIncrement EventType = "table_auto_increment" // 自增计数增长，插入数据就会引起，ExcludeEvents 为空时默认排除
	EventTableComment       EventType = "table_comment"
	EventTableCharset       EventType = "table_charset"
	EventTableCollation     EventType = "table_collation"
	EventTableEngine        EventType = "table_engine"

	EventColumnAdd     EventType = "column_add"
	EventColumnDrop    EventType = "column_drop"
	EventColumnModify  EventType = "column_modify"  // 类型、可空、默认值、字符集、自增属性等变化
	EventColumnComment EventType = "column_comment" // 注释变化，与其他变化同时发生时会另有一个 column_modify

	EventPrimaryKeyAdd    EventType = "primary_key_add"
	EventPrimaryKeyDrop   EventType = "primary_key_drop"
	EventPrimaryKeyModify EventType = "primary_key_modify"

	EventIndexAdd    EventType = "index_add"
	EventIndexDrop   EventType = "index_drop"
	EventIndexModify EventType = "index_modify"

	EventForeignKeyAdd    EventType = "foreign_key_add"
	EventForeignKeyDrop   EventType = "foreign_key_drop"
	EventForeignKeyModify EventType = "foreign_key_modify"

	EventCheckAdd    EventType = "check_add"
	EventCheckDrop   EventType = "check_drop"
	EventCheckModify EventType = "check_modify"

	EventOther EventType = "other" // atlas 返回的其他变化
)

// Event 表结构变化事件
type Event struct {
	Type     EventType
	Database string
	Table    string
	Name     string        // 变化的字段、索引、外键或约束名，表级变化时为空
	Change   schema.Change // atlas 的原始变化，包含变化前后的完整定义
}

func toEvents(database string, changes []schema.Change) []Event {
	var events []Event
	add := func(table string, typ EventType, name string, c schema.Change) {
		events = append(events, Event{Type: typ, Database: database, Table: table, Name: name, Change: c})
	}
	for _, change := range changes {
		switch c := change.(type) {
		case *schema.AddTable:
			add(c.T.Name, EventTableAdd, "", c)
		case *schema.DropTable:
			add(c.T.Name, EventTableDrop, "", c)
		case *schema.ModifyTable:
			for _, sub := range c.Changes {
				if m, ok := sub.(*schema.ModifyColumn); ok {
					if m.Change.Is(schema.ChangeComment) {
						add(c.T.Name, EventColumnComment, m.To.Name, m)
					}
					if m.Change&^schema.ChangeComment != 0 {
						add(c.T.Name, EventColumnModify, m.To.Name, m)
					}
					continue
				}
				typ, name := classify(sub)
				add(c.T.Name, typ, name, sub)
			}
		}
	}
	return events
}

// classify 返回表内变化的事件类型和对象名
func classify(change schema.Change) (EventType, string) {
	switch c := change.(type) {
	case *schema.AddColumn:
		return EventColumnAdd, c.C.Name
	case *schema.DropColumn:
		return EventColumnDrop, c.C.Name
	case *schema.AddPrimaryKey:
		return EventPrimaryKeyAdd, c.P.Name
	case *schema.DropPrimaryKey:
		return EventPrimaryKeyDrop, c.P.Name
	case *schema.ModifyPrimaryKey:
		return EventPrimaryKeyModify, c.To.Name
	case *schema.AddIndex:
		return EventIndexAdd, c.I.Name
	case *schema.DropIndex:
		return EventIndexDrop, c.I.Name
	case *schema.ModifyIndex:
		return EventIndexModify, c.To.Name
	case *schema.AddForeignKey:
		return EventForeignKeyAdd, c.F.Symbol
	case *schema.DropForeignKey:
		return EventForeignKeyDrop, c.F.Symbol
	case *schema.ModifyForeignKey:
		return EventForeignKeyModify, c.To.Symbol
	case *schema.AddCheck:
		return EventCheckAdd, c.C.Name
	case *schema.DropCheck:
		return EventCheckDrop, c.C.Name
	case *schema.ModifyCheck:
		return EventCheckModify, c.To.Name
	case *schema.AddAttr:
		return attrEventType(c.A), ""
	case *schema.ModifyAttr:
		return attrEventType(c.To), ""
	default:
		return EventOther, ""
	}
}

func attrEventType(attr schema.Attr) EventType {
	switch attr.(type) {
	case *mysql.AutoIncrement:
		return EventTableAutoIncrement
	case *schema.Comment:
		return EventTableComment
	case *schema.Charset:
		return EventTableCharset
	case *schema.Collation:
		return EventTableCollation
	case *mysql.Engine:
		return EventTableEngine
	default:
		return EventOther
	}
}

// columnAttrEvents 补充 atlas 不比较的字段属性：AUTO_INCREMENT 和 ON UPDATE
func columnAttrEvents(from, to *schema.Schema, changes []schema.Change) []Event {
	reported := make(map[*schema.Column]bool) // 已有 column_modify 的字段不重复触发
	for _, change := range changes {
		if t, ok := change.(*schema.ModifyTable); ok {
			for _, sub := range t.Changes {
				if m, ok := sub.(*schema.ModifyColumn); ok && m.Change&^schema.ChangeComment != 0 {
					reported[m.To] = true
				}
			}
		}
	}
	var events []Event
	for _, t2 := range to.Tables {
		t1, ok := from.Table(t2.Name)
		if !ok {
			continue
		}
		for _, c2 := range t2.Columns {
			c1, ok := t1.Column(c2.Name)
			if !ok || reported[c2] {
				continue
			}
			auto1, onUpdate1 := columnAttrs(c1)
			auto2, onUpdate2 := columnAttrs(c2)
			if auto1 != auto2 || onUpdate1 != onUpdate2 {
				events = append(events, Event{
					Type: EventColumnModify, Database: to.Name, Table: t2.Name, Name: c2.Name,
					Change: &schema.ModifyColumn{From: c1, To: c2, Change: schema.ChangeAttr},
				})
			}
		}
	}
	return events
}

func columnAttrs(c *schema.Column) (autoIncrement bool, onUpdate string) {
	for _, attr := range c.Attrs {
		switch a := attr.(type) {
		case *mysql.AutoIncrement:
			autoIncrement = true
		case *mysql.OnUpdate:
			onUpdate = a.A
		}
	}
	return autoIncrement, onUpdate
}
