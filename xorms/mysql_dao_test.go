package xorms

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"slices"
	"sync"
	"testing"
	"time"

	"xorm.io/xorm"
	"xorm.io/xorm/core"
)

// fakeDB 假数据库，记录已生效的语句、事务内的查询以及提交和回滚次数
type fakeDB struct {
	mu                 sync.Mutex
	commits, rollbacks int
	applied            []string // 已提交或自动提交的语句
	txQueries          int
}

// fakeConn 单个连接，事务中的语句在提交后才生效
type fakeConn struct {
	db      *fakeDB
	inTx    bool
	pending []string
}

func (d *fakeDB) Connect(context.Context) (driver.Conn, error) { return &fakeConn{db: d}, nil }
func (d *fakeDB) Driver() driver.Driver                        { return nil }

func (c *fakeConn) Prepare(string) (driver.Stmt, error) { return nil, errors.New("not supported") }
func (c *fakeConn) Close() error                        { return nil }
func (c *fakeConn) Begin() (driver.Tx, error)           { c.inTx = true; return c, nil }

func (c *fakeConn) ExecContext(_ context.Context, query string, _ []driver.NamedValue) (driver.Result, error) {
	if c.inTx {
		c.pending = append(c.pending, query)
		return driver.RowsAffected(1), nil
	}
	c.db.mu.Lock()
	defer c.db.mu.Unlock()
	c.db.applied = append(c.db.applied, query)
	return driver.RowsAffected(1), nil
}

func (c *fakeConn) QueryContext(context.Context, string, []driver.NamedValue) (driver.Rows, error) {
	if c.inTx {
		c.db.mu.Lock()
		defer c.db.mu.Unlock()
		c.db.txQueries++
	}
	return fakeRows{}, nil
}

func (c *fakeConn) Commit() error {
	c.db.mu.Lock()
	defer c.db.mu.Unlock()
	c.db.commits++
	c.db.applied = append(c.db.applied, c.pending...)
	c.inTx, c.pending = false, nil
	return nil
}

func (c *fakeConn) Rollback() error {
	c.db.mu.Lock()
	defer c.db.mu.Unlock()
	c.db.rollbacks++
	c.inTx, c.pending = false, nil
	return nil
}

type fakeRows struct{}

func (fakeRows) Columns() []string         { return []string{"id"} }
func (fakeRows) Close() error              { return nil }
func (fakeRows) Next([]driver.Value) error { return io.EOF }

func newFakeDao(t *testing.T) (*Dao, *fakeDB) {
	t.Helper()
	db := &fakeDB{}
	engine, err := xorm.NewEngineWithDB("mysql", "root@tcp(127.0.0.1:3306)/test", core.FromDB(sql.OpenDB(db)))
	if err != nil {
		t.Fatal(err)
	}
	return &Dao{engine: engine}, db
}

func mustPanic(t *testing.T, fn func()) {
	t.Helper()
	defer func() {
		if recover() == nil {
			t.Error("panic 应继续向上抛出")
		}
	}()
	fn()
}

func TestTransActionPanic(t *testing.T) {
	m, db := newFakeDao(t)
	mustPanic(t, func() {
		_ = m.TransAction(func(*xorm.Session) error { panic("callback panic") })
	})

	if !m.daoSessionLock.TryLock() {
		t.Fatal("回调 panic 后锁未释放")
	}
	m.daoSessionLock.Unlock()
	if m.daoSession != nil {
		t.Fatal("回调 panic 后 daoSession 未清空")
	}
	if db.rollbacks != 1 || db.commits != 0 {
		t.Fatalf("回调 panic 后应回滚: commits=%d rollbacks=%d", db.commits, db.rollbacks)
	}

	if err := m.TransAction(func(*xorm.Session) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if db.commits != 1 {
		t.Fatalf("后续事务应正常提交: commits=%d", db.commits)
	}
}

// TestTransactionConcurrent 所有事务同时打开，一半回滚，期间共用的 Dao 直接写入不受影响
func TestTransactionConcurrent(t *testing.T) {
	const n = 20
	m, db := newFakeDao(t)
	errRollback := errors.New("rollback")

	var wg, opened sync.WaitGroup
	opened.Add(n)
	allOpened := make(chan struct{})
	go func() { opened.Wait(); close(allOpened) }()

	var want []string
	for i := range n {
		txSql, plainSql := fmt.Sprintf("UPDATE tx_%d", i), fmt.Sprintf("UPDATE plain_%d", i)
		want = append(want, plainSql)
		if i%2 == 0 {
			want = append(want, txSql)
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			err := m.Transaction(func(tx *Dao) error {
				opened.Done()
				select { // 事务若互相排队，这里会超时
				case <-allOpened:
				case <-time.After(5 * time.Second):
					return errors.New("事务没有并行执行")
				}
				if _, err := tx.SqlExec(txSql); err != nil {
					return err
				}
				if _, err := m.SqlExec(plainSql); err != nil {
					return err
				}
				if i%2 != 0 {
					return errRollback
				}
				return nil
			})
			if i%2 == 0 && err != nil || i%2 != 0 && !errors.Is(err, errRollback) {
				t.Errorf("事务 %d: err = %v", i, err)
			}
		}()
	}
	wg.Wait()

	slices.Sort(want)
	slices.Sort(db.applied)
	if !slices.Equal(db.applied, want) {
		t.Errorf("生效的语句不符合预期:\ngot  %v\nwant %v", db.applied, want)
	}
	if db.commits != n/2 || db.rollbacks != n/2 {
		t.Errorf("commits=%d rollbacks=%d", db.commits, db.rollbacks)
	}
}

func TestTransaction(t *testing.T) {
	m, db := newFakeDao(t)
	type order struct {
		Id int64
	}
	err := m.Transaction(func(tx *Dao) error {
		if _, err := tx.SqlQuery("SELECT id FROM `order`"); err != nil {
			return err
		}
		if _, err := tx.GetListByMap(map[string]any{"id": 1}, new(order)); err != nil {
			return err
		}
		if tx.Transaction(func(*Dao) error { return nil }) == nil {
			t.Error("Transaction 嵌套应返回错误")
		}
		if tx.TransAction(func(*xorm.Session) error { return nil }) == nil {
			t.Error("TransAction 嵌套应返回错误")
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if db.txQueries != 2 {
		t.Errorf("事务内的查询应走事务连接: txQueries=%d", db.txQueries)
	}

	mustPanic(t, func() {
		_ = m.Transaction(func(*Dao) error { panic("callback panic") })
	})
	if db.commits != 1 || db.rollbacks != 1 {
		t.Errorf("commits=%d rollbacks=%d", db.commits, db.rollbacks)
	}
}
