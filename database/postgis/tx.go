package postgis

import (
	"context"
	"database/sql"
	"errors"
	"sync"

	"github.com/jackc/pgx/v5"
)

type TableTx interface {
	Insert(row []any) error
	Delete(id int64) error
	End() error
	Commit() error
	Rollback() error
}

type bulkTableTx struct {
	Pg    *PostGIS
	Table string
	Spec  *TableSpec

	conn *pgx.Conn
	tx   pgx.Tx

	wg      sync.WaitGroup
	rows    chan []any
	failed  chan struct{}
	err     error
	endOnce sync.Once
}

func NewBulkTableTx(pg *PostGIS, spec *TableSpec) *bulkTableTx {
	return &bulkTableTx{
		Pg:     pg,
		Table:  spec.FullName,
		Spec:   spec,
		rows:   make(chan []any, 64),
		failed: make(chan struct{}),
	}
}

func (tt *bulkTableTx) Insert(row []any) error {
	select {
	case <-tt.failed:
		return tt.err
	default:
	}
	select {
	case <-tt.failed:
		return tt.err
	case tt.rows <- row:
		return nil
	}
}

func (tt *bulkTableTx) copyError(err error) error {
	return &SQLInsertError{SQLError: SQLError{originalError: err}, operation: "COPY into", table: tt.Table}
}

func (tt *bulkTableTx) Delete(id int64) error {
	panic("unable to delete in bulkImport mode")
}

func (tt *bulkTableTx) failCopy(err error) {
	tt.err = tt.copyError(err)
	if tt.Pg.onError != nil {
		tt.Pg.onError(tt.err)
	}
	close(tt.failed)
}

func (tt *bulkTableTx) End() error {
	tt.endOnce.Do(func() {
		close(tt.rows)
		tt.wg.Wait()
	})
	return tt.err
}

func (tt *bulkTableTx) Commit() error {
	if err := tt.End(); err != nil {
		return err
	}
	ctx := context.Background()
	if err := tt.tx.Commit(ctx); err != nil {
		return tt.copyError(err)
	}
	tt.tx = nil
	if tt.conn != nil {
		return tt.conn.Close(ctx)
	}
	return nil
}

func (tt *bulkTableTx) Rollback() error {
	tt.End()
	ctx := context.Background()
	var err error
	if tt.tx != nil {
		err = tt.tx.Rollback(ctx)
		if errors.Is(err, pgx.ErrTxClosed) {
			err = nil
		}
		tt.tx = nil
	}
	if tt.conn != nil {
		err = errors.Join(err, tt.conn.Close(ctx))
	}
	return err
}

type syncTableTx struct {
	Pg         *PostGIS
	Tx         *sql.Tx
	Table      string
	Spec       tableSpec
	InsertStmt *sql.Stmt
	DeleteStmt *sql.Stmt
	InsertSQL  string
	DeleteSQL  string
}

type tableSpec interface {
	InsertSQL() string
	DeleteSQL() string
}

func NewSynchronousTableTx(pg *PostGIS, tableName string, spec tableSpec) *syncTableTx {
	tt := &syncTableTx{
		Pg:    pg,
		Table: tableName,
		Spec:  spec,
	}
	return tt
}

func (tt *syncTableTx) Begin(tx *sql.Tx) error {
	var err error
	if tx == nil {
		tx, err = tt.Pg.Db.Begin()
		if err != nil {
			return err
		}
	}
	tt.Tx = tx

	tt.InsertSQL = tt.Spec.InsertSQL()

	stmt, err := tt.Tx.Prepare(tt.InsertSQL)
	if err != nil {
		return &SQLError{tt.InsertSQL, err}
	}
	tt.InsertStmt = stmt

	tt.DeleteSQL = tt.Spec.DeleteSQL()
	stmt, err = tt.Tx.Prepare(tt.DeleteSQL)
	if err != nil {
		return &SQLError{tt.DeleteSQL, err}
	}
	tt.DeleteStmt = stmt

	return nil
}

func (tt *syncTableTx) Insert(row []any) error {
	_, err := tt.InsertStmt.Exec(row...)
	if err != nil {
		return &SQLInsertError{SQLError: SQLError{tt.InsertSQL, err}, operation: "insert into", table: tt.Table}
	}
	return nil
}

func (tt *syncTableTx) Delete(id int64) error {
	_, err := tt.DeleteStmt.Exec(id)
	if err != nil {
		return &SQLInsertError{SQLError: SQLError{tt.DeleteSQL, err}, operation: "delete from", table: tt.Table, osmID: &id}
	}
	return nil
}

func (tt *syncTableTx) End() error { return nil }

func (tt *syncTableTx) Commit() error {
	err := tt.Tx.Commit()
	if err != nil {
		return err
	}
	tt.Tx = nil
	return nil
}

func (tt *syncTableTx) Rollback() error {
	return rollbackIfTx(&tt.Tx)
}
