package postgis

import (
	"database/sql"
	"fmt"
	"sync"
)

type TableTx interface {
	Begin(*sql.Tx) error
	Insert(row []any) error
	Delete(id int64) error
	End() error
	Commit() error
	Rollback() error
}

type bulkTableTx struct {
	Pg         *PostGIS
	Tx         *sql.Tx
	Table      string
	Spec       *TableSpec
	InsertStmt *sql.Stmt
	wg         *sync.WaitGroup
	rows       chan []any
	failed     chan struct{}
	err        error
	endOnce    sync.Once
}

func NewBulkTableTx(pg *PostGIS, spec *TableSpec) TableTx {
	tt := &bulkTableTx{
		Pg:     pg,
		Table:  spec.FullName,
		Spec:   spec,
		wg:     &sync.WaitGroup{},
		rows:   make(chan []any, 64),
		failed: make(chan struct{}),
	}
	return tt
}

func (tt *bulkTableTx) Begin(tx *sql.Tx) error {
	var err error
	if tx == nil {
		tx, err = tt.Pg.Db.Begin()
		if err != nil {
			return err
		}
	}
	tt.Tx = tx

	_, err = tx.Exec(fmt.Sprintf(`TRUNCATE TABLE "%s"."%s" RESTART IDENTITY`, tt.Pg.Config.ImportSchema, tt.Table))
	if err != nil {
		return err
	}

	stmt, err := tt.Tx.Prepare(tt.Spec.CopySQL())
	if err != nil {
		return tt.copyError(err)
	}
	tt.InsertStmt = stmt
	tt.wg.Add(1)
	go tt.loop()
	return nil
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

func (tt *bulkTableTx) loop() {
	defer tt.wg.Done()
	for row := range tt.rows {
		_, err := tt.InsertStmt.Exec(row...)
		if err != nil {
			// InsertStmt uses COPY so the error may not be related to this row.
			// Abort the import as the whole transaction is lost anyway.
			tt.failCopy(err)
			return
		}
	}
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
		if tt.InsertStmt != nil {
			if tt.err == nil {
				// COPY can report a buffered row error only when its stream is finished.
				if _, err := tt.InsertStmt.Exec(); err != nil {
					tt.failCopy(err)
				}
			}
			// Finish the COPY protocol before attempting a SQL rollback.
			if err := tt.InsertStmt.Close(); err != nil && tt.err == nil {
				tt.failCopy(err)
			}
		}
	})
	return tt.err
}

func (tt *bulkTableTx) Commit() error {
	if err := tt.End(); err != nil {
		return err
	}
	err := tt.Tx.Commit()
	if err != nil {
		return tt.copyError(err)
	}
	tt.Tx = nil
	return nil
}

func (tt *bulkTableTx) Rollback() error {
	tt.End()
	return rollbackIfTx(&tt.Tx)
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

func NewSynchronousTableTx(pg *PostGIS, tableName string, spec tableSpec) TableTx {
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
