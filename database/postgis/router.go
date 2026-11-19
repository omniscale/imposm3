package postgis

import (
	"database/sql"

	"github.com/pkg/errors"
)

// TxRouter routes inserts/deletes to TableTx
type TxRouter struct {
	Tables map[string]TableTx
	tx     *sql.Tx
}

func newTxRouter(pg *PostGIS, bulkImport bool) (*TxRouter, error) {
	txr := TxRouter{
		Tables: make(map[string]TableTx),
	}

	if bulkImport {
		for tableName, table := range pg.Tables {
			tt := NewBulkTableTx(pg, table)
			err := tt.Begin(nil)
			if err != nil {
				return nil, err
			}
			txr.Tables[tableName] = tt
		}
	} else {
		tx, err := pg.Db.Begin()
		if err != nil {
			return nil, errors.Wrap(err, "begin postgis transaction")
		}
		txr.tx = tx
		for tableName, table := range pg.Tables {
			tt := NewSynchronousTableTx(pg, table.FullName, table)
			err := tt.Begin(tx)
			if err != nil {
				return nil, errors.Wrapf(err, "begin postgis transaction for table %s", quoteSQLDiagnostic(table.FullName))
			}
			txr.Tables[tableName] = tt
		}
		for tableName, table := range pg.GeneralizedTables {
			tt := NewSynchronousTableTx(pg, table.FullName, table)
			err := tt.Begin(tx)
			if err != nil {
				return nil, errors.Wrapf(err, "begin postgis transaction for generalized table %s", quoteSQLDiagnostic(table.FullName))
			}
			txr.Tables[tableName] = tt
		}
	}

	return &txr, nil
}

func (txr *TxRouter) End() error {
	if txr.tx != nil {
		for _, tt := range txr.Tables {
			tt.End()
		}
		return txr.tx.Commit()
	}

	for _, tt := range txr.Tables {
		if err := tt.Commit(); err != nil {
			return err
		}
	}
	return nil
}

func (txr *TxRouter) Abort() error {
	if txr.tx != nil {
		for _, tt := range txr.Tables {
			tt.End()
		}
		return txr.tx.Rollback()
	}
	for _, tt := range txr.Tables {
		tt.Rollback()
	}
	return nil
}

func (txr *TxRouter) Insert(table string, row []any) error {
	tt, ok := txr.Tables[table]
	if !ok {
		return errors.New("Insert into unknown table " + quoteSQLDiagnostic(table))
	}
	return tt.Insert(row)
}

func (txr *TxRouter) insertElement(table string, id int64, row []any) error {
	err := txr.Insert(table, row)
	if insertErr, ok := err.(*SQLInsertError); ok {
		withID := *insertErr
		withID.osmID = new(id)
		return &withID
	}
	return err
}

func (txr *TxRouter) Delete(table string, id int64) error {
	tt, ok := txr.Tables[table]
	if !ok {
		return errors.Errorf("Delete osm_id=%d from unknown table %s", id, quoteSQLDiagnostic(table))
	}
	return tt.Delete(id)
}
