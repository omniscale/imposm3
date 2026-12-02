package postgis

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
)

func (tt *bulkTableTx) Begin(tx pgx.Tx) error {
	ctx := context.Background()
	if tx == nil {
		conn, err := pgx.ConnectConfig(ctx, tt.Pg.connConfig)
		if err != nil {
			return err
		}
		tt.conn = conn
		tx, err = conn.Begin(ctx)
		if err != nil {
			return err
		}
	}
	tt.tx = tx
	if err := registerPostGISTypes(ctx, tx.Conn()); err != nil {
		return err
	}
	table := pgx.Identifier{tt.Spec.Schema, tt.Table}
	if _, err := tx.Exec(ctx, "TRUNCATE TABLE "+table.Sanitize()+" RESTART IDENTITY"); err != nil {
		return err
	}
	tt.wg.Go(func() {
		if err := tt.copyBinaryRows(); err != nil {
			tt.failCopy(err)
		}
	})
	return nil
}

func (tt *bulkTableTx) copyBinaryRows() error {
	columns := make([]string, len(tt.Spec.Columns))
	for i, col := range tt.Spec.Columns {
		columns[i] = col.Name
	}
	source := pgx.CopyFromFunc(func() ([]any, error) {
		row, ok := <-tt.rows
		if !ok {
			return nil, nil
		}
		if len(row) != len(columns) {
			return nil, fmt.Errorf("expected %d COPY columns, got %d", len(columns), len(row))
		}
		return row, nil
	})
	table := pgx.Identifier{tt.Spec.Schema, tt.Table}
	_, err := tt.tx.CopyFrom(context.Background(), table, columns, source)
	return err
}
