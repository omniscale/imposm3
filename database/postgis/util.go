package postgis

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
)

// disableDefaultSsl adds sslmode=disable to params
// when sslmode param and PGSSLMODE environment are both not set.
//
// Reason: PG will renegotiate encryption after 512MB by default, but
// Go's TLS does not suport renegotiation. Disable SSL to work around that.
// See: https://code.google.com/p/go/issues/detail?id=5742
// and ssl_renegotiation_limit on:
// http://www.postgresql.org/docs/9.1/static/runtime-config-connection.html

func disableDefaultSsl(params string) string {
	parts := strings.FieldsSeq(params)
	for p := range parts {
		if strings.HasPrefix(p, "sslmode=") {
			return params
		}
	}

	for _, v := range os.Environ() {
		if strings.HasPrefix(v, "PGSSLMODE=") {
			return params
		}
	}

	return params + " sslmode=disable"
}

func stripPrefixFromConnectionParams(params string) (string, string) {
	parts := strings.Fields(params)
	var prefix string
	for i, p := range parts {
		if strings.HasPrefix(p, "prefix=") {
			prefix = strings.Replace(p, "prefix=", "", 1)
			parts = append(parts[:i], parts[i+1:]...)
			params = strings.Join(parts, " ")
			break
		}
	}
	if prefix == "NONE" {
		return params, ""
	}

	if prefix == "" {
		// default
		prefix = "osm_"
	}
	if prefix[len(prefix)-1] != '_' {
		// always separated by _
		prefix = prefix + "_"
	}
	return params, prefix
}

func tableExists(tx *sql.Tx, schema, table string) (bool, error) {
	var exists bool
	sql := fmt.Sprintf(`SELECT EXISTS(SELECT * FROM information_schema.tables WHERE table_name='%s' AND table_schema='%s')`,
		table, schema)
	row := tx.QueryRow(sql)
	err := row.Scan(&exists)
	if err != nil {
		return false, err
	}
	return exists, nil
}

func dropTableIfExists(tx *sql.Tx, schema, table string) error {
	exists, err := tableExists(tx, schema, table)
	if err != nil {
		return err
	}
	if !exists {
		return nil
	}
	sqlStmt := fmt.Sprintf("SELECT DropGeometryTable('%s', '%s');",
		schema, table)
	row := tx.QueryRow(sqlStmt)
	var void any
	err = row.Scan(&void)
	if err != nil {
		return &SQLError{sqlStmt, err}
	}
	return nil
}

// rollbackIfTx rolls back a transaction that has not yet finished.
func rollbackIfTx(tx **sql.Tx) error {
	if *tx != nil {
		if err := (*tx).Rollback(); err != nil && !errors.Is(err, sql.ErrTxDone) {
			return fmt.Errorf("rolling back transaction: %w", err)
		}
	}
	return nil
}

// workerPool runs functions in n (worker) parallel goroutines.
// wait will return the first error or nil when all functions
// returned succesfull.
type workerPool struct {
	in   chan func() error
	ctx  context.Context
	fail context.CancelCauseFunc
	wg   sync.WaitGroup
}

func newWorkerPool(worker, tasks int) *workerPool {
	ctx, fail := context.WithCancelCause(context.Background())
	p := &workerPool{in: make(chan func() error, tasks), ctx: ctx, fail: fail}
	for range worker {
		p.wg.Go(func() {
			for f := range p.in {
				if p.ctx.Err() != nil {
					return
				}
				if err := f(); err != nil {
					p.fail(err)
					return
				}
			}
		})
	}
	return p
}

func (p *workerPool) wait() error {
	close(p.in)
	p.wg.Wait()
	err := context.Cause(p.ctx)
	p.fail(nil)
	return err
}
