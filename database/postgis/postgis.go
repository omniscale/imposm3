package postgis

import (
	"context"
	"database/sql"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/stdlib"
	osm "github.com/omniscale/go-osm/v3"
	"github.com/omniscale/imposm3/database"
	"github.com/omniscale/imposm3/geom"
	"github.com/omniscale/imposm3/log"
	"github.com/omniscale/imposm3/mapping"
	"github.com/omniscale/imposm3/mapping/config"
	"github.com/pkg/errors"
)

type SQLError struct {
	query         string
	originalError error
}

func (e *SQLError) Error() string {
	return fmt.Sprintf("SQL Error: %s in query %s", e.databaseMessage(), quoteSQLDiagnostic(e.query))
}

func (e *SQLError) Unwrap() error { return e.originalError }

func (e *SQLError) databaseMessage() string {
	var pgErr *pgconn.PgError
	if errors.As(e.originalError, &pgErr) {
		return quoteSQLDiagnostic(pgErr.Message) + " (SQLSTATE " + quoteSQLDiagnostic(pgErr.Code) + ")"
	}
	return quoteSQLDiagnostic(e.originalError.Error())
}

type SQLInsertError struct {
	SQLError
	operation string
	table     string
	osmID     *int64
}

func (e *SQLInsertError) Error() string {
	id := ""
	if e.osmID != nil {
		id = fmt.Sprintf(" (osm_id=%d)", *e.osmID)
	}
	return fmt.Sprintf("%s %s%s: %s", e.operation, quoteSQLDiagnostic(e.table), id, e.databaseMessage())
}

func quoteSQLDiagnostic(s string) string {
	const headBytes, tailBytes = 768, 256
	if len(s) > headBytes+tailBytes {
		headEnd, tailStart := headBytes, len(s)-tailBytes
		for headEnd > 0 && !utf8.RuneStart(s[headEnd]) {
			headEnd--
		}
		for tailStart < len(s) && !utf8.RuneStart(s[tailStart]) {
			tailStart++
		}
		s = s[:headEnd] + "..." + s[tailStart:]
	}
	return strconv.Quote(s)
}

func createTable(tx *sql.Tx, spec TableSpec) error {
	var sql string
	var err error

	err = dropTableIfExists(tx, spec.Schema, spec.FullName)
	if err != nil {
		return err
	}

	sql = spec.CreateTableSQL()
	_, err = tx.Exec(sql)
	if err != nil {
		return &SQLError{sql, err}
	}

	err = addGeometryColumn(tx, spec.FullName, spec)
	if err != nil {
		return err
	}
	return nil
}

func addGeometryColumn(tx *sql.Tx, tableName string, spec TableSpec) error {
	colName := ""
	for _, col := range spec.Columns {
		if col.Type.Name() == "GEOMETRY" {
			colName = col.Name
			break
		}
	}

	if colName == "" {
		return nil
	}

	geomType := strings.ToUpper(spec.GeometryType)
	if geomType == "POLYGON" {
		geomType = "GEOMETRY" // for multipolygon support
	}
	sql := fmt.Sprintf("SELECT AddGeometryColumn('%s', '%s', '%s', '%d', '%s', 2);",
		spec.Schema, tableName, colName, spec.Srid, geomType)
	row := tx.QueryRow(sql)
	var void any
	err := row.Scan(&void)
	if err != nil {
		return &SQLError{sql, err}
	}
	return nil
}

func (pg *PostGIS) createSchema(schema string) error {
	var sql string
	var err error

	if schema == "public" {
		return nil
	}

	sql = fmt.Sprintf("SELECT EXISTS(SELECT schema_name FROM information_schema.schemata WHERE schema_name = '%s');",
		schema)
	row := pg.Db.QueryRow(sql)
	var exists bool
	err = row.Scan(&exists)
	if err != nil {
		return &SQLError{sql, err}
	}
	if exists {
		return nil
	}

	sql = fmt.Sprintf("CREATE SCHEMA \"%s\"", schema)
	_, err = pg.Db.Exec(sql)
	if err != nil {
		return &SQLError{sql, err}
	}
	return nil
}

// Init creates schema and tables, drops existing data.
func (pg *PostGIS) Init() error {
	if err := pg.createSchema(pg.Config.ImportSchema); err != nil {
		return err
	}

	tx, err := pg.Db.Begin()
	if err != nil {
		return err
	}
	defer rollbackIfTx(&tx)
	for _, spec := range pg.Tables {
		if err := createTable(tx, *spec); err != nil {
			return err
		}
	}
	err = tx.Commit()
	if err != nil {
		return err
	}
	tx = nil
	return nil
}

func (pg *PostGIS) indexJobs(tableName string, columns []ColumnSpec, generalizedTable bool) []func() error {
	var jobs []func() error
	add := func(description, sql string) {
		jobs = append(jobs, func() error {
			defer log.Step(description)()
			_, err := pg.Db.Exec(sql)
			return errors.Wrapf(err, "creating index on %s", tableName)
		})
	}

	foundIDCol := false
	for _, cs := range columns {
		if cs.Name == "id" {
			foundIDCol = true
		}
	}

	for _, col := range columns {
		if col.Type.Name() == "GEOMETRY" {
			sql := fmt.Sprintf(`CREATE INDEX "%s_geom" ON "%s"."%s" USING GIST ("%s")`,
				tableName, pg.Config.ImportSchema, tableName, col.Name)
			add(fmt.Sprintf("Creating geometry index on %s", tableName), sql)
		}
		if col.FieldType.Name == "id" && (foundIDCol || generalizedTable) {
			// Create index for OSM ID required for diff updates, but only if
			// the table does have an `id` column.
			// The explicit `id` column prevented the creation of our composite
			// PRIMARY KEY index of id (serial) and OSM ID.
			// Generalized tables also do not have a PRIMARY KEY.
			sql := fmt.Sprintf(`CREATE INDEX "%s_%s_idx" ON "%s"."%s" USING BTREE ("%s")`,
				tableName, col.Name, pg.Config.ImportSchema, tableName, col.Name)
			add(fmt.Sprintf("Creating OSM ID index on %s", tableName), sql)
		}
	}
	return jobs
}

func (pg *PostGIS) GeneralizeUpdates() error {
	finished := log.Step("Updating generalized tables")
	for _, table := range pg.sortedGeneralizedTables() {
		if ids, ok := pg.updatedIDs[table]; ok {
			for _, id := range ids {
				if err := pg.txRouter.insertElement(table, id, []any{id}); err != nil {
					return err
				}
			}
		}
	}
	pg.updatedIDs = make(map[string][]int64) // reset for multiple diff imports in same tx
	finished()
	return nil
}

func (pg *PostGIS) generalizeTable(table *GeneralizedTableSpec) error {
	sourceTable := table.sourceTableName()
	defer log.Step(fmt.Sprintf("Generalizing %s into %s",
		sourceTable, table.FullName))()

	tx, err := pg.Db.Begin()
	if err != nil {
		return err
	}
	defer rollbackIfTx(&tx)

	var where string
	if table.Where != "" {
		where = " WHERE " + table.Where
	}
	var cols []string

	for _, col := range table.Source.Columns {
		cols = append(cols, col.Type.GeneralizeSQL(&col, table))
	}

	if err := dropTableIfExists(tx, pg.Config.ImportSchema, table.FullName); err != nil {
		return errors.Wrap(err, "dropping existing table")
	}

	columnSQL := strings.Join(cols, ",\n")

	sql := fmt.Sprintf(`CREATE TABLE "%s"."%s" AS (SELECT %s FROM "%s"."%s"%s)`,
		pg.Config.ImportSchema, table.FullName, columnSQL, pg.Config.ImportSchema,
		sourceTable, where)

	_, err = tx.Exec(sql)
	if err != nil {
		return &SQLError{sql, err}
	}

	err = tx.Commit()
	if err != nil {
		return errors.Wrapf(err, "commiting tx for generalizes table %q", table.FullName)
	}
	tx = nil // set nil to prevent rollback
	return nil
}

func (pg *PostGIS) clusterTable(tableName string, srid int, columns []ColumnSpec) error {
	for _, col := range columns {
		if col.Type.Name() == "GEOMETRY" {
			step := log.Step(fmt.Sprintf("Indexing %q on geohash", tableName))
			sql := fmt.Sprintf(`CREATE INDEX "%s_geom_geohash" ON "%s"."%s" (ST_GeoHash(ST_Transform(ST_SetSRID(Box2D(%s), %d), 4326)))`,
				tableName, pg.Config.ImportSchema, tableName, col.Name, srid)
			_, err := pg.Db.Exec(sql)
			step()
			if err != nil {
				return errors.Wrapf(err, "indexing %q on geohash", tableName)
			}

			step = log.Step(fmt.Sprintf("Clustering %q on geohash", tableName))
			sql = fmt.Sprintf(`CLUSTER "%s_geom_geohash" ON "%s"."%s"`,
				tableName, pg.Config.ImportSchema, tableName)
			_, err = pg.Db.Exec(sql)
			step()
			if err != nil {
				return errors.Wrapf(err, "clusering %q on geohash", tableName)
			}
			break
		}
	}

	step := log.Step(fmt.Sprintf("Analysing %q", tableName))
	sql := fmt.Sprintf(`ANALYSE "%s"."%s"`,
		pg.Config.ImportSchema, tableName)
	_, err := pg.Db.Exec(sql)
	step()
	if err != nil {
		return errors.Wrapf(err, "analyzing %q", tableName)
	}

	return nil
}

type PostGIS struct {
	onError                 func(error) // reports asynchronous COPY failures during bulk imports
	Db                      *sql.DB
	connConfig              *pgx.ConnConfig
	Config                  database.Config
	Tables                  map[string]*TableSpec
	GeneralizedTables       map[string]*GeneralizedTableSpec
	Prefix                  string
	txRouter                *TxRouter
	updateGeneralizedTables bool

	updateIDsMu sync.Mutex
	updatedIDs  map[string][]int64
}

func (pg *PostGIS) InsertPoint(elem osm.Element, geom geom.Geometry, matches []mapping.Match) error {
	for _, match := range matches {
		row := match.Row(&elem, &geom)
		if err := pg.txRouter.insertElement(match.Table.Name, elem.ID, row); err != nil {
			return err
		}
	}
	return nil
}

func (pg *PostGIS) InsertLineString(elem osm.Element, geom geom.Geometry, matches []mapping.Match) error {
	for _, match := range matches {
		row := match.Row(&elem, &geom)
		if err := pg.txRouter.insertElement(match.Table.Name, elem.ID, row); err != nil {
			return err
		}
	}
	if pg.updateGeneralizedTables {
		genMatches := pg.generalizedFromMatches(matches)
		if len(genMatches) > 0 {
			pg.updateIDsMu.Lock()
			for _, generalizedTable := range genMatches {
				pg.updatedIDs[generalizedTable.Name] = append(pg.updatedIDs[generalizedTable.Name], elem.ID)

			}
			pg.updateIDsMu.Unlock()
		}
	}
	return nil
}

func (pg *PostGIS) InsertPolygon(elem osm.Element, geom geom.Geometry, matches []mapping.Match) error {
	for _, match := range matches {
		row := match.Row(&elem, &geom)
		if err := pg.txRouter.insertElement(match.Table.Name, elem.ID, row); err != nil {
			return err
		}
	}
	if pg.updateGeneralizedTables {
		genMatches := pg.generalizedFromMatches(matches)
		if len(genMatches) > 0 {
			pg.updateIDsMu.Lock()
			for _, generalizedTable := range genMatches {
				pg.updatedIDs[generalizedTable.Name] = append(pg.updatedIDs[generalizedTable.Name], elem.ID)

			}
			pg.updateIDsMu.Unlock()
		}
	}
	return nil
}

func (pg *PostGIS) InsertRelationMember(rel osm.Relation, m osm.Member, mi int, geom geom.Geometry, matches []mapping.Match) error {
	for _, match := range matches {
		row := match.MemberRow(&rel, &m, mi, &geom)
		if err := pg.txRouter.insertElement(match.Table.Name, rel.ID, row); err != nil {
			return err
		}
	}
	if pg.updateGeneralizedTables {
		genMatches := pg.generalizedFromMatches(matches)
		if len(genMatches) > 0 {
			pg.updateIDsMu.Lock()
			for _, generalizedTable := range genMatches {
				pg.updatedIDs[generalizedTable.Name] = append(pg.updatedIDs[generalizedTable.Name], rel.ID)

			}
			pg.updateIDsMu.Unlock()
		}
	}
	return nil
}

func (pg *PostGIS) Delete(id int64, matches []mapping.Match) error {
	for _, match := range matches {
		if err := pg.txRouter.Delete(match.Table.Name, id); err != nil {
			return err
		}
	}
	if pg.updateGeneralizedTables {
		for _, generalizedTable := range pg.generalizedFromMatches(matches) {
			if err := pg.txRouter.Delete(generalizedTable.Name, id); err != nil {
				return err
			}
		}
	}
	return nil
}

func (pg *PostGIS) generalizedFromMatches(matches []mapping.Match) []*GeneralizedTableSpec {
	generalizedTables := []*GeneralizedTableSpec{}
	for _, match := range matches {
		tbl := pg.Tables[match.Table.Name]
		generalizedTables = append(generalizedTables, tbl.Generalizations...)
	}
	return generalizedTables
}

func (pg *PostGIS) sortedGeneralizedTables() []string {
	added := map[string]bool{}
	sorted := []string{}

	for len(pg.GeneralizedTables) > len(sorted) {
		for _, tbl := range pg.GeneralizedTables {
			if _, ok := added[tbl.Name]; !ok {
				if tbl.SourceGeneralized == nil || added[tbl.SourceGeneralized.Name] {
					added[tbl.Name] = true
					sorted = append(sorted, tbl.Name)
				}
			}
		}
	}
	return sorted
}

func (pg *PostGIS) EnableGeneralizeUpdates() {
	pg.updateGeneralizedTables = true
	pg.updatedIDs = make(map[string][]int64)
}

func (pg *PostGIS) Begin() error {
	var err error
	pg.txRouter, err = newTxRouter(pg, false)
	return err
}

func (pg *PostGIS) SetErrorHandler(fail func(error)) { pg.onError = fail }

func (pg *PostGIS) BeginBulk() error {
	var err error
	pg.txRouter, err = newTxRouter(pg, true)
	return err
}

func (pg *PostGIS) Abort() error {
	if pg.txRouter != nil {
		return pg.txRouter.Abort()
	}
	return nil
}

func (pg *PostGIS) End() error {
	if pg.txRouter != nil {
		return pg.txRouter.End()
	}
	return nil
}

func (pg *PostGIS) Close() error {
	return pg.Db.Close()
}

func New(conf database.Config, m *config.Mapping) (database.DB, error) {
	db := &PostGIS{}

	db.Tables = make(map[string]*TableSpec)
	db.GeneralizedTables = make(map[string]*GeneralizedTableSpec)

	db.Config = conf

	var err error
	db.connConfig, db.Prefix, err = parseConnectionConfig(conf.ConnectionParams)
	if err != nil {
		return nil, err
	}

	for name, table := range m.Tables {
		db.Tables[name], err = NewTableSpec(db, table)
		if err != nil {
			return nil, errors.Wrapf(err, "creating table spec for %q", name)
		}
	}
	for name, table := range m.GeneralizedTables {
		db.GeneralizedTables[name] = NewGeneralizedTableSpec(db, table)
	}
	if err := db.prepareGeneralizedTableSources(); err != nil {
		return nil, errors.Wrap(err, "preparing generalized table sources")
	}

	db.Db = stdlib.OpenDB(*db.connConfig, stdlib.OptionAfterConnect(func(ctx context.Context, conn *pgx.Conn) error {
		if err := registerPostGISTypes(ctx, conn); err != nil {
			// database/sql takes ownership only after this callback succeeds.
			_ = conn.Close(ctx)
			return err
		}
		return nil
	}))
	if err := db.Db.Ping(); err != nil {
		db.Db.Close()
		return nil, errors.Wrap(err, "opening Postgres DB")
	}
	return db, nil
}

// Resolve each table's direct source for imports and its base table for diff updates.
func (pg *PostGIS) prepareGeneralizedTableSources() error {
	var ready []*GeneralizedTableSpec
	for name, table := range pg.GeneralizedTables {
		if source, ok := pg.Tables[table.SourceName]; ok {
			table.Source = source
			ready = append(ready, table)
		} else if source, ok := pg.GeneralizedTables[table.SourceName]; ok {
			table.SourceGeneralized = source
			source.Generalizations = append(source.Generalizations, table)
		} else {
			return errors.Errorf("missing source %q for generalized table %q",
				table.SourceName, name)
		}
	}

	for i := 0; i < len(ready); i++ {
		table := ready[i]
		table.Source.Generalizations = append(table.Source.Generalizations, table)
		for _, child := range table.Generalizations {
			child.Source = table.Source
			ready = append(ready, child)
		}
	}
	if len(ready) != len(pg.GeneralizedTables) {
		return errors.New("cyclic generalized table sources")
	}
	return nil
}

func init() {
	database.Register("postgres", New)
	database.Register("postgis", New)
}
