package test

import (
	"bytes"
	"database/sql"
	"errors"
	"os"
	"strconv"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	osm "github.com/omniscale/go-osm/v2"
	"github.com/omniscale/imposm3/database"
	"github.com/omniscale/imposm3/database/postgis"
	"github.com/omniscale/imposm3/geom"
	"github.com/omniscale/imposm3/geom/geos"
	"github.com/omniscale/imposm3/mapping"
)

func TestAnyAny(t *testing.T) {
	if testing.Short() {
		t.Skip("system test skipped with -test.short")
	}
	t.Parallel()

	ts := importTestSuite{
		name: "any_any",
	}

	t.Run("Prepare", func(t *testing.T) {
		var err error

		ts.dir, err = os.MkdirTemp("", "imposm_test")
		if err != nil {
			t.Fatal(err)
		}
		ts.config = importConfig{
			connection:      "postgis://",
			cacheDir:        ts.dir,
			osmFileName:     "build/any_any.pbf",
			mappingFileName: "any_any_mapping.json",
		}
		ts.g = geos.NewGeos()

		ts.db, err = sql.Open("pgx", "")
		if err != nil {
			t.Fatal(err)
		}
		ts.dropSchemas()
	})

	t.Run("Import", func(t *testing.T) {
		if ts.tableExists(t, ts.dbschemaImport(), "osm_all") != false {
			t.Fatalf("table osm_all exists in schema %s", ts.dbschemaImport())
		}
		ts.importOsm(t)
		ts.deployOsm(t)
		if ts.tableExists(t, ts.dbschemaProduction(), "osm_all") != true {
			t.Fatalf("table osm_all does not exists in schema %s", ts.dbschemaProduction())
		}
	})

	t.Run("InsertedNodes", func(t *testing.T) {
		ts.assertHstore(t, []checkElem{
			{"osm_all", 10000, "", nil}, // nodes without tags are not inserted
			{"osm_all", 10001, "*", map[string]string{"random": "tag"}},
			{"osm_all", 10002, "*", map[string]string{"amenity": "shop"}},
			{"osm_all", 10003, "*", map[string]string{"random": "tag", "but": "mapped", "amenity": "shop"}},
			{"osm_amenities", 10002, "*", map[string]string{"amenity": "shop"}},
			{"osm_amenities", 10003, "*", map[string]string{"random": "tag", "but": "mapped", "amenity": "shop"}},
		})
	})

	t.Run("CopyInExistingTransaction", func(t *testing.T) {
		ctx := t.Context()
		conn, err := pgx.Connect(ctx, "")
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close(ctx)
		tx, err := conn.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback(ctx)
		if _, err := tx.Exec(ctx, "CREATE TEMP TABLE copy_test (osm_id bigint)"); err != nil {
			t.Fatal(err)
		}
		tt := postgis.NewBulkTableTx(&postgis.PostGIS{Db: ts.db}, &postgis.TableSpec{
			Schema: "pg_temp", FullName: "copy_test", Columns: []postgis.ColumnSpec{{Name: "osm_id"}},
		})
		if err := tt.Begin(tx); err != nil {
			t.Fatal(err)
		}
		defer tt.Rollback()
		if err := tt.Insert([]any{int64(42)}); err != nil {
			t.Fatal(err)
		}
		if err := tt.End(); err != nil {
			t.Fatal(err)
		}
		var id int64
		if err := tx.QueryRow(ctx, "SELECT osm_id FROM pg_temp.copy_test").Scan(&id); err != nil || id != 42 {
			t.Fatalf("row in caller transaction: id=%d, err=%v", id, err)
		}
	})

	t.Run("GeometryParameters", func(t *testing.T) {
		m, err := mapping.New([]byte(`
tables:
  all:
    type: point
    mapping: {__any__: [__any__]}
    columns:
      - {name: geometry, type: geometry}
      - {name: tags, type: hstore_tags}
      - {name: osm_id, type: id}
`))
		if err != nil {
			t.Fatal(err)
		}
		defer m.Close()
		db, err := database.Open(database.Config{
			ConnectionParams: ts.config.connection,
			ImportSchema:     ts.dbschemaProduction(),
			Srid:             3857,
		}, &m.Conf)
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		t.Run("EmptyPolygonRoundTrip", func(t *testing.T) {
			stmt, err := db.(*postgis.PostGIS).Db.Prepare("SELECT ST_AsEWKB($1::geometry), ST_SRID($1::geometry), ST_IsEmpty($1::geometry)")
			if err != nil {
				t.Fatal(err)
			}
			defer stmt.Close()
			g := geos.NewGeos()
			defer g.Finish()
			g.SetHandleSrid(3857)
			polygon := g.FromWkt("POLYGON EMPTY")
			defer g.Destroy(polygon)
			raw := g.AsEWKB(polygon)
			value := mapping.Geometry("", nil, &geom.Geometry{EWKB: raw}, mapping.Match{})
			var received []byte
			var srid int
			var empty bool
			if err := stmt.QueryRow(value).Scan(&received, &srid, &empty); err != nil {
				t.Fatal(err)
			}
			if !empty || srid != 3857 || !bytes.Equal(received, raw) {
				t.Errorf("empty=%t, SRID=%d, received %x, sent %x", empty, srid, received, raw)
			}
		})
		node := osm.Node{Element: osm.Element{ID: 42, Tags: osm.Tags{"name": "row data"}}}
		matches := m.PointMatcher.MatchNode(&node)
		invalidGeom := geom.Geometry{EWKB: []byte{0xff}}
		for _, tc := range []struct {
			name   string
			begin  func() error
			prefix string
		}{
			{"insert", db.Begin, `insert into "osm_all" (osm_id=42): `},
			{"COPY", db.(database.BulkBeginner).BeginBulk, `COPY into "osm_all": `},
		} {
			insert := func(t *testing.T, geometry geom.Geometry) error {
				t.Helper()
				if err := tc.begin(); err != nil {
					t.Fatal(err)
				}
				defer db.Abort()
				err := db.InsertPoint(node.Element, geometry, matches)
				if tc.name == "COPY" && err == nil {
					return db.End() // flush the buffered row
				}
				return err
			}
			t.Run(tc.name+"/InvalidGeometry", func(t *testing.T) {
				err := insert(t, invalidGeom)
				var pgErr *pgconn.PgError
				if !errors.As(err, &pgErr) {
					t.Fatalf("expected a PostgreSQL geometry error, got %v", err)
				}
				want := tc.prefix + strconv.Quote(pgErr.Message) + " (SQLSTATE " + strconv.Quote(pgErr.SQLState()) + ")"
				if err.Error() != want {
					t.Errorf("got %q, want %q", err, want)
				}
			})
			t.Run(tc.name+"/MissingEWKB", func(t *testing.T) {
				err := insert(t, geom.Geometry{})
				if err == nil || !strings.Contains(err.Error(), "missing EWKB for geometry column") {
					t.Fatalf("expected missing EWKB error, got %v", err)
				}
			})
		}
	})

	t.Run("Cleanup", func(t *testing.T) {
		ts.dropSchemas()
		if err := os.RemoveAll(ts.dir); err != nil {
			t.Error(err)
		}
	})
}
