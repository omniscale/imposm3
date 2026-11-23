package test

import (
	"database/sql"
	"errors"
	"os"
	"strconv"
	"testing"

	"github.com/lib/pq"
	osm "github.com/omniscale/go-osm/v2"
	"github.com/omniscale/imposm3/database"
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

		ts.db, err = sql.Open("postgres", "sslmode=disable")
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

	t.Run("SQLInsertErrors", func(t *testing.T) {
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
		node := osm.Node{Element: osm.Element{ID: 42, Tags: osm.Tags{"name": "row data"}}}
		matches := m.PointMatcher.MatchNode(&node)
		invalidGeom := geom.Geometry{Wkb: []byte("invalid geometry")}
		for _, tc := range []struct {
			name   string
			begin  func() error
			prefix string
		}{
			{"insert", db.Begin, `insert into "osm_all" (osm_id=42): `},
			{"COPY", db.(database.BulkBeginner).BeginBulk, `COPY into "osm_all": `},
		} {
			t.Run(tc.name, func(t *testing.T) {
				if err := tc.begin(); err != nil {
					t.Fatal(err)
				}
				defer db.Abort()
				err := db.InsertPoint(node.Element, invalidGeom, matches)
				if tc.name == "COPY" {
					if err != nil {
						t.Fatal(err)
					}
					err = db.End() // flush the buffered row
				}
				var pgErr *pq.Error
				if !errors.As(err, &pgErr) {
					t.Fatalf("expected a PostgreSQL geometry error, got %v", err)
				}
				want := tc.prefix + strconv.Quote(pgErr.Error()) + " (SQLSTATE " + strconv.Quote(pgErr.SQLState()) + ")"
				if err.Error() != want {
					t.Errorf("got %q, want %q", err, want)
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
