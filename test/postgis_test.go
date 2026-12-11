package test

import (
	"bytes"
	"crypto/rand"
	"os"
	"os/exec"
	"strings"
	"testing"

	osm "github.com/omniscale/go-osm/v3"
	"github.com/omniscale/imposm3/database"
	"github.com/omniscale/imposm3/database/postgis"
	"github.com/omniscale/imposm3/geom"
	"github.com/omniscale/imposm3/mapping"
)

func TestPostGISStandaloneOptimizeOrder(t *testing.T) {
	if testing.Short() {
		t.Skip("system test skipped with -test.short")
	}
	t.Parallel()

	const mappingFile = "any_any_mapping.json"
	m, err := mapping.FromFile(mappingFile)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	schema := "imposm_test_optimize_" + strings.ToLower(rand.Text())
	db, err := database.Open(database.Config{ConnectionParams: "postgis://", ImportSchema: schema, Srid: 3857}, &m.Conf)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	pg := db.(*postgis.PostGIS)
	defer func() {
		if _, err := pg.Db.Exec("DROP SCHEMA IF EXISTS " + schema + " CASCADE"); err != nil {
			t.Error(err)
		}
	}()
	if err := pg.Init(); err != nil {
		t.Fatal(err)
	}
	// Leave osm_all empty so the alphabetically second table is the larger one.
	_, err = pg.Db.Exec("INSERT INTO " + schema + ".osm_amenities (osm_id, geometry) " +
		"SELECT i, ST_SetSRID(ST_MakePoint(i, i), 3857) FROM generate_series(1, 1000) AS i")
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.CommandContext(t.Context(), os.Args[0], "import", "-optimize", "-mapping", mappingFile,
		"-connection", "postgis://", "-dbschema-import", schema, "-workers", "finalize:1")
	cmd.Env = append(os.Environ(), "GOMAXPROCS=4")
	out, err := cmd.CombinedOutput()
	large := bytes.Index(out, []byte(`Finished: Analysing "osm_amenities"`))
	small := bytes.Index(out, []byte(`Starting: Indexing "osm_all" on geohash`))
	if err != nil || bytes.Contains(out, []byte("Unable to read table sizes")) || large < 0 || small < large {
		t.Fatalf("standalone optimization order: %v\n%s", err, out)
	}
}

func TestPostGISMissingEWKB(t *testing.T) {
	if testing.Short() {
		t.Skip("system test skipped with -test.short")
	}
	t.Parallel()

	m, err := mapping.New([]byte(`
tables:
  places:
    type: point
    mapping: {place: [city]}
    columns:
      - {name: osm_id, type: id}
      - {name: geometry, type: geometry}
`))
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()

	schema := "imposm_test_ewkb_" + strings.ToLower(rand.Text())
	db, err := database.Open(database.Config{ConnectionParams: "postgis://", ImportSchema: schema, Srid: 3857}, &m.Conf)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	pg := db.(*postgis.PostGIS)
	defer func() {
		if _, err := pg.Db.Exec("DROP SCHEMA IF EXISTS " + schema + " CASCADE"); err != nil {
			t.Error(err)
		}
	}()
	if err := pg.Init(); err != nil {
		t.Fatal(err)
	}

	node := osm.Node{Element: osm.Element{ID: 42, Tags: osm.Tags{"place": "city"}}}
	matches := m.PointMatcher.MatchNode(&node)
	for _, tc := range []struct {
		name  string
		begin func() error
	}{
		{"Insert", pg.Begin},
		{"COPY", pg.BeginBulk},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.begin(); err != nil {
				t.Fatal(err)
			}
			defer pg.Abort()
			err := pg.InsertPoint(node.Element, geom.Geometry{}, matches)
			if err == nil {
				err = pg.End() // COPY can report encoding errors at the final flush.
			}
			if err == nil || !strings.Contains(err.Error(), "missing EWKB for geometry column") {
				t.Fatalf("expected missing EWKB error, got %v", err)
			}
		})
	}
}
