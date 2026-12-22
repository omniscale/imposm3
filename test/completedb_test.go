package test

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"database/sql"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	osm "github.com/omniscale/go-osm/v3"
	diffstate "github.com/omniscale/go-osm/v3/state"
	"github.com/omniscale/imposm3/cache"
	"github.com/omniscale/imposm3/geom"
	"github.com/omniscale/imposm3/geom/geos"
	"github.com/omniscale/imposm3/proj"
)

func assertRefs(t *testing.T, getRefs func(int64) ([]int64, error), id int64, want ...int64) {
	t.Helper()
	refs, err := getRefs(id)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(refs, want) {
		t.Errorf("refs for %d: got %v, want %v", id, refs, want)
	}
}

func TestComplete(t *testing.T) {
	if testing.Short() {
		t.Skip("system test skipped with -test.short")
	}
	t.Parallel()

	ts := importTestSuite{
		name: "complete",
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
			osmFileName:     "build/complete_db.pbf",
			mappingFileName: "complete_db_mapping.json",
		}
		ts.g = geos.NewGeos()

		ts.db, err = sql.Open("pgx", "")
		if err != nil {
			t.Fatal(err)
		}
		ts.dropSchemas()
	})

	t.Run("Import", func(t *testing.T) {
		if ts.tableExists(t, ts.dbschemaImport(), "osm_roads") != false {
			t.Fatalf("table osm_roads exists in schema %s", ts.dbschemaImport())
		}
		ts.importOsm(t)
		if ts.tableExists(t, ts.dbschemaImport(), "osm_roads") != true {
			t.Fatalf("table osm_roads does not exists in schema %s", ts.dbschemaImport())
		}
	})

	t.Run("IncompleteCache", func(t *testing.T) {
		diffDir := t.TempDir()
		state := "timestamp=2024-01-01T00\\:00\\:00Z\nsequenceNumber=1\nreplicationUrl=http://127.0.0.1:1/\n"
		if err := os.WriteFile(filepath.Join(diffDir, "last.state.txt"), []byte(state), 0644); err != nil {
			t.Fatal(err)
		}
		for _, test := range []struct {
			command string
			store   string
			args    []string
		}{
			{"import", "relations", []string{"-write", "-diff", "-dbschema-import", ts.dbschemaImport()}},
			{"diff", "coords_rel_index", []string{"build/complete_db.osc.gz"}},
			{"run", "ways_index", nil},
		} {
			t.Run(test.command, func(t *testing.T) {
				path := filepath.Join(ts.dir, test.store)
				saved := filepath.Join(t.TempDir(), test.store)
				if err := os.Rename(path, saved); err != nil {
					t.Fatal(err)
				}
				defer func() {
					if err := os.Rename(saved, path); err != nil {
						t.Error(err)
					}
				}()
				args := []string{test.command, "-cachedir", ts.dir, "-diffdir", diffDir,
					"-mapping", ts.config.mappingFileName, "-connection", ts.config.connection,
					"-dbschema-production", ts.dbschemaProduction()}
				ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
				defer cancel()
				out, err := exec.CommandContext(ctx, os.Args[0], append(args, test.args...)...).CombinedOutput()
				if err == nil || !strings.Contains(string(out), "missing cache "+path+":") {
					t.Fatalf("expected error opening %s, got %v\n%s", path, err, out)
				}
				if _, err := os.Stat(path); !os.IsNotExist(err) {
					t.Fatalf("missing store recreated: stat %s: %v", path, err)
				}
			})
		}
		var roadType string
		row := ts.db.QueryRow("SELECT type FROM " + ts.dbschemaImport() + ".osm_roads WHERE osm_id = 20001")
		if err := row.Scan(&roadType); err != nil || roadType != "residential" {
			t.Fatalf("reading road after failed write: type %q, err %v", roadType, err)
		}
		index := ts.diffCache(t)
		defer index.Close()
		assertRefs(t, index.Coords.GetRefs, 20001, 20001)
	})

	t.Run("Deploy", func(t *testing.T) {
		ts.deployOsm(t)
		if ts.tableExists(t, ts.dbschemaImport(), "osm_roads") != false {
			t.Fatalf("table osm_roads exists in schema %s", ts.dbschemaImport())
		}
		if ts.tableExists(t, ts.dbschemaProduction(), "osm_roads") != true {
			t.Fatalf("table osm_roads does not exists in schema %s", ts.dbschemaProduction())
		}
	})

	t.Run("InterruptedDiffBatch", func(t *testing.T) {
		cacheDir, diffDir := t.TempDir(), t.TempDir()
		if err := os.CopyFS(cacheDir, os.DirFS(ts.dir)); err != nil {
			t.Fatal(err)
		}
		checkpoint := filepath.Join(diffDir, "last.state.txt")
		initial := []byte("timestamp=2024-01-01T00\\:00\\:00Z\nsequenceNumber=1\n")
		if err := os.WriteFile(checkpoint, initial, 0644); err != nil {
			t.Fatal(err)
		}
		var data bytes.Buffer
		gz := gzip.NewWriter(&data)
		if _, err := fmt.Fprint(gz, `<osmChange><delete><way id="20001"/></delete></osmChange>`); err != nil {
			t.Fatal(err)
		}
		if err := gz.Close(); err != nil {
			t.Fatal(err)
		}
		first, second := filepath.Join(diffDir, "local.osc.gz"), filepath.Join(diffDir, "002.osc.gz")
		for _, path := range []string{first, second} {
			if err := os.WriteFile(path, data.Bytes(), 0644); err != nil {
				t.Fatal(err)
			}
		}
		if err := diffstate.WriteFile(filepath.Join(diffDir, "002.state.txt"), &diffstate.DiffState{Sequence: 2, Time: time.Now().UTC()}); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
		defer cancel()
		common := []string{"-cachedir", cacheDir, "-diffdir", diffDir, "-mapping", ts.config.mappingFileName,
			"-connection", ts.config.connection, "-dbschema-production", ts.dbschemaProduction()}
		args := append([]string{"diff", "-commit-latest"}, common...)
		cmd := exec.CommandContext(ctx, os.Args[0], append(args, first, second, "/dev/stdin")...)
		// Keep the third file open so the first two are applied but uncommitted.
		stdin, err := cmd.StdinPipe()
		if err != nil {
			t.Fatal(err)
		}
		defer stdin.Close()
		stderr, err := cmd.StderrPipe()
		if err != nil {
			t.Fatal(err)
		}
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		scanner := bufio.NewScanner(stderr)
		for scanner.Scan() {
			if strings.Contains(scanner.Text(), "Importing /dev/stdin") {
				break
			}
		}
		if err := cmd.Process.Kill(); err != nil {
			t.Error(err)
		}
		if err := cmd.Wait(); err == nil || ctx.Err() != nil || !strings.Contains(scanner.Text(), "Importing /dev/stdin") {
			t.Fatalf("failed to interrupt the open batch: %v, last output %q", err, scanner.Text())
		}
		if got, err := os.ReadFile(checkpoint); err != nil || !bytes.Equal(got, initial) {
			t.Fatalf("checkpoint after interruption: %q, %v", got, err)
		}
		c := cache.NewOSMCache(cacheDir)
		if err := c.OpenExisting(); err != nil {
			t.Fatal(err)
		}
		_, wayErr := c.Ways.GetWay(20001)
		if err := c.Close(); err != nil || wayErr != cache.ErrNotFound {
			t.Fatalf("expected deleted way in cache: lookup %v, close %v", wayErr, err)
		}
		if ts.query(t, "osm_roads", 20001, nil).missing {
			t.Fatal("expected PostGIS rollback to restore the road")
		}
		for _, command := range []string{"diff", "run"} {
			args := append([]string{command}, common...)
			if command == "diff" {
				args = append(args, second)
			}
			out, err := exec.CommandContext(ctx, os.Args[0], args...).CombinedOutput()
			if err == nil || !strings.Contains(string(out), "interrupted diff import") ||
				!strings.Contains(string(out), first) || !strings.Contains(string(out), filepath.Join(cacheDir, "diff-in-progress")) {
				t.Errorf("%s restart should identify the first unnumbered diff: %v\n%s", command, err, out)
			}
		}
		force := func(files ...string) ([]byte, error) {
			args := append([]string{"diff", "-force"}, common...)
			return exec.CommandContext(ctx, os.Args[0], append(args, files...)...).CombinedOutput()
		}
		marker := filepath.Join(cacheDir, "diff-in-progress")
		missing := filepath.Join(diffDir, "missing.osc.gz")
		if out, err := force(second, missing); err == nil || !strings.Contains(string(out), missing) {
			t.Fatalf("expected forced import to reach the missing file: %v\n%s", err, out)
		}
		if got, err := os.ReadFile(marker); err != nil || !strings.Contains(string(got), first) {
			t.Fatalf("original recovery marker after failed forced import: %q, %v", got, err)
		}
		if state, err := diffstate.ParseFile(checkpoint); err != nil || state.Sequence != 2 {
			t.Fatalf("expected first forced file to commit: %+v, %v", state, err)
		}
		out, err := force(second)
		output := string(out)
		if err != nil || !strings.Contains(output, "[warn] Importing supplied files with -force") || !strings.Contains(output, first) {
			t.Fatalf("expected logged override and replay of #2: %v\n%s", err, out)
		}
		if strings.Count(output, "Importing #2") != 2 || !strings.Contains(output, "[info] Importing #2 including changes till ") ||
			!strings.Contains(output, "[step] Finished: Importing #2 in ") {
			t.Errorf("expected one announcement and one completion for #2:\n%s", out)
		}
		if _, err := os.Stat(marker); !os.IsNotExist(err) {
			t.Errorf("marker after successful forced import: %v", err)
		}
	})

	t.Run("GeometryColumnTypes", func(t *testing.T) {
		for table, want := range map[string]string{
			"osm_places":                "geometry(Point,3857)",
			"osm_roads":                 "geometry(LineString,3857)",
			"osm_roads_gen1":            "geometry(LineString,3857)",
			"osm_roads_gen0":            "geometry(LineString,3857)",
			"osm_landusages":            "geometry(Geometry,3857)",
			"osm_landusages_gen1":       "geometry(Geometry,3857)",
			"osm_landusages_gen0":       "geometry(Geometry,3857)",
			"osm_relation_members_gen1": "geometry(Geometry,3857)",
		} {
			var got string
			err := ts.db.QueryRow(`
				SELECT format_type(atttypid, atttypmod) FROM pg_attribute
				WHERE attrelid = $1::regclass AND attname = 'geometry'`,
				ts.dbschemaProduction()+"."+table).Scan(&got)
			if err != nil {
				t.Fatalf("%s.geometry: %v", table, err)
			}
			if got != want {
				t.Errorf("%s.geometry = %s, want %s", table, got, want)
			}
		}
	})

	t.Run("CheckIndices", func(t *testing.T) {
		if !ts.indexExists(t, ts.dbschemaProduction(), "osm_roads", "osm_roads_pkey") {
			t.Fatal("osm_id idx missing for osm_roads")
		}
		if !ts.indexExists(t, ts.dbschemaProduction(), "osm_roads", "osm_roads_geom") {
			t.Fatal("geom idx missing for osm_roads")
		}
		if !ts.indexExists(t, ts.dbschemaProduction(), "osm_landusages_gen0", "osm_landusages_gen0_osm_id_idx") {
			t.Fatal("osm_id idx missing for osm_landusages_gen0")
		}
		if !ts.indexExists(t, ts.dbschemaProduction(), "osm_landusages_gen0", "osm_landusages_gen0_geom") {
			t.Fatal("geom idx missing for osm_landusages_gen0")
		}

	})

	t.Run("OnlyNewStyleMultipolgon", func(t *testing.T) {
		ts.assertRecords(t, []checkElem{
			{"osm_landusages", -1001, "wood", nil},
			{"osm_landusages", -1011, Missing, nil},
			{"osm_landusages", -1021, Missing, nil},
		})
	})

	t.Run("LandusageToWaterarea1", func(t *testing.T) {
		// Parks inserted into landusages
		cache := ts.cache(t)
		defer cache.Close()
		ts.assertCachedWay(t, cache, 11001)
		ts.assertCachedWay(t, cache, 13001)

		ts.assertRecords(t, []checkElem{
			{"osm_waterareas", 11001, Missing, nil},
			{"osm_waterareas", -13001, Missing, nil},

			{"osm_waterareas_gen0", 11001, Missing, nil},
			{"osm_waterareas_gen0", -13001, Missing, nil},

			{"osm_waterareas_gen1", 11001, Missing, nil},
			{"osm_waterareas_gen1", -13001, Missing, nil},

			{"osm_landusages", 11001, "park", nil},
			{"osm_landusages", -13001, "park", nil},

			{"osm_landusages_gen0", 11001, "park", nil},
			{"osm_landusages_gen0", -13001, "park", nil},

			{"osm_landusages_gen1", 11001, "park", nil},
			{"osm_landusages_gen1", -13001, "park", nil},

			{"osm_relation_members", -13001, "park", nil},
			{"osm_relation_members_gen1", -13001, "park", nil},
		})

	})

	t.Run("ChangedHoleTags1", func(t *testing.T) {
		// Multipolygon relation with untagged hole
		cache := ts.cache(t)
		defer cache.Close()
		ts.assertCachedWay(t, cache, 14001)
		ts.assertCachedWay(t, cache, 14011)

		ts.assertRecords(t, []checkElem{
			{"osm_waterareas", 14011, Missing, nil},
			{"osm_waterareas", -14011, Missing, nil},
			{"osm_landusages", 14001, "park", nil},
			{"osm_landusages", -14001, Missing, nil},
		})
	})

	t.Run("SplitOuterMultipolygonWay1", func(t *testing.T) {
		// Single outer way of multipolygon was inserted.
		ts.assertRecords(t, []checkElem{
			{"osm_roads", 15002, Missing, nil},
			{"osm_landusages", -15001, "park", nil},
		})
		ts.assertGeomArea(t, checkElem{"osm_landusages", -15001, "park", nil}, 9816212157)
	})

	t.Run("MergeOuterMultipolygonWay1", func(t *testing.T) {
		// Splitted outer way of multipolygon was inserted.
		ts.assertRecords(t, []checkElem{
			{"osm_landusages", -16001, "park", nil},
			{"osm_roads", 16002, "residential", nil},
		})
		ts.assertGeomArea(t, checkElem{"osm_landusages", -16001, "park", nil}, 12779346329)
	})

	t.Run("BrokenMultipolygonWays", func(t *testing.T) {
		// MultiPolygons with broken outer ways are handled.
		// outer way does not merge (17002 has one node)
		ts.assertRecords(t, []checkElem{
			{"osm_landusages", -17001, Missing, nil},
			{"osm_roads", 17001, "residential", nil},
			{"osm_roads", 17002, Missing, nil},
		})

		// outer way does not merge (17102 has no nodes)
		ts.assertRecords(t, []checkElem{
			{"osm_landusages", -17101, Missing, nil},
			{"osm_roads", 17101, "residential", nil},
			{"osm_roads", 17102, Missing, nil},
		})
	})

	t.Run("WayWithInvalidLayer", func(t *testing.T) {
		// Layer value is not a valid int32.
		ts.assertRecords(t, []checkElem{
			{"osm_roads", 17003, "residential", map[string]string{"z_order": "NULL"}},
		})
	})

	t.Run("NodeWayInsertedTwice", func(t *testing.T) {
		// Way with multiple mappings is inserted twice in same table
		rows := ts.queryRows(t, "osm_roads", 18001)
		if len(rows) != 2 || rows[0].osmType != "residential" || rows[1].osmType != "tram" {
			t.Errorf("unexpected roads: %v", rows)
		}
	})

	t.Run("OuterWayInsertedTwice", func(t *testing.T) {
		// Outer way with different tag value is inserted twice into same table
		// behavior changed from pre-old-style-mp-removal:
		//    test outer way not inserted (different tag but same table)
		ts.assertRecords(t, []checkElem{
			{"osm_landusages", -19001, "farmland", nil},
			{"osm_landusages", 19002, "farmyard", nil},
			{"osm_landusages", 19001, "farm", nil},
		})
	})

	t.Run("OuterWayInserted", func(t *testing.T) {
		// Outer way with different tag is inserted twice into different table
		ts.assertRecords(t, []checkElem{
			{"osm_landusages", 19101, "farm", nil},
			{"osm_landusages", 19102, "farmyard", nil},
			{"osm_admin", -19101, "administrative", nil},
		})
	})

	t.Run("NodeWayRefAfterDelete1", func(t *testing.T) {
		// Nodes references way

		cache := ts.diffCache(t)
		defer cache.Close()
		assertRefs(t, cache.Coords.GetRefs, 20001, 20001)
		assertRefs(t, cache.Coords.GetRefs, 20002, 20001)

		ts.assertRecords(t, []checkElem{
			{"osm_roads", 20001, "residential", nil},
			{"osm_barrierpoints", 20001, "block", nil},
		})
	})

	t.Run("WayRelRefAfterDelete1", func(t *testing.T) {
		// Ways references relation

		cache := ts.diffCache(t)
		defer cache.Close()
		assertRefs(t, cache.Ways.GetRefs, 21001, 21001)

		ts.assertRecords(t, []checkElem{
			{"osm_roads", 21001, "residential", nil},
			{"osm_landusages", -21001, "park", nil},
		})
	})

	t.Run("OldStyleMpRelationWayInserted", func(t *testing.T) {
		// Old-style-mp: Part of relation is now inserted.
		ts.assertRecords(t, []checkElem{
			{"osm_landusages", -9001, "park", map[string]string{"name": "rel 9001"}},
			{"osm_landusages", 9009, "park", map[string]string{"name": "way 9009"}},
			{"osm_landusages", -9101, "park", map[string]string{"name": "rel 9101"}},
			{"osm_landusages", 9109, "park", map[string]string{"name": "way 9109"}},
			{"osm_landusages", 9110, "scrub", nil},
		})
	})

	t.Run("RelationWaysInserted", func(t *testing.T) {
		// Outer ways of multipolygon are inserted.
		ts.assertRecords(t, []checkElem{
			// no name on relation
			{"osm_landusages", -9201, "park", map[string]string{"name": ""}},
			{"osm_landusages", 9201, Missing, nil},
			{"osm_landusages", 9209, Missing, nil},
			{"osm_landusages", 9210, Missing, nil},
			// outer ways of multipolygon stand for their own
			{"osm_roads", 9209, "secondary", map[string]string{"name": "9209"}},
			{"osm_roads", 9210, "residential", map[string]string{"name": "9210"}},
		})
	})

	t.Run("RelationWayInserted", func(t *testing.T) {
		// Part of relation was inserted twice.
		ts.assertRecords(t, []checkElem{
			{"osm_landusages", -8001, "park", map[string]string{"name": "rel 8001"}},
			{"osm_roads", 8009, "residential", nil},
		})
	})

	t.Run("SingleNodeWaysNotInserted", func(t *testing.T) {
		// Ways with single/duplicate nodes are not inserted.
		ts.assertRecords(t, []checkElem{
			{"osm_landusages", 30001, Missing, nil},
			{"osm_landusages", 30002, Missing, nil},
			{"osm_landusages", 30003, Missing, nil},
		})
	})

	t.Run("PolygonWithDuplicateNodesIsValid", func(t *testing.T) {
		// Polygon with duplicate nodes is valid.
		ts.assertGeomValid(t, checkElem{"osm_landusages", 30005, "park", nil})
	})

	t.Run("IncompletePolygons", func(t *testing.T) {
		// Non-closed/incomplete polygons are not inserted.

		ts.assertRecords(t, []checkElem{
			{"osm_landusages", 30004, Missing, nil},
			{"osm_landusages", 30006, Missing, nil},
		})
	})

	t.Run("ResidentialToSecondary", func(t *testing.T) {
		// Residential road is not in roads_gen0/1.

		ts.assertRecords(t, []checkElem{
			{"osm_roads", 40001, "residential", nil},
			{"osm_roads_gen0", 40001, Missing, nil},
			{"osm_roads_gen1", 40002, Missing, nil},
		})
	})

	t.Run("RelationBeforeRemove", func(t *testing.T) {
		// Relation and way is inserted.

		ts.assertRecords(t, []checkElem{
			{"osm_buildings", 50011, "yes", nil},
			{"osm_landusages", -50021, "park", nil},
		})
	})

	t.Run("OldStyleRelationIsIgnored", func(t *testing.T) {
		// Relation without tags is not inserted.

		ts.assertRecords(t, []checkElem{
			{"osm_buildings", 50111, "yes", nil},
			{"osm_buildings", -50121, Missing, nil},
		})
	})

	t.Run("DuplicateIDs", func(t *testing.T) {
		// Relation/way with same ID is inserted.

		ts.assertRecords(t, []checkElem{
			{"osm_buildings", 51001, "way", nil},
			{"osm_buildings", -51001, "mp", nil},
			{"osm_buildings", 51011, "way", nil},
			{"osm_buildings", -51011, "mp", nil},
		})
	})

	t.Run("RelationUpdatedByNode", func(t *testing.T) {
		// Relations was updated after modified node.

		ts.assertGeomArea(t, checkElem{"osm_buildings", -52121, "yes", nil}, 13653930370)
	})

	t.Run("InvalidPolygonNotInserted", func(t *testing.T) {
		// Polygon collapses to an invalid ring before the node update.
		ts.assertRecords(t, []checkElem{
			{"osm_landusages", 52211, Missing, nil},
		})
	})

	t.Run("InvalidRelationNotInserted", func(t *testing.T) {
		// Multipolygon member collapses to an invalid ring before the node update.
		ts.assertRecords(t, []checkElem{
			{"osm_landusages", -52321, Missing, nil},
		})
	})

	t.Run("GeneralizedBananaPolygonIsValid", func(t *testing.T) {
		// Generalized polygons are valid.

		ts.assertGeomValid(t, checkElem{"osm_landusages", 7101, Missing, nil})
		// simplified geometies are valid too
		ts.assertGeomValid(t, checkElem{"osm_landusages_gen0", 7101, Missing, nil})
		ts.assertGeomValid(t, checkElem{"osm_landusages_gen1", 7101, Missing, nil})
	})

	t.Run("GeneralizedLinestringIsValid", func(t *testing.T) {
		// Generalized linestring is valid.

		// geometry is not simple, but valid
		ts.assertGeomLength(t, checkElem{"osm_roads", 7201, "primary", nil}, 1243660.044819)
		if ts.g.IsSimple(ts.queryGeom(t, "osm_roads", 7201)) {
			t.Errorf("expected non-simple geometry for 7201")
		}
		// check that geometry 'survives' simplification
		ts.assertGeomLength(t, checkElem{"osm_roads_gen0", 7201, "primary", nil}, 1243660.044819)
		ts.assertGeomLength(t, checkElem{"osm_roads_gen1", 7201, "primary", nil}, 1243660.044819)
	})

	t.Run("RingWithGap", func(t *testing.T) {
		// Multipolygon with gap (overlapping but different endpoints) gets closed
		ts.assertGeomValid(t, checkElem{"osm_landusages", -7301, Missing, nil})
		// but not way
		ts.assertRecords(t, []checkElem{
			checkElem{"osm_landusages", 7311, Missing, nil},
		})
	})

	t.Run("MultipolygonWithOpenRing", func(t *testing.T) {
		// Multipolygon is inserted even if there is an open ring/member
		ts.assertGeomValid(t, checkElem{"osm_landusages", -7401, Missing, nil})
	})

	t.Run("UpdatedNodes1", func(t *testing.T) {
		// Zig-Zag line is inserted.
		ts.assertGeomLength(t, checkElem{"osm_roads", 60000, Missing, nil}, 14035.61150207768)
	})

	t.Run("UpdateNodeToCoord1", func(t *testing.T) {
		// Node is inserted with tag.
		ts.assertRecords(t, []checkElem{
			{"osm_amenities", 70001, "police", nil},
			{"osm_amenities", 70002, Missing, nil},
		})
	})

	checkSharedNode := func(t *testing.T, lon, lat float64) {
		t.Helper()
		schema := ts.dbschemaProduction()
		var x, y float64
		var coincident bool
		err := ts.db.QueryRow(`SELECT ST_X(p.geometry), ST_Y(p.geometry),
			ST_Equals(p.geometry, ST_StartPoint(w.geometry))
			FROM `+schema+`.osm_places p, `+schema+`.osm_roads w
			WHERE p.osm_id = 80001 AND w.osm_id = 80051`).Scan(&x, &y, &coincident)
		if err != nil {
			t.Fatal(err)
		}
		wantX, wantY := proj.WgsToMerc(lon, lat)
		if x != wantX || y != wantY || !coincident {
			t.Errorf("node (%v, %v), want (%v, %v), matches way endpoint: %t", x, y, wantX, wantY, coincident)
		}
		idx := ts.diffCache(t)
		defer idx.Close()
		assertRefs(t, idx.Coords.GetRefs, 80001, 80051)
	}
	t.Run("SharedNodeAfterImport", func(t *testing.T) {
		checkSharedNode(t, 16.9740102, 50.4177556)
	})

	t.Run("EnumerateKey", func(t *testing.T) {
		// Enumerate from key.
		ts.assertRecords(t, []checkElem{
			{"osm_landusages", 100001, "park", map[string]string{"enum": "1"}},
			{"osm_landusages", 100002, "park", map[string]string{"enum": "0"}},
			{"osm_landusages", 100003, "wood", map[string]string{"enum": "15"}},
		})
	})

	t.Run("AreaMapping", func(t *testing.T) {
		// Mapping type dependent area-defaults.

		ts.assertRecords(t, []checkElem{
			// highway=pedestrian
			{"osm_roads", 301151, "pedestrian", nil},
			{"osm_landusages", 301151, Missing, nil},

			// // highway=pedestrian, area=yes
			{"osm_roads", 301152, Missing, nil},
			{"osm_landusages", 301152, "pedestrian", nil},

			// // leisure=track
			{"osm_roads", 301153, Missing, nil},
			{"osm_landusages", 301153, "track", nil},

			// // leisure=track, area=no
			{"osm_roads", 301154, "track", nil},
			{"osm_landusages", 301154, Missing, nil},
		})
	})

	t.Run("HstoreTags", func(t *testing.T) {
		// Mapping type dependent area-defaults.

		ts.assertHstore(t, []checkElem{
			{"osm_buildings", 401151, "*", map[string]string{"amenity": "fuel", "opening_hours": "24/7"}},
		})
	})

	// #######################################################################

	t.Run("Update", func(t *testing.T) {
		checkpoint := filepath.Join(ts.dir, "last.state.txt")
		before, err := os.ReadFile(checkpoint)
		if err != nil {
			t.Fatal(err)
		}
		ts.updateOsm(t, "build/complete_db.osc.gz")
		after, err := os.ReadFile(checkpoint)
		if err != nil || !bytes.Equal(before, after) {
			t.Fatalf("unnumbered diff changed checkpoint from %q to %q: %v", before, after, err)
		}
	})

	t.Run("SharedNodeAfterDiff", func(t *testing.T) {
		checkSharedNode(t, 16.9740103, 50.4177557)
	})

	t.Run("DiffGapRecovery", func(t *testing.T) {
		dir := t.TempDir()
		checkpoint := filepath.Join(dir, "last.state.txt")
		previous := diffstate.DiffState{Sequence: 100, Time: time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC), URL: "https://example.org/minute/"}
		if err := diffstate.WriteFile(checkpoint, &previous); err != nil {
			t.Fatal(err)
		}
		next := diffstate.DiffState{Sequence: 102, Time: previous.Time.Add(12 * time.Hour)}
		if err := diffstate.WriteFile(filepath.Join(dir, "102.state.txt"), &next); err != nil {
			t.Fatal(err)
		}
		const nodeID = 876591
		numbered := filepath.Join(dir, "102.osc.gz")
		unnumbered := filepath.Join(dir, "local.osc.gz")
		for _, file := range []struct{ path, changes string }{
			{numbered, fmt.Sprintf(`<create><node id="%d" lat="51" lon="9"/></create>`, nodeID)},
			{unnumbered, ""},
		} {
			var data bytes.Buffer
			gz := gzip.NewWriter(&data)
			if _, err := fmt.Fprintf(gz, "<osmChange>%s</osmChange>", file.changes); err != nil {
				t.Fatal(err)
			}
			if err := gz.Close(); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(file.path, data.Bytes(), 0644); err != nil {
				t.Fatal(err)
			}
		}
		runDiff := func(flags ...string) ([]byte, error) {
			args := []string{"diff", "-commit-latest",
				"-cachedir", ts.dir, "-diffdir", dir, "-mapping", ts.config.mappingFileName,
				"-connection", ts.config.connection, "-dbschema-production", ts.dbschemaProduction()}
			args = append(args, flags...)
			args = append(args, numbered, unnumbered)
			return exec.CommandContext(t.Context(), os.Args[0], args...).CombinedOutput()
		}
		if out, err := runDiff(); err == nil || !strings.Contains(string(out), "expected diff sequence 101, got 102") {
			t.Fatalf("expected a missing sequence error: %v\n%s", err, out)
		}
		// Simulate the publisher confirming that sequence 101 contained no changes.
		if out, err := runDiff("-force"); err != nil {
			t.Fatalf("resuming at sequence 102: %v\n%s", err, out)
		}
		got, err := diffstate.ParseFile(checkpoint)
		if err != nil {
			t.Fatal(err)
		}
		if got.Sequence != next.Sequence || !got.Time.Equal(next.Time) || got.URL != previous.URL {
			t.Errorf("checkpoint after mixed batch: %+v", got)
		}
		if _, err := os.Stat(filepath.Join(ts.dir, "diff-in-progress")); !os.IsNotExist(err) {
			t.Errorf("recovery marker after successful commit: %v", err)
		}
		c := ts.cache(t)
		defer c.Close()
		if _, err := c.Coords.GetCoord(nodeID); err != nil {
			t.Errorf("node from forced diff missing from cache: %v", err)
		}
	})

	// #######################################################################

	t.Run("NoDuplicates", func(t *testing.T) {
		// Relations/ways are only inserted once Checks #66

		for _, table := range []string{"osm_roads", "osm_landusages"} {
			rows, err := ts.db.Query(
				fmt.Sprintf(`SELECT osm_id, count(osm_id) FROM "%s"."%s" GROUP BY osm_id HAVING count(osm_id) > 1`,
					ts.dbschemaProduction(), table))
			if err != nil {
				t.Fatal(err)
			}
			var osmID, count int64
			for rows.Next() {
				if err := rows.Scan(&osmID, &count); err != nil {
					t.Fatal(err)
				}
				if table == "osm_roads" && osmID == 18001 {
					// # duplicate for TestNodeWayInsertedTwice is expected
					if count != 2 {
						t.Error("highway not inserted twice", osmID, count)
					}
				} else {
					t.Error("found duplicate way in osm_roads", osmID, count)
				}
			}
		}
	})

	t.Run("UpdatedLandusage", func(t *testing.T) {
		// Multipolygon relation was modified

		nd := osm.Node{Coord: osm.Coord{X: 13.4, Y: 47.5}}
		proj.NodeToMerc(&nd)
		point, err := geom.Point(ts.g, nd)
		if err != nil {
			t.Fatal(err)
		}
		poly := ts.queryGeom(t, "osm_landusages", -1001)
		// point not in polygon after update
		if ts.g.Intersects(point, poly) {
			t.Error("point intersects polygon")
		}
	})

	t.Run("PartialDelete", func(t *testing.T) {
		// Deleted relation but nodes are still cached

		cache := ts.cache(t)
		defer cache.Close()
		ts.assertCachedNode(t, cache, 2001)
		ts.assertCachedWay(t, cache, 2001)
		ts.assertCachedWay(t, cache, 2002)

		ts.assertRecords(t, []checkElem{
			{"osm_landusages", -2001, Missing, nil},
			{"osm_landusages", 2001, Missing, nil},
		})
	})

	t.Run("UpdatedNodes", func(t *testing.T) {
		// Nodes were added, modified or deleted

		c := ts.cache(t)
		defer c.Close()
		if _, err := c.Coords.GetCoord(10000); err != cache.ErrNotFound {
			t.Fatal("coord not missing")
		}

		ts.assertRecords(t, []checkElem{
			{"osm_places", 10001, "village", map[string]string{"name": "Bar"}},
			{"osm_places", 10002, "city", map[string]string{"name": "Baz"}},
		})
	})

	t.Run("LandusageToWaterarea2", func(t *testing.T) {
		// Parks converted to water moved from landusages to waterareas

		ts.assertRecords(t, []checkElem{
			{"osm_waterareas", 11001, "water", nil},
			{"osm_waterareas", -13001, "water", nil},

			{"osm_waterareas_gen0", 11001, "water", nil},
			{"osm_waterareas_gen0", -13001, "water", nil},

			{"osm_waterareas_gen1", 11001, "water", nil},
			{"osm_waterareas_gen1", -13001, "water", nil},

			{"osm_landusages", 11001, Missing, nil},
			{"osm_landusages", -13001, Missing, nil},

			{"osm_landusages_gen0", 11001, Missing, nil},
			{"osm_landusages_gen0", -13001, Missing, nil},

			{"osm_landusages_gen1", 11001, Missing, nil},
			{"osm_landusages_gen1", -13001, Missing, nil},

			{"osm_relation_members", -13001, "water", nil},
			{"osm_relation_members_gen1", -13001, "water", nil},
		})
	})

	t.Run("ChangedHoleTags2", func(t *testing.T) {
		// Newly tagged hole is inserted

		cache := ts.cache(t)
		defer cache.Close()
		ts.assertCachedWay(t, cache, 14001)
		ts.assertCachedWay(t, cache, 14011)

		ts.assertGeomArea(t, checkElem{"osm_waterareas", 14011, "water", nil}, 26672022534)
		ts.assertGeomArea(t, checkElem{"osm_landusages", -14001, "park", nil}, 10373692647)

		ts.assertRecords(t, []checkElem{
			{"osm_waterareas", -14011, Missing, nil},
			{"osm_landusages", -14001, "park", nil},
		})
	})

	t.Run("SplitOuterMultipolygonWay2", func(t *testing.T) {
		// Splitted outer way of multipolygon was inserted

		diffCache := ts.diffCache(t)
		defer diffCache.Close()
		assertRefs(t, diffCache.Ways.GetRefs, 15001, 15001)
		assertRefs(t, diffCache.Ways.GetRefs, 15002, 15001)

		ts.assertRecords(t, []checkElem{
			{"osm_landusages", 15001, Missing, nil},
			{"osm_roads", 15002, "residential", nil},
		})
		ts.assertGeomArea(t, checkElem{"osm_landusages", -15001, "park", nil}, 9816212157)
	})

	t.Run("MergeOuterMultipolygonWay2", func(t *testing.T) {
		// Merged outer way of multipolygon was inserted

		diffCache := ts.diffCache(t)
		defer diffCache.Close()
		assertRefs(t, diffCache.Ways.GetRefs, 16001, 16001)
		assertRefs(t, diffCache.Ways.GetRefs, 16002)

		cache := ts.cache(t)
		defer cache.Close()
		rel, err := cache.Relations.GetRelation(16001)
		if err != nil {
			t.Fatal(err)
		}
		if len(rel.Members) != 2 || rel.Members[0].ID != 16001 || rel.Members[1].ID != 16011 {
			t.Error("unexpected relation members", rel)
		}

		ts.assertRecords(t, []checkElem{
			{"osm_landusages", 16001, Missing, nil},
			{"osm_roads", 16002, Missing, nil},
		})
		ts.assertGeomArea(t, checkElem{"osm_landusages", -16001, "park", nil}, 12779346329)
	})

	t.Run("WayWithInvalidLayerUpdate", func(t *testing.T) {
		// Layer value is now a valid int32.
		ts.assertRecords(t, []checkElem{
			{"osm_roads", 17003, "residential", map[string]string{"z_order": "23"}},
		})
	})

	t.Run("NodeWayRefAfterDelete2", func(t *testing.T) {
		// Node does not referece deleted way

		diffCache := ts.diffCache(t)
		defer diffCache.Close()
		assertRefs(t, diffCache.Coords.GetRefs, 20001)
		c := ts.cache(t)
		defer c.Close()
		_, err := c.Coords.GetCoord(20002)
		if err != cache.ErrNotFound {
			t.Error("found deleted node")
		}

		ts.assertRecords(t, []checkElem{
			{"osm_roads", 20001, Missing, nil},
			{"osm_barrierpoints", 20001, "block", nil},
		})
	})

	t.Run("WayRelRefAfterDelete2", func(t *testing.T) {
		// Way does not referece deleted relation

		diffCache := ts.diffCache(t)
		defer diffCache.Close()
		assertRefs(t, diffCache.Ways.GetRefs, 21001)

		ts.assertRecords(t, []checkElem{
			{"osm_roads", 21001, "residential", nil},
			{"osm_landusages", 21001, Missing, nil},
			{"osm_landusages", -21001, Missing, nil},
		})
	})

	t.Run("ResidentialToSecondary2", func(t *testing.T) {
		// New secondary (from residential) is now in roads_gen0/1.

		ts.assertRecords(t, []checkElem{
			{"osm_roads", 40001, "secondary", nil},
			{"osm_roads_gen0", 40001, "secondary", nil},
			{"osm_roads_gen1", 40001, "secondary", nil},
		})
	})

	t.Run("RelationAfterRemove", func(t *testing.T) {
		// Relation is deleted and way is still present.
		ts.assertRecords(t, []checkElem{
			{"osm_buildings", 50011, "yes", nil},
			{"osm_landusages", 50021, Missing, nil},
			{"osm_landusages", -50021, Missing, nil},
		})
	})

	t.Run("RelationWithoutTags2", func(t *testing.T) {
		// Relation without tags is removed.

		c := ts.cache(t)
		defer c.Close()
		ts.assertCachedWay(t, c, 50111)

		_, err := c.Ways.GetWay(20002)
		if err != cache.ErrNotFound {
			t.Error("found deleted node")
		}

		ts.assertRecords(t, []checkElem{
			{"osm_buildings", 50111, "yes", nil},
			{"osm_buildings", 50121, Missing, nil},
			{"osm_buildings", -50121, Missing, nil},
		})
	})

	t.Run("DuplicateIDs2", func(t *testing.T) {
		// Only relation/way with same ID was deleted.

		ts.assertRecords(t, []checkElem{
			{"osm_buildings", 51001, "way", nil},
			{"osm_buildings", -51001, Missing, nil},
			{"osm_buildings", 51011, Missing, nil},
			{"osm_buildings", -51011, "mp", nil},
		})
	})

	t.Run("RelationUpdatedByNode2", func(t *testing.T) {
		// Relations was updated after modified node.

		ts.assertGeomArea(t, checkElem{"osm_buildings", -52121, "yes", nil}, 16276874827)
	})

	t.Run("InvalidPolygonUpdatedByNode", func(t *testing.T) {
		// Modified node fixes the ring without an explicit way update.
		ts.assertGeomValid(t, checkElem{"osm_landusages", 52211, "park", nil})
	})

	t.Run("InvalidRelationUpdatedByNode", func(t *testing.T) {
		// Modified node fixes the member ring without an explicit relation update.
		ts.assertGeomValid(t, checkElem{"osm_landusages", -52321, "forest", nil})
	})

	t.Run("DuplicateNodeCreate", func(t *testing.T) {
		// Duplicate 'create node' does not result in duplicate way.

		ts.assertRecords(t, []checkElem{
			{"osm_buildings", 53111, "way", nil},
		})
	})

	t.Run("UpdatedWay2", func(t *testing.T) {
		// All nodes of straightened way are updated.

		// new length 0.1 degree
		ts.assertGeomLength(t, checkElem{"osm_roads", 60000, "park", nil}, 20037508.342789244/180.0/10.0)
	})

	t.Run("UpdateNodeToCoord2", func(t *testing.T) {
		// Node is becomes coord after tags are removed.

		ts.assertRecords(t, []checkElem{
			{"osm_amenities", 70001, Missing, nil},
			{"osm_amenities", 70002, "police", nil},
		})
	})

	t.Run("NoDuplicateInsert", func(t *testing.T) {
		// Relation is not inserted again if a nother relation with the same way was modified
		// Checks #65

		ts.assertRecords(t, []checkElem{
			{"osm_landusages", -201191, "park", nil},
			{"osm_landusages", -201192, "forest", nil},
			{"osm_roads", 201151, "residential", nil},
		})
	})

	t.Run("UnsupportedRelation", func(t *testing.T) {
		// Unsupported relation type is not inserted with update

		ts.assertRecords(t, []checkElem{
			{"osm_landusages", -201291, Missing, nil},
			{"osm_landusages", 201251, "park", nil},
		})
	})

	// #######################################################################

	t.Run("DeployRevert", func(t *testing.T) {
		if ts.tableExists(t, ts.dbschemaImport(), "osm_roads") {
			t.Fatalf("table osm_roads exists in schema %s", ts.dbschemaImport())
		}
		if !ts.tableExists(t, ts.dbschemaProduction(), "osm_roads") {
			t.Fatalf("table osm_roads does not exists in schema %s", ts.dbschemaProduction())
		}
		if ts.tableExists(t, ts.dbschemaBackup(), "osm_roads") {
			t.Fatalf("table osm_roads exists in schema %s", ts.dbschemaBackup())
		}

		ts.importOsm(t)

		if !ts.tableExists(t, ts.dbschemaImport(), "osm_roads") {
			t.Fatalf("table osm_roads does not exists in schema %s", ts.dbschemaImport())
		}
		if !ts.tableExists(t, ts.dbschemaProduction(), "osm_roads") {
			t.Fatalf("table osm_roads does not exists in schema %s", ts.dbschemaProduction())
		}
		if ts.tableExists(t, ts.dbschemaBackup(), "osm_roads") {
			t.Fatalf("table osm_roads exists in schema %s", ts.dbschemaBackup())
		}

		ts.deployOsm(t)

		if ts.tableExists(t, ts.dbschemaImport(), "osm_roads") {
			t.Fatalf("table osm_roads exists in schema %s", ts.dbschemaImport())
		}
		if !ts.tableExists(t, ts.dbschemaProduction(), "osm_roads") {
			t.Fatalf("table osm_roads does not exists in schema %s", ts.dbschemaProduction())
		}
		if !ts.tableExists(t, ts.dbschemaBackup(), "osm_roads") {
			t.Fatalf("table osm_roads does exists in schema %s", ts.dbschemaBackup())
		}

		ts.revertDeployOsm(t)

		if !ts.tableExists(t, ts.dbschemaImport(), "osm_roads") {
			t.Fatalf("table osm_roads does not exists in schema %s", ts.dbschemaImport())
		}
		if !ts.tableExists(t, ts.dbschemaProduction(), "osm_roads") {
			t.Fatalf("table osm_roads does not exists in schema %s", ts.dbschemaProduction())
		}
		if ts.tableExists(t, ts.dbschemaBackup(), "osm_roads") {
			t.Fatalf("table osm_roads exists in schema %s", ts.dbschemaBackup())
		}
	})

	t.Run("RemoveBackup", func(t *testing.T) {
		if !ts.tableExists(t, ts.dbschemaImport(), "osm_roads") {
			t.Fatalf("table osm_roads does not exists in schema %s", ts.dbschemaImport())
		}
		if !ts.tableExists(t, ts.dbschemaProduction(), "osm_roads") {
			t.Fatalf("table osm_roads does not exists in schema %s", ts.dbschemaProduction())
		}
		if ts.tableExists(t, ts.dbschemaBackup(), "osm_roads") {
			t.Fatalf("table osm_roads exists in schema %s", ts.dbschemaBackup())
		}

		ts.deployOsm(t)

		if ts.tableExists(t, ts.dbschemaImport(), "osm_roads") {
			t.Fatalf("table osm_roads exists in schema %s", ts.dbschemaImport())
		}
		if !ts.tableExists(t, ts.dbschemaProduction(), "osm_roads") {
			t.Fatalf("table osm_roads does not exists in schema %s", ts.dbschemaProduction())
		}
		if !ts.tableExists(t, ts.dbschemaBackup(), "osm_roads") {
			t.Fatalf("table osm_roads does exists in schema %s", ts.dbschemaBackup())
		}

		ts.removeBackupOsm(t)

		if ts.tableExists(t, ts.dbschemaImport(), "osm_roads") {
			t.Fatalf("table osm_roads exists in schema %s", ts.dbschemaImport())
		}
		if !ts.tableExists(t, ts.dbschemaProduction(), "osm_roads") {
			t.Fatalf("table osm_roads does not exists in schema %s", ts.dbschemaProduction())
		}
		if ts.tableExists(t, ts.dbschemaBackup(), "osm_roads") {
			t.Fatalf("table osm_roads exists in schema %s", ts.dbschemaBackup())
		}
	})

	t.Run("BulkCopyFailure", func(t *testing.T) {
		for _, n := range []int{1, 2048} {
			// One row fails at the final COPY flush. More than a COPY buffer can
			// already fail in the asynchronous insert worker.
			t.Run(fmt.Sprintf("%d_rows", n), func(t *testing.T) {
				dir := t.TempDir()
				c := cache.NewOSMCache(dir)
				if err := c.Open(); err != nil {
					t.Fatal(err)
				}
				nodes := make([]osm.Node, n)
				for i := range nodes {
					nodes[i] = osm.Node{Element: osm.Element{ID: int64(i + 1), Tags: osm.Tags{"place": "city", "name": strings.Repeat("a", 128) + "\x00"}}}
				}
				if _, err := c.Nodes.PutNodes(nodes); err != nil {
					t.Fatal(err)
				}
				if err := c.Close(); err != nil {
					t.Fatal(err)
				}
				ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
				defer cancel()
				out, err := exec.CommandContext(ctx, os.Args[0], "import", "-write", "-cachedir", dir,
					"-mapping", ts.config.mappingFileName, "-connection", ts.config.connection,
					"-dbschema-import", ts.dbschemaImport()).CombinedOutput()
				if _, ok := err.(*exec.ExitError); !ok || ctx.Err() != nil ||
					!strings.Contains(string(out), `COPY into "osm_places"`) || !strings.Contains(string(out), `SQLSTATE "22021"`) ||
					strings.Contains(string(out), "osm_id=") {
					t.Fatalf("expected COPY failure for osm_places with SQLSTATE 22021: %v\n%s", err, out)
				}
				var rows int
				if err := ts.db.QueryRow("SELECT count(*) FROM " + ts.dbschemaImport() + ".osm_places").Scan(&rows); err != nil || rows != 0 {
					t.Fatalf("places after failed COPY: %d, %v", rows, err)
				}
			})
		}
	})

	t.Run("DiffFailure", func(t *testing.T) {
		const road = 876502
		createRoad := fmt.Sprintf(`<create><way id="%d"><nd ref="40001"/><nd ref="40002"/><tag k="highway" v="primary"/></way></create>`, road)
		for _, tc := range []struct {
			name, changes, rejectTable, want string
		}{
			{"Parser", "", "", "checksum"},
			{"MarkerWrite", createRoad, "", "diff-in-progress"},
			{"Insert", createRoad, "osm_roads", `SQLSTATE "23514"`},
			{"Generalize", createRoad, "osm_roads_gen1", "updating generalized tables"},
			{"Checkpoint", createRoad, "", "writing checkpoint"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				dir := t.TempDir()
				cacheDir := t.TempDir()
				if err := os.CopyFS(cacheDir, os.DirFS(ts.dir)); err != nil {
					t.Fatal(err)
				}
				path := filepath.Join(dir, "002.osc.gz")
				checkpoint := filepath.Join(dir, "last.state.txt")
				state := "timestamp=2024-01-01T00\\:00\\:00Z\nsequenceNumber="
				if err := os.WriteFile(checkpoint, []byte(state+"1\n"), 0644); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(filepath.Join(dir, "002.state.txt"), []byte(state+"2\n"), 0644); err != nil {
					t.Fatal(err)
				}
				var data bytes.Buffer
				gz := gzip.NewWriter(&data)
				if _, err := fmt.Fprintf(gz, "<osmChange>%s</osmChange>", tc.changes); err != nil {
					t.Fatal(err)
				}
				if err := gz.Close(); err != nil {
					t.Fatal(err)
				}
				if tc.name == "Parser" {
					data.Bytes()[data.Len()-8] ^= 1
				}
				if err := os.WriteFile(path, data.Bytes(), 0644); err != nil {
					t.Fatal(err)
				}
				if tc.name == "Checkpoint" {
					if err := os.Mkdir(checkpoint+"~", 0755); err != nil {
						t.Fatal(err)
					}
				}
				if tc.name == "MarkerWrite" {
					if err := os.Mkdir(filepath.Join(cacheDir, "diff-in-progress~"), 0755); err != nil {
						t.Fatal(err)
					}
				}
				if tc.rejectTable != "" {
					table := ts.dbschemaProduction() + "." + tc.rejectTable
					if _, err := ts.db.Exec(fmt.Sprintf("ALTER TABLE %s ADD CONSTRAINT reject_road CHECK (osm_id <> %d)", table, road)); err != nil {
						t.Fatal(err)
					}
					t.Cleanup(func() {
						if _, err := ts.db.Exec("ALTER TABLE " + table + " DROP CONSTRAINT reject_road"); err != nil {
							t.Error(err)
						}
					})
				}
				ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
				defer cancel()
				out, err := exec.CommandContext(ctx, os.Args[0], "diff", "-cachedir", cacheDir, "-diffdir", dir,
					"-mapping", ts.config.mappingFileName, "-connection", ts.config.connection,
					"-dbschema-production", ts.dbschemaProduction(), path).CombinedOutput()
				if _, ok := err.(*exec.ExitError); !ok || ctx.Err() != nil {
					t.Fatalf("expected failed diff: %v\n%s", err, out)
				}
				for _, want := range []string{tc.want, path, "#2", tc.rejectTable} {
					if !strings.Contains(string(out), want) {
						t.Errorf("missing %q in error output:\n%s", want, out)
					}
				}
				if strings.Contains(string(out), "Finished: Importing #2 ") {
					t.Errorf("failed diff logged as finished:\n%s", out)
				}
				if tc.name == "Parser" && strings.Contains(string(out), "Finished: Parsing changes,") {
					t.Errorf("failed parser logged as finished:\n%s", out)
				}
				if tc.name == "Generalize" && strings.Contains(string(out), "Finished: Updating generalized tables") {
					t.Errorf("failed generalization logged as finished:\n%s", out)
				}
				got, err := os.ReadFile(checkpoint)
				if err != nil || string(got) != state+"1\n" {
					t.Errorf("checkpoint after failure: %q, %v", got, err)
				}
				if r := ts.query(t, "osm_roads", road, nil); r.missing != (tc.name != "Checkpoint") {
					t.Errorf("road missing after %s failure: %v", tc.name, r.missing)
				}
				marker := filepath.Join(cacheDir, "diff-in-progress")
				record, err := os.ReadFile(marker)
				if tc.name == "Parser" || tc.name == "MarkerWrite" {
					if !os.IsNotExist(err) {
						t.Errorf("unexpected marker %q, %v", record, err)
					}
					c := cache.NewOSMCache(cacheDir)
					if err := c.OpenExisting(); err != nil {
						t.Fatal(err)
					}
					_, wayErr := c.Ways.GetWay(road)
					if err := c.Close(); err != nil || wayErr != cache.ErrNotFound {
						t.Errorf("cache after failure before applying diff: lookup %v, close %v", wayErr, err)
					}
				} else if err != nil || !strings.Contains(string(record), "#2") ||
					!strings.Contains(string(out), "restore") || !strings.Contains(string(out), marker) {
					t.Errorf("expected recovery instructions and marker for #2, got %q, %v\n%s", record, err, out)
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
