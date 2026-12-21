package test

import (
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

func TestGeoJSONIntersections4326(t *testing.T) {
	if testing.Short() {
		t.Skip("system test skipped with -test.short")
	}
	t.Parallel()

	dir := t.TempDir()
	path := filepath.Join(dir, "areas.geojson")
	// Node 10001 moves from (1, 1) to (1, -1) in expire_tiles.osc.
	const areas = `{"type":"FeatureCollection","features":[
		{"type":"Feature","properties":{"name":"north"},"geometry":{"type":"Polygon","coordinates":[[[0.5,0],[1.5,0],[1.5,2],[0.5,2],[0.5,0]]]}},
		{"type":"Feature","properties":{"name":"south"},"geometry":{"type":"Polygon","coordinates":[[[0.5,0],[1.5,0],[1.5,-2],[0.5,-2],[0.5,0]]]}}
	]}`
	if err := os.WriteFile(path, []byte(areas), 0644); err != nil {
		t.Fatal(err)
	}
	mappingFile := filepath.Join(dir, "mapping.yml")
	mapping := fmt.Appendf(nil, `tables:
  pois:
    type: point
    mapping: {amenity: [shop]}
    columns:
      - {name: osm_id, type: id}
      - {name: geometry, type: geometry}
      - {name: inside, type: geojson_intersects, args: {geojson: %q}}
      - {name: area, type: geojson_intersects_feature, args: {geojson: %q, property: name}}
`, path, path)
	if err := os.WriteFile(mappingFile, mapping, 0644); err != nil {
		t.Fatal(err)
	}
	db, err := sql.Open("pgx", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ts := importTestSuite{
		name: "geojson4326",
		db:   db,
		config: importConfig{
			connection:      "postgis://",
			cacheDir:        t.TempDir(),
			srid:            "4326",
			osmFileName:     "build/expire_tiles.pbf",
			mappingFileName: mappingFile,
		},
	}
	ts.dropSchemas()
	defer ts.dropSchemas()
	query := "SELECT ST_SRID(geometry), inside, area FROM " + ts.dbschemaProduction() + ".osm_pois WHERE osm_id=10001"
	check := func(want string) {
		t.Helper()
		var srid int
		var inside bool
		var area sql.NullString
		if err := db.QueryRow(query).Scan(&srid, &inside, &area); err != nil {
			t.Fatal(err)
		}
		if srid != 4326 || !inside || area.String != want {
			t.Errorf("got (%d, %t, %q), want (4326, true, %q)", srid, inside, area.String, want)
		}
	}
	ts.importOsm(t)
	ts.deployOsm(t)
	check("north")
	ts.updateOsm(t, "build/expire_tiles.osc.gz")
	check("south")
}
