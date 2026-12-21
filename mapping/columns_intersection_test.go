package mapping

import (
	"errors"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"testing"

	osm "github.com/omniscale/go-osm/v3"
	geomp "github.com/omniscale/imposm3/geom"
	"github.com/omniscale/imposm3/geom/geos"
	"github.com/omniscale/imposm3/mapping/config"
	"github.com/omniscale/imposm3/proj"
)

func TestIntersectsFeatureField(t *testing.T) {
	makeValue, err := MakeIntersectsFeatureField("",
		AvailableColumnTypes["intersection"],
		config.Column{
			Name: "country",
			Key:  "",
			Type: "intersection",
			Args: map[string]any{"geojson": "be_nl_bounds.geojson", "property": "FIPS_CNTRY"},
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	match := Match{}
	elem := osm.Element{}
	geom := geomp.Geometry{}
	g := geos.NewGeos()

	geom.Geom = g.Point(proj.WgsToMerc(6.76976, 52.60763)) // Germany
	if value := makeValue("", &elem, &geom, match); value != nil {
		t.Error("expected nil, got", value)
	}
	geom.Geom = g.Point(proj.WgsToMerc(5.40129, 52.69766)) // IJsselmeer, not in bounds
	if value := makeValue("", &elem, &geom, match); value != nil {
		t.Error("got", value)
	}
	geom.Geom = g.Point(proj.WgsToMerc(4.8542, 52.5726))
	if value := makeValue("", &elem, &geom, match); value != "NL" {
		t.Error("got", value)
	}

	geom.Geom = g.Point(proj.WgsToMerc(5.04529, 51.40216))
	if value := makeValue("", &elem, &geom, match); value != "BE" {
		t.Error("got", value)
	}
}

func TestIntersectsField(t *testing.T) {
	makeValue, err := MakeIntersectsField("",
		AvailableColumnTypes["intersection"],
		config.Column{
			Name: "country",
			Key:  "",
			Type: "intersection",
			Args: map[string]any{"geojson": "be_nl_bounds.geojson"},
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	match := Match{}
	elem := osm.Element{}
	geom := geomp.Geometry{}
	g := geos.NewGeos()

	geom.Geom = g.Point(proj.WgsToMerc(6.76976, 52.60763)) // Germany
	if value := makeValue("", &elem, &geom, match); value != false {
		t.Error("expected false, got", value)
	}
	geom.Geom = g.Point(proj.WgsToMerc(5.40129, 52.69766)) // IJsselmeer, not in bounds
	if value := makeValue("", &elem, &geom, match); value != false {
		t.Error("got", value)
	}
	geom.Geom = g.Point(proj.WgsToMerc(4.8542, 52.5726))
	if value := makeValue("", &elem, &geom, match); value != true {
		t.Error("got", value)
	}

	geom.Geom = g.Point(proj.WgsToMerc(5.04529, 51.40216))
	if value := makeValue("", &elem, &geom, match); value != true {
		t.Error("got", value)
	}
}

func BenchmarkIntersectsFeatureField(b *testing.B) {
	makeValue, err := MakeIntersectsFeatureField("",
		AvailableColumnTypes["intersection"],
		config.Column{
			Name: "country",
			Key:  "",
			Type: "intersection",
			Args: map[string]any{"geojson": "be_nl_bounds.geojson", "property": "FIPS_CNTRY"},
		},
	)
	if err != nil {
		b.Fatal(err)
	}
	match := Match{}
	elem := osm.Element{}
	g := geos.NewGeos()
	defer g.Finish()
	hits := 0
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		// 2,49 : 9,54
		p := g.Point(proj.WgsToMerc(rand.Float64()*7+2, rand.Float64()*5+49))
		geom := geomp.Geometry{Geom: p, RowContext: g}
		if value := makeValue("", &elem, &geom, match); value == "BE" || value == "NL" {
			hits += 1
		}
		g.Destroy(p)
	}
	if b.N > 100 && hits < 1 {
		b.Error("expected more hits than", hits)
	}
}

func BenchmarkIntersectsField(b *testing.B) {
	makeValue, err := MakeIntersectsField("",
		AvailableColumnTypes["intersection"],
		config.Column{
			Name: "country",
			Key:  "",
			Type: "intersection",
			Args: map[string]any{"geojson": "be_nl_bounds.geojson"},
		},
	)
	if err != nil {
		b.Fatal(err)
	}
	match := Match{}
	elem := osm.Element{}
	g := geos.NewGeos()
	defer g.Finish()
	hits := 0
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		// 2,49 : 9,54
		p := g.Point(proj.WgsToMerc(rand.Float64()*7+2, rand.Float64()*5+49))
		geom := geomp.Geometry{Geom: p, RowContext: g}
		if value := makeValue("", &elem, &geom, match); value == true {
			hits += 1
		}
		g.Destroy(p)
	}
	if b.N > 100 && hits < 1 {
		b.Error("expected more hits than", hits)
	}
}

func intersectionMappingYAML(path string) []byte {
	return fmt.Appendf(nil, `tables:
  places:
    type: point
    mapping: {place: [city]}
    columns:
      - {name: inside, type: geojson_intersects, args: {geojson: %q}}
      - {name: area, type: geojson_intersects_feature, args: {geojson: %q, property: name}}
`, path, path)
}

func TestIntersectionColumnPaths(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "areas.geojson")
	const areas = `{"type":"Polygon","coordinates":[[[0,0],[1,0],[1,1],[0,1],[0,0]]]}`
	if err := os.WriteFile(path, []byte(areas), 0644); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, path string
		wantErr    error
	}{
		{"relative to mapping", "areas.geojson", nil},
		{"absolute", path, nil},
		{"only in working directory", "be_nl_bounds.geojson", os.ErrNotExist},
	} {
		t.Run(tc.name, func(t *testing.T) {
			filename := filepath.Join(dir, "mapping.yml")
			if err := os.WriteFile(filename, intersectionMappingYAML(tc.path), 0644); err != nil {
				t.Fatal(err)
			}
			m, err := FromFile(filename)
			if m != nil {
				m.Close()
			}
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("got %v, want %v", err, tc.wantErr)
			}
		})
	}
}

func TestIntersectionColumnSRID(t *testing.T) {
	path := filepath.Join(t.TempDir(), "polar.geojson")
	const input = `{"type":"Feature","properties":{"name":"north"},"geometry":{
		"type":"Polygon","coordinates":[[[0,84],[1,84],[1,86],[3,86],[3,84],[4,84],[4,87],[0,87],[0,84]]]}}`
	if err := os.WriteFile(path, []byte(input), 0644); err != nil {
		t.Fatal(err)
	}
	data := intersectionMappingYAML(path)
	g := geos.NewGeos()
	defer g.Finish()
	node := osm.Node{Element: osm.Element{Tags: osm.Tags{"place": "city"}}}
	for _, srid := range []int{3857, 4326} {
		m, err := NewForSRID(data, srid)
		if err != nil {
			t.Fatal(err)
		}
		defer m.Close()
		match := m.PointMatcher.MatchNode(&node)[0]
		for _, tc := range []struct {
			lon, lat float64
			inside   bool
		}{
			{0.5, 85, true}, {3.5, 85, true}, {2, 85, false}, {2, 86.5, srid == 4326},
		} {
			x, y := tc.lon, tc.lat
			if srid == 3857 {
				x, y = proj.WgsToMerc(x, y)
			}
			point := g.Point(x, y)
			row := match.Row(&node.Element, &geomp.Geometry{Geom: point, RowContext: g})
			g.Destroy(point)
			var want any
			if tc.inside {
				want = "north"
			}
			if row[0] != tc.inside || row[1] != want {
				t.Errorf("EPSG:%d at (%g,%g) got %v, want [%t %v]", srid, tc.lon, tc.lat, row, tc.inside, want)
			}
		}
	}
}

func TestMappingClosesIntersectionFeatures(t *testing.T) {
	m, err := New([]byte(`tables:
  places:
    type: point
    mapping: {place: [city]}
    columns:
      - {name: country, type: geojson_intersects_feature, args: {geojson: be_nl_bounds.geojson, property: FIPS_CNTRY}}
`))
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	if len(m.intersectionColumns) != 1 {
		t.Fatalf("expected one feature set, got %d", len(m.intersectionColumns))
	}
	g := geos.NewGeos()
	defer g.Finish()
	point := g.Point(proj.WgsToMerc(4.8542, 52.5726))
	defer g.Destroy(point)
	node := osm.Node{Element: osm.Element{Tags: osm.Tags{"place": "city"}}}
	match := m.PointMatcher.MatchNode(&node)
	if len(match) != 1 {
		t.Fatal("expected a matching table")
	}
	row := match[0].Row(&node.Element, &geomp.Geometry{Geom: point, RowContext: g})
	if len(row) != 1 || row[0] != "NL" {
		t.Fatal(row)
	}
	set := m.intersectionColumns[0].set
	m.Close()
	if len(m.intersectionColumns) != 0 || len(set.features) != 0 {
		t.Fatal("closed mapping retained its features")
	}
	if !g.IsValid(point) {
		t.Fatal("writer context should still be usable after closing the mapping")
	}
}
