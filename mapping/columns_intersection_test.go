package mapping

import (
	"math/rand"
	"os"
	"path/filepath"
	"testing"

	osm "github.com/omniscale/go-osm/v2"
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

func TestIntersectsFeatureFieldPoles(t *testing.T) {
	geojsonPath := filepath.Join(t.TempDir(), "poles.geojson")
	content := `{
		"type": "FeatureCollection",
		"features": [
			{
				"type": "Feature",
				"properties": {"iso1A2": "AQ"},
				"geometry": {
					"type": "Polygon",
					"coordinates": [[[180, -60], [180, -90], [-180, -90], [-180, -60], [180, -60]]]
				}
			},
			{
				"type": "Feature",
				"properties": {"iso1A2": "ARCTIC"},
				"geometry": {
					"type": "Polygon",
					"coordinates": [[[-180, 60], [180, 60], [180, 90], [-180, 90], [-180, 60]]]
				}
			}
		]
	}`
	if err := os.WriteFile(geojsonPath, []byte(content), 0600); err != nil {
		t.Fatal(err)
	}

	makeValue, err := MakeIntersectsFeatureField("",
		AvailableColumnTypes["intersection"],
		config.Column{
			Name: "country",
			Type: "geojson_intersects_feature",
			Args: map[string]any{"geojson": geojsonPath, "property": "iso1A2"},
		},
	)
	if err != nil {
		t.Fatal(err)
	}

	match := Match{}
	elem := osm.Element{}
	g := geos.NewGeos()
	defer g.Finish()

	// Point in Antarctica (McMurdo Station)
	aqPoint := g.Point(proj.WgsToMerc(166.6667, -77.85))
	defer g.Destroy(aqPoint)
	if value := makeValue("", &elem, &geomp.Geometry{Geom: aqPoint, RowContext: g}, match); value != "AQ" {
		t.Errorf("expected AQ, got %v", value)
	}

	// LineString inside Antarctica (-70 to -75)
	x3, y3 := proj.WgsToMerc(10, -70)
	x4, y4 := proj.WgsToMerc(11, -75)
	aqInsideLine, err := geomp.LineString(g, []osm.Node{{Long: x3, Lat: y3}, {Long: x4, Lat: y4}})
	if err != nil {
		t.Fatal(err)
	}
	defer g.Destroy(aqInsideLine)
	if value := makeValue("", &elem, &geomp.Geometry{Geom: aqInsideLine, RowContext: g}, match); value != "AQ" {
		t.Errorf("expected AQ for inside linestring, got %v", value)
	}

	// Verify loaded polygon geometries are valid and have finite bounds.
	set, err := loadFeatures(config.Column{
		Name: "country",
		Type: "geojson_intersects_feature",
		Args: map[string]any{"geojson": geojsonPath, "property": "iso1A2"},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer set.close()
	for i := range set.features {
		if !g.IsValid(set.features[i].geom) {
			t.Errorf("feature %d geometry is not valid", i)
		}
	}

	// Point in Arctic (Svalbard)
	arcticPoint := g.Point(proj.WgsToMerc(15.63, 78.22))
	defer g.Destroy(arcticPoint)
	if value := makeValue("", &elem, &geomp.Geometry{Geom: arcticPoint, RowContext: g}, match); value != "ARCTIC" {
		t.Errorf("expected ARCTIC, got %v", value)
	}

	// Point at equator should not match either polar polygon
	eqPoint := g.Point(proj.WgsToMerc(0, 0))
	defer g.Destroy(eqPoint)
	if value := makeValue("", &elem, &geomp.Geometry{Geom: eqPoint, RowContext: g}, match); value != nil {
		t.Errorf("expected nil, got %v", value)
	}
}
