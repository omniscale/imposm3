package geojson

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/omniscale/imposm3/log"
)

func TestParsePolygon(t *testing.T) {
	r := bytes.NewBufferString(`{"type": "Polygon", "coordinates": [[[8, 50], [11, 50], [11, 53], [8, 53], [8, 50]]]}`)
	features, err := ParseGeoJSON(r)

	if err != nil {
		t.Fatal(err)
	}

	if len(features) != 1 {
		t.Fatal(features)
	}

	if len(features[0].Polygon[0]) != 5 {
		t.Fatal(features)
	}

	// ignore z values
	r = bytes.NewBufferString(`{"type": "Polygon", "coordinates": [[[8, 50, 0], [11, 50, 0], [11, 53, 0], [8, 53, 0], [8, 50, 0]]]}`)
	features, err = ParseGeoJSON(r)

	if err != nil {
		t.Fatal(err)
	}

	if len(features) != 1 {
		t.Fatal(features)
	}

	if len(features[0].Polygon[0]) != 5 {
		t.Fatal(features)
	}

	if p := features[0].Polygon[0][0]; p.Long != 8.0 || p.Lat != 50 {
		t.Fatal(features)
	}

	// with hole
	r = bytes.NewBufferString(`{"type": "Polygon", "coordinates": [[[8, 50], [11, 50], [11, 53], [8, 53], [8, 50]], [[9, 51], [10, 51], [10, 52], [9, 52], [9, 51]]]}`)
	features, err = ParseGeoJSON(r)

	if err != nil {
		t.Fatal(err)
	}

	if len(features) != 1 {
		t.Fatal(features)
	}

	if len(features[0].Polygon) != 2 {
		t.Fatal(features)
	}

}

func TestParseMultiPolygon(t *testing.T) {
	r := bytes.NewBufferString(`{"type": "MultiPolygon", "coordinates":
        [[[[8, 50], [11, 50], [11, 53], [8, 50]]],
        [[[8, 50], [11, 50], [11, 53], [8, 50]]]]
    }`)
	features, err := ParseGeoJSON(r)

	if err != nil {
		t.Fatal(err)
	}

	if len(features) != 2 {
		t.Fatal(features)
	}
}

func TestParseFeature(t *testing.T) {
	r := bytes.NewBufferString(`{"type": "Feature", "geometry": {
        "type": "Polygon", "coordinates": [[[8, 50], [11, 50], [11, 53], [8, 53], [8, 50]]]
    }}`)
	features, err := ParseGeoJSON(r)

	if err != nil {
		t.Fatal(err)
	}

	if len(features) != 1 {
		t.Fatal(features)
	}
	if len(features[0].Polygon[0]) != 5 {
		t.Fatal(features)
	}
}

func TestParseFeatureCollection(t *testing.T) {
	r := bytes.NewBufferString(`{"type": "FeatureCollection", "features": [
        {"type": "Feature", "geometry":
            {"type": "Polygon", "coordinates": [[[8, 50], [11, 50], [11, 53], [8, 53], [8, 50]]]}
        },
        {"type": "Feature", "geometry":
            {"type": "Polygon", "coordinates": [[[8, 50], [11, 50], [11, 53], [8, 53], [8, 50]]]}
        }
    ]}`)
	features, err := ParseGeoJSON(r)

	if err != nil {
		t.Fatal(err)
	}

	if len(features) != 2 {
		t.Fatal(features)
	}
	if len(features[0].Polygon[0]) != 5 {
		t.Fatal(features)
	}
	if len(features[1].Polygon[0]) != 5 {
		t.Fatal(features)
	}
}

func TestParseProperties(t *testing.T) {
	r := bytes.NewBufferString(`{"type": "FeatureCollection", "features": [
        {"type": "Feature", "properties": {"foo": "bar", "baz": 42}, "geometry":
            {"type": "Polygon", "coordinates": [[[8, 50], [11, 50], [11, 53], [8, 53], [8, 50]]]}
        },
        {"type": "Feature", "geometry":
            {"type": "Polygon", "coordinates": [[[8, 50], [11, 50], [11, 53], [8, 53], [8, 50]]]}
        }
    ]}`)
	features, err := ParseGeoJSON(r)

	if err != nil {
		t.Fatal(err)
	}

	if len(features) != 2 {
		t.Fatal(features)
	}
	if v, ok := features[0].Properties["foo"]; !ok || v != "bar" {
		t.Errorf("foo != bar, but '%v'", v)
	}
	if v, ok := features[0].Properties["baz"]; !ok || v != "42" {
		t.Errorf("baz != 42, but '%v'", v)
	}

	if len(features[0].Polygon[0]) != 5 {
		t.Fatal(features)
	}
	if len(features[1].Polygon[0]) != 5 {
		t.Fatal(features)
	}
}

func TestSkipNullAndEmptyGeometries(t *testing.T) {
	const input = `{"type":"FeatureCollection","features":[
		{"type":"Feature","geometry":null},
		{"type":"Feature","geometry":{"type":"Polygon","coordinates":[]}},
		{"type":"Feature","properties":{"name":"keep"},"geometry":{"type":"MultiPolygon","coordinates":[
			[[[8,50],[11,50],[11,53],[8,50]]],
			[[[12,50],[13,50],[13,53],[12,50]]]
		]}},
		{"type":"Feature","geometry":{"type":"MultiPolygon","coordinates":[]}}
	]}`
	path := filepath.Join(t.TempDir(), "regions.geojson")
	if err := os.WriteFile(path, []byte(input), 0644); err != nil {
		t.Fatal(err)
	}
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	var output bytes.Buffer
	defer log.DefaultLogger.SetOutput(log.DefaultLogger.Writer())
	log.DefaultLogger.SetOutput(&output)

	features, err := ParseGeoJSON(f)
	if err != nil {
		t.Fatal(err)
	}
	if len(features) != 2 {
		t.Fatalf("got %d polygons, want 2", len(features))
	}
	for _, feature := range features {
		if feature.Properties["name"] != "keep" {
			t.Errorf("lost properties on polygon: %v", feature)
		}
	}
	warning := output.String()
	if strings.Count(warning, "[warn]") != 1 || !strings.Contains(warning, path) || !strings.Contains(warning, "skipped 3") {
		t.Errorf("expected one warning with filename and skip count, got %q", warning)
	}
}

func TestNoUsablePolygons(t *testing.T) {
	for _, input := range []string{
		`{"type":"Feature","geometry":null}`,
		`{"type":"Polygon","coordinates":[]}`,
		`{"type":"MultiPolygon","coordinates":[]}`,
		`{"type":"FeatureCollection","features":[]}`,
		`{"type":"FeatureCollection","features":[{"type":"Feature","geometry":null}]}`,
	} {
		_, err := ParseGeoJSON(strings.NewReader(input))
		if err == nil || !strings.Contains(err.Error(), "no usable polygons") {
			t.Errorf("parsing %s: got %v, want no usable polygons", input, err)
		}
	}
}

func TestMalformedGeometryInCollection(t *testing.T) {
	for _, tc := range []struct{ feature, want string }{
		{`{"type":"Feature"}`, "missing geometry"},
		{`{"type":"Feature","geometry":{"type":"Polygon"}}`, "coordinates"},
		{`{"type":"Feature","geometry":{"type":"MultiPolygon","coordinates":null}}`, "coordinates"},
		{`{"type":"Feature","geometry":{"type":"Polygon","coordinates":[[]]}}`, "empty ring"},
		{`{"type":"Feature","geometry":{"type":"MultiPolygon","coordinates":[[]]}}`, "empty polygon"},
	} {
		input := `{"type":"FeatureCollection","features":[
			{"type":"Feature","geometry":{"type":"Polygon","coordinates":[[[8,50],[11,50],[11,53],[8,50]]]}},
			` + tc.feature + `]}`
		features, err := ParseGeoJSON(strings.NewReader(input))
		if len(features) != 0 || err == nil || !strings.Contains(err.Error(), "features[1]") || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("parsing %s: got %v, %v, want features[1] and %q", tc.feature, features, err, tc.want)
		}
	}
}
