package geom

import (
	"testing"

	osm "github.com/omniscale/go-osm/v2"
	"github.com/omniscale/imposm3/geom/geojson"
	"github.com/omniscale/imposm3/geom/geos"
)

func TestLineString(t *testing.T) {
	nodes := make([]osm.Node, 2)
	nodes[0] = osm.Node{Lat: 0, Long: 0}
	nodes[1] = osm.Node{Lat: 0, Long: 10}
	g := geos.NewGeos()
	defer g.Finish()
	geom, err := LineString(g, nodes)
	if err != nil {
		t.Fatal(err)
	}

	if geom.Length() != 10.0 {
		t.Fatal(geom.Length())
	}
}

func TestPolygon(t *testing.T) {
	nodes := []osm.Node{
		{Lat: 0, Long: 0},
		{Lat: 0, Long: 10},
		{Lat: 10, Long: 10},
		{Lat: 0, Long: 0},
	}
	g := geos.NewGeos()
	defer g.Finish()
	geom, err := Polygon(g, nodes)
	if err != nil {
		t.Fatal(err)
	}

	if geom.Area() != 50.0 {
		t.Fatal(geom.Area())
	}
}

func TestPolygonNotClosed(t *testing.T) {
	nodes := []osm.Node{
		{Lat: 0, Long: 0},
		{Lat: 0, Long: 10},
		{Lat: 10, Long: 10},
	}
	g := geos.NewGeos()
	defer g.Finish()
	_, err := Polygon(g, nodes)
	if err == nil {
		t.Fatal("no error")
	}
}

func TestPolygonFromGeoJSON(t *testing.T) {
	g := geos.NewGeos()
	defer g.Finish()
	for _, tc := range []struct {
		name  string
		rings geojson.Polygon
		want  string
	}{
		{"empty shell", geojson.Polygon{nil}, "POLYGON EMPTY"},
		{"shell and hole", geojson.Polygon{
			{{Long: 1, Lat: 2}, {Long: 9, Lat: 2}, {Long: 9, Lat: 8}, {Long: 1, Lat: 2}},
			{{Long: 6, Lat: 3}, {Long: 8, Lat: 3}, {Long: 8, Lat: 4}, {Long: 6, Lat: 3}},
		}, "POLYGON((1 2,9 2,9 8,1 2),(6 3,8 3,8 4,6 3))"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := PolygonFromGeoJSON(g, tc.rings)
			if err != nil {
				t.Fatal(err)
			}
			defer g.Destroy(got)
			want := g.FromWkt(tc.want)
			defer g.Destroy(want)
			if !g.Equals(got, want) {
				t.Errorf("got %s, want %s", g.AsWkt(got), tc.want)
			}
		})
	}
}

func TestPolygonIntersection(t *testing.T) {
	nodes := []osm.Node{
		{Lat: 0, Long: 0},
		{Lat: 0, Long: 10},
		{Lat: 10, Long: 10},
		{Lat: 10, Long: 0},
		{Lat: 0, Long: 0},
	}
	g := geos.NewGeos()
	defer g.Finish()
	geom, err := Polygon(g, nodes)
	if err != nil {
		t.Fatal(err)
	}

	result := g.Intersection(geom, g.FromWkt("LINESTRING(-10 5, 20 5)"))

	if !g.Equals(result, g.FromWkt("LINESTRING(0 5, 10 5)")) {
		t.Fatal(g.AsWkt(result))
	}
}

func BenchmarkLineString(b *testing.B) {
	size := 16
	nodes := make([]osm.Node, size)
	for i := range size {
		nodes[i] = osm.Node{Lat: 0, Long: float64(i)}
	}
	g := geos.NewGeos()
	g.SetHandleSrid(4326)
	defer g.Finish()

	for i := 0; i < b.N; i++ {
		geom, err := LineString(g, nodes)
		if err != nil {
			b.Fatal(err)
		}
		g.AsEWKB(geom)
	}
}

func BenchmarkLineStringNoGeos(b *testing.B) {
	size := 16
	nodes := make([]osm.Node, size)
	for i := range size {
		nodes[i] = osm.Node{Lat: 0, Long: float64(i)}
	}

	for i := 0; i < b.N; i++ {
		NodesAsEWKBLineString(nodes, 4326)
	}
}

func BenchmarkPolygon(b *testing.B) {
	size := 16
	nodes := make([]osm.Node, size)
	for i := 1; i < size; i++ {
		nodes[i] = osm.Node{Lat: 1, Long: float64(i)}
	}
	nodes[0] = osm.Node{Lat: 0, Long: 0}
	nodes[len(nodes)-1] = osm.Node{Lat: 0, Long: 0}
	g := geos.NewGeos()
	g.SetHandleSrid(4326)
	defer g.Finish()

	for i := 0; i < b.N; i++ {
		geom, err := Polygon(g, nodes)
		if err != nil {
			b.Fatal(err)
		}
		g.AsEWKB(geom)
	}
}

func BenchmarkPolygonNoGeos(b *testing.B) {
	size := 16
	nodes := make([]osm.Node, size)
	for i := 1; i < size; i++ {
		nodes[i] = osm.Node{Lat: 1, Long: float64(i)}
	}
	nodes[0] = osm.Node{Lat: 0, Long: 0}
	nodes[len(nodes)-1] = osm.Node{Lat: 0, Long: 0}

	for i := 0; i < b.N; i++ {
		NodesAsEWKBPolygon(nodes, 4326)
	}
}

func TestUnduplicateNodes(t *testing.T) {
	var nodes []osm.Node

	nodes = []osm.Node{
		{Lat: 0, Long: 0},
	}
	if res := unduplicateNodes(nodes); len(res) != 1 {
		t.Fatal(res)
	}
	nodes = []osm.Node{
		{Lat: 47.0, Long: 80.0},
		{Lat: 47.0, Long: 80.0},
	}
	if res := unduplicateNodes(nodes); len(res) != 1 {
		t.Fatal(res)
	}

	nodes = []osm.Node{
		{Lat: 0, Long: -10},
		{Lat: 0, Long: -10},
		{Lat: 0, Long: -10},
		{Lat: 10, Long: 10},
		{Lat: 10, Long: 10},
		{Lat: 10, Long: 10},
	}
	if res := unduplicateNodes(nodes); len(res) != 2 {
		t.Fatal(res)
	}

	nodes = []osm.Node{
		{Lat: 10, Long: 10},
		{Lat: 0, Long: 10},
		{Lat: 10, Long: 10},
		{Lat: 10, Long: 10},
		{Lat: 0, Long: 10},
		{Lat: 0, Long: 10},
	}
	if res := unduplicateNodes(nodes); len(res) != 4 {
		t.Fatal(res)
	}

	nodes = []osm.Node{
		{Lat: 0, Long: 0},
		{Lat: 0, Long: -10},
		{Lat: 10, Long: -10},
		{Lat: 10, Long: 0},
		{Lat: 0, Long: 0},
	}
	if res := unduplicateNodes(nodes); len(res) != 5 {
		t.Fatal(res)
	}

}
