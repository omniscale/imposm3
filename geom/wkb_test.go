package geom

import (
	"bytes"
	"fmt"
	"testing"

	osm "github.com/omniscale/go-osm/v2"
	"github.com/omniscale/imposm3/geom/geos"
)

func TestWkbLineString(t *testing.T) {
	nodes := make([]osm.Node, 5)
	nodes[0] = osm.Node{Lat: 0, Long: 0}
	nodes[1] = osm.Node{Lat: 1.123, Long: -0.2}
	nodes[2] = osm.Node{Lat: 1.99, Long: 1}
	nodes[3] = osm.Node{Lat: 0, Long: 1.1}
	nodes[4] = osm.Node{Lat: 0, Long: 0}
	for _, srid := range []int{0, 4326, 3857} {
		t.Run(fmt.Sprint(srid), func(t *testing.T) {
			g := geos.NewGeos()
			g.SetHandleSrid(srid)
			defer g.Finish()
			line, err := LineString(g, nodes)
			if err != nil {
				t.Fatal(err)
			}
			defer g.Destroy(line)
			want, err := NodesAsEWKBLineString(nodes, srid)
			if err != nil {
				t.Fatal(err)
			}
			if got := g.AsEWKB(line); !bytes.Equal(got, want) {
				t.Errorf("linestring EWKB: got %x, want %x", got, want)
			}
		})
	}
}

func TestWkbPolygon(t *testing.T) {
	nodes := make([]osm.Node, 5)
	nodes[0] = osm.Node{Lat: 1.123, Long: -0.2}
	nodes[1] = osm.Node{Lat: 1.99, Long: 1}
	nodes[2] = osm.Node{Lat: 0, Long: 1.1}
	nodes[3] = osm.Node{Lat: 0, Long: 0}
	nodes[4] = osm.Node{Lat: 1.123, Long: -0.2}
	g := geos.NewGeos()
	defer g.Finish()

	geom, err := Polygon(g, nodes)
	if err != nil {
		t.Fatal(err)
	}
	want := g.AsEWKB(geom)
	got, err := NodesAsEWKBPolygon(nodes, 0)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Errorf("polygon EWKB: got %x, want %x", got, want)
	}
}

func BenchmarkAsWkb(b *testing.B) {
	g := geos.NewGeos()
	defer g.Finish()

	p := g.FromWkt("LINESTRING(0 0, 5 0, 10 0, 10 5, 10 10, 0 10, 0 0)")

	for i := 0; i < b.N; i++ {
		g.AsEWKB(p)
	}
}

func BenchmarkAsWkbSrid(b *testing.B) {
	g := geos.NewGeos()
	g.SetHandleSrid(4326)
	defer g.Finish()

	p := g.FromWkt("LINESTRING(0 0, 5 0, 10 0, 10 5, 10 10, 0 10, 0 0)")

	for i := 0; i < b.N; i++ {
		g.AsEWKB(p)
	}
}
