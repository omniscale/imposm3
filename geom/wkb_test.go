package geom

import (
	"bytes"
	"fmt"
	"testing"

	osm "github.com/omniscale/go-osm/v3"
	"github.com/omniscale/imposm3/geom/geos"
)

func TestWkbLineString(t *testing.T) {
	coords := make([]osm.Coord, 5)
	coords[0] = osm.Coord{Y: 0, X: 0}
	coords[1] = osm.Coord{Y: 1.123, X: -0.2}
	coords[2] = osm.Coord{Y: 1.99, X: 1}
	coords[3] = osm.Coord{Y: 0, X: 1.1}
	coords[4] = osm.Coord{Y: 0, X: 0}
	for _, srid := range []int{0, 4326, 3857} {
		t.Run(fmt.Sprint(srid), func(t *testing.T) {
			g := geos.NewGeos()
			g.SetHandleSrid(srid)
			defer g.Finish()
			line, err := LineString(g, coords)
			if err != nil {
				t.Fatal(err)
			}
			defer g.Destroy(line)
			want, err := CoordsAsEWKBLineString(coords, srid)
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
	coords := make([]osm.Coord, 5)
	coords[0] = osm.Coord{Y: 1.123, X: -0.2}
	coords[1] = osm.Coord{Y: 1.99, X: 1}
	coords[2] = osm.Coord{Y: 0, X: 1.1}
	coords[3] = osm.Coord{Y: 0, X: 0}
	coords[4] = osm.Coord{Y: 1.123, X: -0.2}
	g := geos.NewGeos()
	defer g.Finish()

	geom, err := Polygon(g, coords)
	if err != nil {
		t.Fatal(err)
	}
	want := g.AsEWKB(geom)
	got, err := CoordsAsEWKBPolygon(coords, 0)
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
