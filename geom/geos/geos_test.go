package geos

import (
	"fmt"
	"testing"

	osm "github.com/omniscale/go-osm/v3"
)

func TestFinishReleasesWriter(t *testing.T) {
	g := NewGeos()
	point := g.Point(1, 2)
	if len(g.AsEWKB(point)) == 0 {
		t.Fatal("unable to serialize point")
	}
	g.Destroy(point)
	g.Finish()
	if g.wkbwriter != nil || g.v != nil {
		t.Fatal("finished context retains its WKB writer or handle")
	}
	g.Finish()
}

func TestBounds(t *testing.T) {
	g := NewGeos()
	defer g.Finish()
	for _, tc := range []struct {
		wkt  string
		want Bounds
	}{
		{"POLYGON EMPTY", NilBounds},
		{"POINT(1 2)", NilBounds},
		{"LINESTRING(1 2, 1 2)", NilBounds},
		{"LINESTRING(4 2, 1 2)", MakeBounds(1, 2, 4, 2)},
		{"LINESTRING(4 2, 4 -1)", MakeBounds(4, -1, 4, 2)},
		{"POLYGON((1 -2, 4 2, -3 5, 1 -2))", MakeBounds(-3, -2, 4, 5)},
	} {
		geom := g.FromWkt(tc.wkt)
		if got := geom.Bounds(); got != tc.want {
			t.Errorf("%s: got %v, want %v", tc.wkt, got, tc.want)
		}
		g.Destroy(geom)
	}
}

func BenchmarkWKB(b *testing.B) {
	g := NewGeos()
	defer g.Finish()

	xy := make([]osm.Coord, 10)
	for i := range xy {
		xy[i].X = float64(i * 10)
	}
	for b.Loop() {
		cs, err := g.CoordSeqFromXY(xy)
		if err != nil {
			b.Fatal(err)
		}
		geom, err := cs.AsLineString(g)
		if err != nil {
			b.Fatal(err)
		}
		if g.IsValid(geom) == false {
			b.Fail()
		}
		g.AsWkb(geom)
		g.Destroy(geom)
	}
}

func TestIndexQuery(t *testing.T) {
	g := NewGeos()
	defer g.Finish()

	idx := g.CreateIndex()

	for i := range 10 {
		p := g.FromWkt(fmt.Sprintf("POLYGON((%d 0, 10 0, 10 10, %d 10, %d 0))", i, i, i))
		if p == nil {
			t.Fatal()
		}
		g.IndexAdd(idx, p)
	}

	if geoms := g.IndexQuery(idx, g.Point(0, 10.000001)); len(geoms) != 0 {
		t.Fatal(geoms)
	}

	if geoms := g.IndexQuery(idx, g.Point(9.5, 5)); len(geoms) != 10 {
		t.Fatal(geoms)
	}

	if geoms := g.IndexQuery(idx, g.Point(0.5, 5)); len(geoms) != 1 {
		t.Fatal(geoms)
	}
	if geoms := g.IndexQuery(idx, g.Point(4.5, 5)); len(geoms) != 5 {
		t.Fatal(geoms)
	}

}

func BenchmarkIndexQuery(b *testing.B) {
	g := NewGeos()
	defer g.Finish()

	idx := g.CreateIndex()
	for i := range 10 {
		p := g.FromWkt(fmt.Sprintf("POLYGON((%d 0, 10 0, 10 10, %d 10, %d 0))", i, i, i))
		if p == nil {
			b.Fatal()
		}
		g.IndexAdd(idx, p)
	}

	for i := 0; i < b.N; i++ {
		if geoms := g.IndexQuery(idx, g.Point(8.5, 5)); len(geoms) != 9 {
			b.Fatal(geoms)
		}
	}

	// if geoms := g.IndexQuery(idx, g.Point(0, 0)); len(geoms) != 10 {
	// 	b.Fatal(geoms)
	// }

	// if geoms := g.IndexQuery(idx, g.Point(5, 5)); len(geoms) != 10 {
	// 	b.Fatal(geoms)
	// }

}

func TestGeometryAfterCreatorFinishes(t *testing.T) {
	creator := NewGeos()
	polygon := creator.FromWkt("POLYGON((0 0, 2 0, 2 2, 0 0))")
	creator.Finish()

	worker := NewGeos()
	defer worker.Finish()
	defer worker.Destroy(polygon)
	if polygon == nil {
		t.Fatal("unable to create polygon")
	}
	prepared := worker.Prepare(polygon)
	if prepared == nil {
		t.Fatal("unable to prepare polygon")
	}
	defer worker.PreparedDestroy(prepared)
	point := worker.Point(1, 0.5)
	defer worker.Destroy(point)
	if !worker.PreparedContains(prepared, point) {
		t.Fatal("prepared polygon did not contain the point")
	}
}

func BenchmarkContextLifetime(b *testing.B) {
	b.Run("NewFinish", func(b *testing.B) {
		for b.Loop() {
			NewGeos().Finish()
		}
	})
	for _, fresh := range []bool{false, true} {
		for _, serialize := range []bool{false, true} {
			name := "Reuse"
			if fresh {
				name = "Fresh"
			}
			name += "/Point"
			if serialize {
				name += "EWKB"
			}
			b.Run(name, func(b *testing.B) {
				g := NewGeos()
				defer g.Finish()
				g.SetHandleSrid(3857)
				for b.Loop() {
					handle := g
					if fresh {
						handle = NewGeos()
						handle.SetHandleSrid(3857)
					}
					p := handle.Point(1, 2)
					if serialize && len(handle.AsEWKB(p)) == 0 {
						b.Fatal("missing EWKB")
					}
					handle.Destroy(p)
					if fresh {
						handle.Finish()
					}
				}
			})
		}
	}
}
