package geom

import (
	"fmt"
	"runtime"
	"runtime/metrics"
	"testing"

	osm "github.com/omniscale/go-osm/v3"
	"github.com/omniscale/imposm3/geom/geojson"
	"github.com/omniscale/imposm3/geom/geos"
)

func TestLineString(t *testing.T) {
	coords := make([]osm.Coord, 2)
	coords[0] = osm.Coord{Y: 0, X: 0}
	coords[1] = osm.Coord{Y: 0, X: 10}
	g := geos.NewGeos()
	defer g.Finish()
	geom, err := LineString(g, coords)
	if err != nil {
		t.Fatal(err)
	}

	if geom.Length() != 10.0 {
		t.Fatal(geom.Length())
	}
}

func TestPolygon(t *testing.T) {
	coords := []osm.Coord{
		{Y: 0, X: 0},
		{Y: 0, X: 10},
		{Y: 10, X: 10},
		{Y: 0, X: 0},
	}
	g := geos.NewGeos()
	defer g.Finish()
	geom, err := Polygon(g, coords)
	if err != nil {
		t.Fatal(err)
	}

	if geom.Area() != 50.0 {
		t.Fatal(geom.Area())
	}
}

func TestPolygonNotClosed(t *testing.T) {
	coords := []osm.Coord{
		{Y: 0, X: 0},
		{Y: 0, X: 10},
		{Y: 10, X: 10},
	}
	g := geos.NewGeos()
	defer g.Finish()
	_, err := Polygon(g, coords)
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
	coords := []osm.Coord{
		{Y: 0, X: 0},
		{Y: 0, X: 10},
		{Y: 10, X: 10},
		{Y: 10, X: 0},
		{Y: 0, X: 0},
	}
	g := geos.NewGeos()
	defer g.Finish()
	geom, err := Polygon(g, coords)
	if err != nil {
		t.Fatal(err)
	}

	result := g.Intersection(geom, g.FromWkt("LINESTRING(-10 5, 20 5)"))

	if !g.Equals(result, g.FromWkt("LINESTRING(0 5, 10 5)")) {
		t.Fatal(g.AsWkt(result))
	}
}

// benchmarkGC samples process-wide collection pauses and GC CPU excluding idle marking.
func benchmarkGC() (pauseNS uint64, cpuSeconds float64) {
	var mem runtime.MemStats
	runtime.ReadMemStats(&mem)
	samples := []metrics.Sample{
		{Name: "/cpu/classes/gc/total:cpu-seconds"},
		{Name: "/cpu/classes/gc/mark/idle:cpu-seconds"},
	}
	metrics.Read(samples)
	return mem.PauseTotalNs, samples[0].Value.Float64() - samples[1].Value.Float64()
}

func BenchmarkLineString(b *testing.B) {
	benchmarkLineStrings(b, func(b *testing.B, coords []osm.Coord) {
		g := geos.NewGeos()
		defer g.Finish()
		for b.Loop() {
			line, err := LineString(g, coords)
			if err != nil {
				b.Fatal(err)
			}
			g.Destroy(line)
		}
	})
}

func BenchmarkLineStringParallel(b *testing.B) {
	benchmarkLineStrings(b, func(b *testing.B, coords []osm.Coord) {
		b.RunParallel(func(pb *testing.PB) {
			g := geos.NewGeos()
			defer g.Finish()
			for pb.Next() {
				line, err := LineString(g, coords)
				if err != nil {
					b.Error(err)
					return
				}
				g.Destroy(line)
			}
		})
	})
}

func benchmarkLineStrings(b *testing.B, run func(*testing.B, []osm.Coord)) {
	for _, n := range []int{2, 4, 8, 16, 64, 256, 1024, 2000} {
		b.Run(fmt.Sprintf("nodes=%d", n), func(b *testing.B) {
			coords := make([]osm.Coord, n)
			for i := range coords {
				coords[i] = osm.Coord{X: float64(i), Y: float64(i % 2)}
			}
			b.ReportAllocs()
			pauseBefore, cpuBefore := benchmarkGC()
			b.ResetTimer()
			run(b, coords)
			b.StopTimer()
			pauseAfter, cpuAfter := benchmarkGC()
			b.ReportMetric(float64(pauseAfter-pauseBefore)/float64(b.N), "gc-pause-ns/op")
			b.ReportMetric(100*float64(pauseAfter-pauseBefore)/float64(b.Elapsed()), "gc-pause-wall-%")
			b.ReportMetric((cpuAfter-cpuBefore)*1e9/float64(b.N), "gc-cpu-ns/op")
		})
	}
}

func BenchmarkLineStringEWKB(b *testing.B) {
	size := 16
	coords := make([]osm.Coord, size)
	for i := range size {
		coords[i] = osm.Coord{Y: 0, X: float64(i)}
	}
	g := geos.NewGeos()
	g.SetHandleSrid(4326)
	defer g.Finish()

	b.ReportAllocs()
	for b.Loop() {
		geom, err := LineString(g, coords)
		if err != nil {
			b.Fatal(err)
		}
		g.AsEWKB(geom)
		g.Destroy(geom)
	}
}

func BenchmarkLineStringNoGeos(b *testing.B) {
	size := 16
	coords := make([]osm.Coord, size)
	for i := range size {
		coords[i] = osm.Coord{Y: 0, X: float64(i)}
	}

	for i := 0; i < b.N; i++ {
		CoordsAsEWKBLineString(coords, 4326)
	}
}

func BenchmarkPolygon(b *testing.B) {
	size := 16
	coords := make([]osm.Coord, size)
	for i := 1; i < size; i++ {
		coords[i] = osm.Coord{Y: 1, X: float64(i)}
	}
	coords[0] = osm.Coord{Y: 0, X: 0}
	coords[len(coords)-1] = osm.Coord{Y: 0, X: 0}
	g := geos.NewGeos()
	g.SetHandleSrid(4326)
	defer g.Finish()

	for i := 0; i < b.N; i++ {
		geom, err := Polygon(g, coords)
		if err != nil {
			b.Fatal(err)
		}
		g.AsEWKB(geom)
	}
}

func BenchmarkPolygonNoGeos(b *testing.B) {
	size := 16
	coords := make([]osm.Coord, size)
	for i := 1; i < size; i++ {
		coords[i] = osm.Coord{Y: 1, X: float64(i)}
	}
	coords[0] = osm.Coord{Y: 0, X: 0}
	coords[len(coords)-1] = osm.Coord{Y: 0, X: 0}

	for i := 0; i < b.N; i++ {
		CoordsAsEWKBPolygon(coords, 4326)
	}
}

func TestUnduplicateCoords(t *testing.T) {
	var coords []osm.Coord

	coords = []osm.Coord{
		{Y: 0, X: 0},
	}
	if res := unduplicateCoords(coords); len(res) != 1 {
		t.Fatal(res)
	}
	coords = []osm.Coord{
		{Y: 47.0, X: 80.0},
		{Y: 47.0, X: 80.0},
	}
	if res := unduplicateCoords(coords); len(res) != 1 {
		t.Fatal(res)
	}

	coords = []osm.Coord{
		{Y: 0, X: -10},
		{Y: 0, X: -10},
		{Y: 0, X: -10},
		{Y: 10, X: 10},
		{Y: 10, X: 10},
		{Y: 10, X: 10},
	}
	if res := unduplicateCoords(coords); len(res) != 2 {
		t.Fatal(res)
	}

	coords = []osm.Coord{
		{Y: 10, X: 10},
		{Y: 0, X: 10},
		{Y: 10, X: 10},
		{Y: 10, X: 10},
		{Y: 0, X: 10},
		{Y: 0, X: 10},
	}
	if res := unduplicateCoords(coords); len(res) != 4 {
		t.Fatal(res)
	}

	coords = []osm.Coord{
		{Y: 0, X: 0},
		{Y: 0, X: -10},
		{Y: 10, X: -10},
		{Y: 10, X: 0},
		{Y: 0, X: 0},
	}
	if res := unduplicateCoords(coords); len(res) != 5 {
		t.Fatal(res)
	}

}
