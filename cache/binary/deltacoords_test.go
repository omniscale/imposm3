package binary

import (
	"math"
	"math/rand"
	"testing"

	osm "github.com/omniscale/go-osm/v3"
)

type fataler interface {
	Fatalf(string, ...any)
}

func compareNodes(t fataler, a []osm.Node, b []osm.Node) {
	if len(a) != len(b) {
		t.Fatalf("length did not match %d != %d", len(a), len(b))
	}

	for i := range a {
		if a[i].ID != b[i].ID {
			t.Fatalf("id did not match %d != %d", a[i].ID, b[i].ID)
		}
		if math.Abs(a[i].X-b[i].X) > 1e-7 {
			t.Fatalf("long did not match %v != %v", a[i].X, b[i].X)
		}
		if math.Abs(a[i].Y-b[i].Y) > 1e-7 {
			t.Fatalf("lat did not match %v != %v", a[i].Y, b[i].Y)
		}
	}
}

var nodes []osm.Node

func init() {
	nodes = make([]osm.Node, 64)
	offset := rand.Int63n(1e10)
	for i := range nodes {
		nodes[i] = osm.Node{Element: osm.Element{ID: offset + rand.Int63n(1000)}, Coord: osm.Coord{X: rand.Float64()*360 - 180, Y: rand.Float64()*180 - 90}}
	}
}

func TestMarshalDeltaCoords(t *testing.T) {
	buf := MarshalDeltaNodes(nodes, nil)
	nodes2, _ := UnmarshalDeltaNodes(buf, nil)

	compareNodes(t, nodes, nodes2)
}

func BenchmarkMarshalDeltaCoords(b *testing.B) {
	b.ReportAllocs()
	var buf []byte

	for n := 0; n < b.N; n++ {
		buf = MarshalDeltaNodes(nodes, buf)
	}
	nodes2, _ := UnmarshalDeltaNodes(buf, nil)

	compareNodes(b, nodes, nodes2)
}

func BenchmarkUnmarshalDeltaCoords(b *testing.B) {
	b.ReportAllocs()
	buf := MarshalDeltaNodes(nodes, nil)

	var nodes2 []osm.Node
	for n := 0; n < b.N; n++ {
		nodes2, _ = UnmarshalDeltaNodes(buf, nodes2)
	}

	compareNodes(b, nodes, nodes2)

}
