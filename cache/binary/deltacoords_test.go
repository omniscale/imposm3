package binary

import (
	"encoding/hex"
	"math"
	"math/rand"
	"testing"

	osm "github.com/omniscale/go-osm/v3"
)

type fataler interface {
	Fatalf(string, ...any)
}

func compareNodes(t fataler, a []CoordEntry, b []CoordEntry) {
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

var nodes []CoordEntry

func init() {
	nodes = make([]CoordEntry, 64)
	offset := rand.Int63n(1e10)
	for i := range nodes {
		nodes[i] = CoordEntry{ID: offset + rand.Int63n(1000), Coord: osm.Coord{X: rand.Float64()*360 - 180, Y: rand.Float64()*180 - 90}}
	}
}

func TestMarshalDeltaCoords(t *testing.T) {
	buf := MarshalDeltaNodes(nodes, nil)
	nodes2, _ := UnmarshalDeltaNodes(buf, nil)

	compareNodes(t, nodes, nodes2)
}

func TestDeltaCoordsCacheFormat(t *testing.T) {
	coords := []CoordEntry{
		{ID: 17, Coord: osm.Coord{X: 12, Y: -45}},
		{ID: 26, Coord: osm.Coord{X: 11, Y: -43}},
	}
	// Written by Imposm 835710d with the same two nodes.
	const packed = "0222128ea2c48811bfadb00bfeffffff0b84dbe016"
	buf := MarshalDeltaNodes(coords, nil)
	if got := hex.EncodeToString(buf); got != packed {
		t.Fatalf("encoded coordinates = %s, want %s", got, packed)
	}
	decoded, err := UnmarshalDeltaNodes(buf, nil)
	if err != nil {
		t.Fatal(err)
	}
	compareNodes(t, coords, decoded)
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

	var nodes2 []CoordEntry
	for n := 0; n < b.N; n++ {
		nodes2, _ = UnmarshalDeltaNodes(buf, nodes2)
	}

	compareNodes(b, nodes, nodes2)

}
