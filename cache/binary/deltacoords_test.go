package binary

import (
	"encoding/hex"
	"math"
	"math/rand"
	"slices"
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

func TestOSMCoordinatePrecision(t *testing.T) {
	coords := []CoordEntry{
		{ID: 1, Coord: osm.Coord{X: 16.9740102, Y: 50.4177556}},
		{ID: 2, Coord: osm.Coord{X: 16.9660466, Y: 50.4243161}},
		{ID: 3, Coord: osm.Coord{X: -0.1782663, Y: 51.4182745}},
		{ID: 4, Coord: osm.Coord{X: -0.0000001, Y: 0.0000001}},
		{ID: 5, Coord: osm.Coord{X: -180, Y: 90}},
		{ID: 6, Coord: osm.Coord{X: 0, Y: -90}},
		{ID: 7, Coord: osm.Coord{X: 180, Y: 0}},
	}
	for _, entry := range coords {
		data, err := MarshalNode(&osm.Node{Coord: entry.Coord})
		if err != nil {
			t.Fatal(err)
		}
		node, err := UnmarshalNode(data)
		if err != nil {
			t.Fatal(err)
		}
		if node.Coord != entry.Coord {
			t.Errorf("node got %v, want %v", node.Coord, entry.Coord)
		}
	}
	bunch := IDBunch{Size: 32}
	got, err := bunch.UnmarshalCoords(bunch.MarshalCoords(coords, nil), nil)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(got, coords) {
		t.Errorf("way coordinates got %v, want %v", got, coords)
	}
}

func TestDeltaCoordsCacheFormat(t *testing.T) {
	coords := []CoordEntry{
		{ID: 17, Coord: osm.Coord{X: 12, Y: -45}},
		{ID: 26, Coord: osm.Coord{X: 11, Y: -43}},
	}
	// coordinates-v1 stores 1920000000, -10000000 and 1350000000, 20000000.
	const packed = "022212808087a70effd9c40980f6ba870a80b48913"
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
