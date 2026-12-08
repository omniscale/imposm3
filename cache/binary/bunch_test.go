package binary

import (
	"bytes"
	"encoding/hex"
	"math"
	"slices"
	"testing"

	osm "github.com/omniscale/go-osm/v3"
	"github.com/omniscale/imposm3/element"
)

func TestCoordinateBitmap(t *testing.T) {
	bunch := IDBunch{FirstID: 32, Size: 32}
	var coords []CoordEntry
	for _, id := range []int64{32, 33, 34, 35, 36, 37, 38, 39, 62, 63} {
		coords = append(coords, CoordEntry{ID: id, Coord: osm.Coord{X: -180, Y: -180}})
	}
	// Zero marker, little-endian presence bits, then ten X and ten Y deltas.
	want := append([]byte{0, 0xff, 0, 0, 0xc0}, make([]byte, 20)...)
	packed := bunch.MarshalCoords(coords, nil)
	if !bytes.Equal(packed, want) {
		t.Fatalf("bitmap = %x, want %x", packed, want)
	}
	legacy := MarshalDeltaNodes(coords, nil)
	for _, data := range [][]byte{legacy, packed} {
		decoded, err := bunch.UnmarshalCoords(data, nil)
		if err != nil {
			t.Fatal(err)
		}
		compareNodes(t, coords, decoded)
	}
	for i := range packed {
		got, err := bunch.UnmarshalCoords(packed[:i], coords[:0])
		if i == 1 {
			if err != nil || len(got) != 0 {
				t.Fatalf("empty legacy coordinate bunch: got %v, error %v", got, err)
			}
		} else if err == nil {
			t.Fatalf("accepted truncation at byte %d", i)
		}
	}
	// Sparse and unrepresentable IDs must preserve their values and order.
	for _, ids := range [][]int64{{63}, {32, 33, 34, 35, 36, 37, 38, 38}, {32, 33, 34, 35, 36, 40, 39}, {31, 32, 33, 34, 35, 36, 37}} {
		var entries []CoordEntry
		for _, id := range ids {
			entries = append(entries, CoordEntry{ID: id})
		}
		if got := bunch.MarshalCoords(entries, nil); !bytes.Equal(got, MarshalDeltaNodes(entries, nil)) {
			t.Fatalf("unexpected bitmap for %v", ids)
		}
	}
}

func TestCoordinateHeaderChoice(t *testing.T) {
	for _, tc := range []struct {
		name   string
		bunch  IDBunch
		ids    []int64
		header string
	}{
		{"empty", IDBunch{0, 32}, nil, "00"},
		{"32-slot tie", IDBunch{32, 32}, []int64{32, 33, 34, 35}, "0440020202"},
		{"singleton tie", IDBunch{1<<27 - 32, 32}, []int64{1<<27 - 1}, "01feffff7f"},
		{"singleton bitmap", IDBunch{1 << 27, 32}, []int64{1 << 27}, "0001000000"},
		{"64-slot tie", IDBunch{0, 64}, []int64{0, 1, 2, 3, 4, 5, 6, 63}, "080002020202020272"},
		{"64-slot bitmap", IDBunch{0, 64}, []int64{0, 1, 2, 3, 4, 5, 6, 7, 63}, "00ff00000000000080"},
		{"maximum ID", IDBunch{math.MaxInt64 - 63, 64}, []int64{math.MaxInt64}, "000000000000000080"},
		{"custom bunch size", IDBunch{1 << 27, 16}, []int64{1 << 27}, "018080808001"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			header, err := hex.DecodeString(tc.header)
			if err != nil {
				t.Fatal(err)
			}
			coords := make([]CoordEntry, len(tc.ids))
			for i, id := range tc.ids {
				coords[i] = CoordEntry{ID: id, Coord: osm.Coord{X: -180, Y: -180}}
			}
			want := append(header, make([]byte, 2*len(coords))...)
			if got := tc.bunch.MarshalCoords(coords, nil); !bytes.Equal(got, want) {
				t.Fatalf("encoded coordinates = %x, want %x", got, want)
			}
		})
	}
}

func TestReverseIndexBitmap(t *testing.T) {
	bunch := IDBunch{FirstID: 64, Size: 64}
	var entries []element.IDRefs
	for _, id := range []int64{64, 65, 66, 67, 68, 69, 70, 71, 72, 127} {
		entries = append(entries, element.IDRefs{ID: id})
	}
	entries[0].Refs = []int64{100, 105}
	entries[9].Refs = []int64{42}
	// The reference deltas continue across entries, including the negative final delta.
	want, _ := hex.DecodeString("00ff0100000000008002000000000000000001c8010a7d")
	packed := bunch.MarshalRefs(entries, nil)
	if !bytes.Equal(packed, want) {
		t.Fatalf("bitmap = %x, want %x", packed, want)
	}
	var reused []element.IDRefs
	for _, data := range [][]byte{MarshalIDRefsBunch2(entries, nil), packed} {
		var err error
		reused, err = bunch.UnmarshalRefs(data, reused)
		if err != nil {
			t.Fatal(err)
		}
		if !slices.EqualFunc(reused, entries, func(a, b element.IDRefs) bool { return a.ID == b.ID && slices.Equal(a.Refs, b.Refs) }) {
			t.Fatalf("decoded %v, want %v", reused, entries)
		}
	}
	for i := range packed {
		got, err := bunch.UnmarshalRefs(packed[:i], reused)
		if i == 1 {
			if err != nil || len(got) != 0 {
				t.Fatalf("empty legacy reverse-index bunch: got %v, error %v", got, err)
			}
		} else if err == nil {
			t.Fatalf("accepted truncation at byte %d", i)
		}
	}
	// A valid bitmap frame must contain exactly the promised refs.
	bad := slices.Clone(packed)
	bad[9] = 1
	if _, err := bunch.UnmarshalRefs(bad, nil); err == nil {
		t.Fatal("accepted trailing reference")
	}
}
