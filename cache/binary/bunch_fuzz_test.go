package binary

import (
	"encoding/binary"
	"math"
	"slices"
	"testing"

	osm "github.com/omniscale/go-osm/v3"
	"github.com/omniscale/imposm3/element"
)

// Keep short final records mutable too, padding missing bytes with zero.
func fuzzWord(data []byte) uint64 {
	var word [8]byte
	copy(word[:], data)
	return binary.LittleEndian.Uint64(word[:])
}

func fuzzCoord(lon, lat uint32) osm.Coord {
	return osm.Coord{
		X: float64(lon)/math.MaxUint32*360 - 180,
		Y: float64(lat)/math.MaxUint32*180 - 90,
	}
}

func FuzzCoordBunchRoundTrip(f *testing.F) {
	var dense []byte
	for slot := range 12 {
		dense = append(dense, byte(slot))
		dense = binary.LittleEndian.AppendUint32(dense, uint32(slot))
		dense = binary.LittleEndian.AppendUint32(dense, math.MaxUint32-uint32(slot))
	}
	f.Add(int64(0), uint8(0), []byte{})
	f.Add(int64(-64), uint8(32), dense)
	f.Add(int64(32), uint8(32), dense)
	f.Add(int64(math.MaxInt64-63), uint8(64), dense)
	f.Fuzz(func(t *testing.T, firstID int64, size uint8, data []byte) {
		bunch := IDBunch{FirstID: firstID, Size: int64(size)}
		var coords []CoordEntry
		for record := range slices.Chunk(data, 9) {
			xy := fuzzWord(record[1:])
			coords = append(coords, CoordEntry{
				ID:    firstID + int64(int8(record[0])),
				Coord: fuzzCoord(uint32(xy), uint32(xy>>32)),
			})
		}
		got, err := bunch.UnmarshalCoords(bunch.MarshalCoords(coords, nil), nil)
		if err != nil {
			t.Fatal(err)
		}
		compareNodes(t, coords, got)
	})
}

func FuzzIDRefsBunchRoundTrip(f *testing.F) {
	slots := []byte{0, 1, 2, 3, 4, 5, 6, 7, 8, 31}
	// Each edge selects a row and supplies one signed parent ID.
	edges := binary.LittleEndian.AppendUint64([]byte{9}, math.MaxInt64)
	edges = binary.LittleEndian.AppendUint64(append(edges, 0), 1<<63)
	edges = append(edges, 9, 0)
	f.Add(int64(0), uint8(0), []byte{}, []byte{})
	f.Add(int64(-64), uint8(32), []byte{3, 3, 1}, edges)
	f.Add(int64(32), uint8(32), slots, edges)
	f.Add(int64(64), uint8(64), slots, edges)
	f.Fuzz(func(t *testing.T, firstID int64, size uint8, slots, edges []byte) {
		bunch := IDBunch{FirstID: firstID, Size: int64(size)}
		rows := make([]element.IDRefs, len(slots))
		for i, slot := range slots {
			rows[i].ID = firstID + int64(int8(slot))
		}
		if len(rows) > 0 {
			for edge := range slices.Chunk(edges, 9) {
				row := &rows[int(edge[0])%len(rows)]
				row.Refs = append(row.Refs, int64(fuzzWord(edge[1:])))
			}
		}
		got, err := bunch.UnmarshalRefs(bunch.MarshalRefs(rows, nil), nil)
		if err != nil || !equalRefRows(got, rows) {
			t.Fatalf("got %v, want %v, error %v", got, rows, err)
		}
	})
}

func FuzzUnmarshalCoordBunch(f *testing.F) {
	f.Add(uint8(0), []byte{2, 2, 4, 10, 1, 0, 6}) // legacy count and deltas
	f.Add(uint8(32), []byte{0, 0, 0, 0, 0x80, 2, 4})
	f.Add(uint8(64), []byte{0, 1, 0, 0, 0, 0, 0, 0, 0x80, 2, 4, 6, 1})
	f.Fuzz(func(t *testing.T, size uint8, data []byte) {
		bunch := IDBunch{FirstID: 1 << 32, Size: int64(size)}
		coords, err := bunch.UnmarshalCoords(data, nil)
		if err != nil {
			return
		}
		got, err := bunch.UnmarshalCoords(bunch.MarshalCoords(coords, nil), nil)
		if err != nil {
			t.Fatal(err)
		}
		compareNodes(t, coords, got)
	})
}

func FuzzUnmarshalIDRefsBunch(f *testing.F) {
	f.Add(uint8(0), []byte{2, 2, 4, 2, 1, 10, 1, 6})
	f.Add(uint8(32), []byte{0, 0, 0, 0, 0x80, 0})
	f.Add(uint8(64), []byte{0, 1, 0, 0, 0, 0, 0, 0, 0x80, 0, 2, 8, 1})
	f.Fuzz(func(t *testing.T, size uint8, data []byte) {
		bunch := IDBunch{FirstID: 1 << 32, Size: int64(size)}
		rows, err := bunch.UnmarshalRefs(data, nil)
		if err != nil {
			return
		}
		// The separate legacy decoder can read every accepted set of rows
		// after re-encoding with the count-and-delta header.
		got := UnmarshalIDRefsBunch(MarshalIDRefsBunch(rows))
		if !equalRefRows(got, rows) {
			t.Fatalf("got %v, want %v", got, rows)
		}
	})
}
