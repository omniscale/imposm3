package binary

import (
	"encoding/binary"
	"errors"
	"slices"

	osm "github.com/omniscale/go-osm/v3"
)

// CoordEntry is a node ID and its coordinate in a decoded cache bunch.
type CoordEntry struct {
	ID int64
	osm.Coord
}

func MarshalDeltaNodes(nodes []CoordEntry, buf []byte) []byte {
	return (IDBunch{}).MarshalCoords(nodes, buf)
}

func (b IDBunch) MarshalCoords(nodes []CoordEntry, buf []byte) []byte {
	buf = slices.Grow(buf[:0], len(nodes)*12+binary.MaxVarintLen64)
	buf, mask := b.appendIDs(buf, len(nodes), func(i int) int64 { return nodes[i].ID })
	idsEnd := len(buf)
	var lastLong, lastLat int64
	for _, node := range nodes {
		long := int64(CoordToInt(node.X))
		buf = binary.AppendVarint(buf, long-lastLong)
		lastLong = long
	}
	for _, node := range nodes {
		lat := int64(CoordToInt(node.Y))
		buf = binary.AppendVarint(buf, lat-lastLat)
		lastLat = lat
	}
	return b.packBitmap(buf, idsEnd, mask)
}

var errVarInt = errors.New("invalid or truncated varint data")

func UnmarshalDeltaNodes(buf []byte, nodes []CoordEntry) ([]CoordEntry, error) {
	return (IDBunch{}).UnmarshalCoords(buf, nodes)
}

func (b IDBunch) UnmarshalCoords(buf []byte, nodes []CoordEntry) ([]CoordEntry, error) {
	count, mask, body, err := b.readHeader(buf, 3)
	if err != nil {
		return nil, err
	}
	if cap(nodes) < count {
		nodes = make([]CoordEntry, count)
	} else {
		nodes = nodes[:count]
	}
	body, err = b.readIDs(body, count, mask, func(i int, id int64) { nodes[i].ID = id })
	if err != nil {
		return nil, err
	}
	var offset int
	lastLong := int64(0)
	for i := range nodes {
		long, n := binary.Varint(body[offset:])
		if n <= 0 {
			return nil, errVarInt
		}
		offset += n
		long = lastLong + long
		nodes[i].X = IntToCoord(uint32(long))
		lastLong = long
	}

	lastLat := int64(0)
	for i := range nodes {
		lat, n := binary.Varint(body[offset:])
		if n <= 0 {
			return nil, errVarInt
		}
		offset += n
		lat = lastLat + lat
		nodes[i].Y = IntToCoord(uint32(lat))
		lastLat = lat
	}

	if mask != 0 && offset != len(body) {
		return nil, errVarInt
	}
	return nodes, nil
}
