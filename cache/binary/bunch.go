package binary

import (
	"encoding/binary"
	"math/bits"
)

// IDBunch describes the IDs covered by a LevelDB key. Its zero value uses
// the original count and delta-coded IDs. A 32- or 64-ID bunch can also use
// a little-endian presence bitmap, with bit zero representing FirstID.
type IDBunch struct {
	FirstID int64
	Size    int64
}

func (b IDBunch) supportsBitmap() bool {
	return b.FirstID >= 0 && (b.Size == 32 || b.Size == 64)
}

func (b IDBunch) appendIDs(buf []byte, count int, idAt func(int) int64) []byte {
	if mask := b.idBitmap(count, idAt); mask != 0 {
		buf = append(buf, 0)
		if b.Size == 32 {
			return binary.LittleEndian.AppendUint32(buf, uint32(mask))
		}
		return binary.LittleEndian.AppendUint64(buf, mask)
	}

	buf = binary.AppendUvarint(buf, uint64(count))
	var last int64
	for i := range count {
		id := idAt(i)
		buf = binary.AppendVarint(buf, id-last)
		last = id
	}
	return buf
}

// idBitmap returns a mask only when it preserves the ID order and gives a
// strictly shorter header. Decide before writing the coordinate or ref payload.
func (b IDBunch) idBitmap(count int, idAt func(int) int64) uint64 {
	if !b.supportsBitmap() || count == 0 || int64(count) > b.Size {
		return 0
	}
	maskBytes := int(b.Size / 8)
	if count <= maskBytes {
		// In a sorted 32- or 64-ID bunch the count and every gap after the
		// first ID take one byte. Only the first ID's varint length varies.
		var first [binary.MaxVarintLen64]byte
		if count+binary.PutVarint(first[:], idAt(0)) <= 1+maskBytes {
			return 0
		}
	}
	last := int64(-1)
	var mask uint64
	for i := range count {
		id := idAt(i)
		if id <= last || id < b.FirstID || id-b.FirstID >= b.Size {
			return 0
		}
		mask |= uint64(1) << uint(id-b.FirstID)
		last = id
	}
	return mask
}

func (b IDBunch) readHeader(buf []byte, minBytesPerEntry int) (count int, mask uint64, body []byte, err error) {
	// A lone 00 is an empty legacy bunch. A leading 00 followed by data
	// introduces a bitmap. Every nonempty legacy bunch starts with its count.
	if len(buf) <= 1 || buf[0] != 0 {
		header, n := binary.Uvarint(buf)
		if n <= 0 || header > uint64((len(buf)-n)/minBytesPerEntry) {
			return 0, 0, nil, errVarInt
		}
		return int(header), 0, buf[n:], nil
	}

	body = buf[1:]
	if !b.supportsBitmap() || len(body) < int(b.Size/8) {
		return 0, 0, nil, errVarInt
	}
	if b.Size == 32 {
		mask = uint64(binary.LittleEndian.Uint32(body))
	} else {
		mask = binary.LittleEndian.Uint64(body)
	}
	body = body[b.Size/8:]
	count = bits.OnesCount64(mask)
	if count == 0 || count*(minBytesPerEntry-1) > len(body) {
		return 0, 0, nil, errVarInt
	}
	return count, mask, body, nil
}

func (b IDBunch) readIDs(body []byte, count int, mask uint64, setID func(int, int64)) ([]byte, error) {
	if mask != 0 {
		for i := range count {
			setID(i, b.FirstID+int64(bits.TrailingZeros64(mask)))
			mask &= mask - 1
		}
		return body, nil
	}
	var id int64
	for i := range count {
		delta, n := binary.Varint(body)
		if n <= 0 {
			return nil, errVarInt
		}
		body = body[n:]
		id += delta
		setID(i, id)
	}
	return body, nil
}
