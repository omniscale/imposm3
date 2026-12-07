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

// Write the delta header first so sparse, duplicate or out-of-order IDs can
// retain their exact representation. The payload is common to both formats.
func (b IDBunch) appendIDs(buf []byte, count int, idAt func(int) int64) ([]byte, uint64) {
	buf = binary.AppendUvarint(buf, uint64(count))
	canPack := b.supportsBitmap() && int64(count) <= b.Size
	var last int64
	var mask uint64
	for i := range count {
		id := idAt(i)
		buf = binary.AppendVarint(buf, id-last)
		if canPack {
			if id < b.FirstID || id-b.FirstID >= b.Size || (i > 0 && id <= last) {
				canPack = false
			} else {
				mask |= uint64(1) << uint(id-b.FirstID)
			}
		}
		last = id
	}
	if !canPack {
		mask = 0
	}
	return buf, mask
}

func (b IDBunch) packBitmap(buf []byte, idsEnd int, mask uint64) []byte {
	if mask == 0 {
		return buf
	}
	headerSize := 1 + int(b.Size/8)
	if headerSize >= idsEnd {
		return buf
	}
	buf[0] = 0
	if b.Size == 32 {
		binary.LittleEndian.PutUint32(buf[1:], uint32(mask))
	} else {
		binary.LittleEndian.PutUint64(buf[1:], mask)
	}
	n := copy(buf[headerSize:], buf[idsEnd:])
	return buf[:headerSize+n]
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
