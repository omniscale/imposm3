package binary

import (
	"encoding/binary"
	"errors"
	"math/bits"
	"slices"

	"github.com/omniscale/imposm3/element"
)

// RefBunchID is the LevelDB key for 64 consecutive source IDs. Arithmetic
// shift rounds down, so -1 belongs to the bunch [-64, -1].
func RefBunchID(id int64) int64 { return id >> 6 }

// RefBunchEncoder groups reverse dependencies by parent. The node-to-way
// index answers "which ways contain this node?" Nodes with consecutive IDs
// often belong to the same way. On disk we group them by way, storing each
// way ID once per bunch with a compact bitmap marking which of the 64 node
// IDs belong to it. This can use about half the space of listing the way IDs
// separately for each node.
//
// The first parent uses a signed varint. The rest are positive unsigned deltas
// in ascending parent order.
type RefBunchEncoder struct {
	masks   map[int64]uint64
	parents []int64
}

// Marshal reuses dst and encoder scratch. Every row must belong to bunchID.
// Duplicate edges coalesce and rows without parents occupy no space.
func (enc *RefBunchEncoder) Marshal(bunchID int64, rows []element.IDRefs, dst []byte) []byte {
	if enc.masks == nil {
		enc.masks = make(map[int64]uint64)
	}
	clear(enc.masks)
	enc.parents = enc.parents[:0]
	for _, row := range rows {
		if RefBunchID(row.ID) != bunchID {
			panic("source ID outside reverse-index bunch")
		}
		bit := uint64(1) << uint(row.ID&63)
		for _, parent := range row.Refs {
			mask := enc.masks[parent]
			if mask == 0 {
				enc.parents = append(enc.parents, parent)
			}
			enc.masks[parent] = mask | bit
		}
	}
	slices.Sort(enc.parents)
	dst = dst[:0]
	var prev int64
	for i, parent := range enc.parents {
		if i == 0 {
			dst = binary.AppendVarint(dst, parent)
		} else {
			// A gap crossing zero can be larger than MaxInt64.
			dst = binary.AppendUvarint(dst, uint64(parent)-uint64(prev))
		}
		dst = appendSlots(dst, enc.masks[parent])
		prev = parent
	}
	return dst
}

var errRefBunch = errors.New("invalid reverse-index bunch")

// UnmarshalRefBunch reconstructs sorted source rows and sorted parent lists.
func UnmarshalRefBunch(bunchID int64, data []byte, rows []element.IDRefs) ([]element.IDRefs, error) {
	base := bunchID << 6
	if RefBunchID(base) != bunchID {
		return nil, errRefBunch
	}
	var slots [64][]int64
	var seen uint64
	var parent int64
	count := 0
	rows = rows[:cap(rows)]
	for len(data) > 0 {
		if seen == 0 {
			id, n := binary.Varint(data)
			if n <= 0 {
				return nil, errRefBunch
			}
			parent, data = id, data[n:]
		} else {
			delta, n := binary.Uvarint(data)
			next := int64(uint64(parent) + delta)
			if n <= 0 || next <= parent {
				return nil, errRefBunch
			}
			parent, data = next, data[n:]
		}
		mask, n := readSlots(data)
		if mask == 0 {
			return nil, errRefBunch
		}
		data = data[n:]
		for mask != 0 {
			slot := bits.TrailingZeros64(mask)
			bit := uint64(1) << slot
			if seen&bit == 0 {
				// Lend one distinct destination buffer to each newly seen slot.
				if count < len(rows) {
					slots[slot] = rows[count].Refs[:0]
				}
				count++
				seen |= bit
			}
			slots[slot] = append(slots[slot], parent)
			mask &= mask - 1
		}
	}
	rows = slices.Grow(rows[:0], count)[:count]
	for i := range rows {
		slot := bits.TrailingZeros64(seen)
		rows[i] = element.IDRefs{ID: base + int64(slot), Refs: slots[slot]}
		seen &= seen - 1
	}
	return rows, nil
}

// Tags 0..63 encode a single slot directly. The other shapes use a tag
// followed by inclusive endpoints, a bitmap, or up to seven slot offsets.
const (
	slotsFull    = 65
	slotsSpan    = 66
	slotsBitmap  = 67
	slotsPresent = 68 // plus the number of offsets
	slotsMissing = 80 // plus the number of offsets
)

func appendSlots(dst []byte, mask uint64) []byte {
	count := bits.OnesCount64(mask)
	lo := bits.TrailingZeros64(mask)
	switch count {
	case 1:
		return append(dst, byte(lo))
	case 64:
		return append(dst, slotsFull)
	}
	hi := 63 - bits.LeadingZeros64(mask)
	if hi-lo+1 == count {
		return append(dst, slotsSpan, byte(lo), byte(hi))
	}
	switch {
	case count <= 7:
		dst = append(dst, byte(slotsPresent+count))
	case count >= 57:
		dst = append(dst, byte(slotsMissing+64-count))
		mask = ^mask
	default:
		return binary.LittleEndian.AppendUint64(append(dst, slotsBitmap), mask)
	}
	for mask != 0 {
		dst = append(dst, byte(bits.TrailingZeros64(mask)))
		mask &= mask - 1
	}
	return dst
}

// A zero mask is invalid. No parent can have an empty set of source slots.
func readSlots(data []byte) (uint64, int) {
	if len(data) == 0 {
		return 0, 0
	}
	tag := data[0]
	switch {
	case tag < 64:
		return uint64(1) << tag, 1
	case tag == slotsFull:
		return ^uint64(0), 1
	case tag == slotsSpan:
		if len(data) < 3 || data[1] > data[2] || data[2] >= 64 {
			return 0, 0
		}
		return (^uint64(0) << data[1]) & (^uint64(0) >> (63 - data[2])), 3
	case tag == slotsBitmap:
		if len(data) < 9 {
			return 0, 0
		}
		return binary.LittleEndian.Uint64(data[1:]), 9
	case tag >= slotsPresent+2 && tag <= slotsPresent+7, tag >= slotsMissing+1 && tag <= slotsMissing+7:
		count := int(tag - slotsPresent)
		if tag > slotsMissing {
			count = int(tag - slotsMissing)
		}
		if len(data) < 1+count {
			return 0, 0
		}
		var mask uint64
		offsets := data[1 : 1+count]
		for i, slot := range offsets {
			if slot >= 64 || (i > 0 && slot <= offsets[i-1]) {
				return 0, 0
			}
			mask |= uint64(1) << slot
		}
		if tag > slotsMissing {
			mask = ^mask
		}
		return mask, 1 + count
	default:
		return 0, 0
	}
}
