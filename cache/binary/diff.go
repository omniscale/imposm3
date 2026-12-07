package binary

import (
	"encoding/binary"
	"slices"

	"github.com/omniscale/imposm3/element"
)

func MarshalIDRefsBunch(idRefs []element.IDRefs) []byte {
	return MarshalIDRefsBunch2(idRefs, nil)
}

func MarshalIDRefsBunch2(idRefs []element.IDRefs, buf []byte) []byte {
	return (IDBunch{}).MarshalRefs(idRefs, buf)
}

func (b IDBunch) MarshalRefs(idRefs []element.IDRefs, buf []byte) []byte {
	buf = slices.Grow(buf[:0], len(idRefs)*11+binary.MaxVarintLen64)
	buf, mask := b.appendIDs(buf, len(idRefs), func(i int) int64 { return idRefs[i].ID })
	idsEnd := len(buf)
	for _, entry := range idRefs {
		buf = binary.AppendUvarint(buf, uint64(len(entry.Refs)))
	}
	var lastRef int64
	for _, entry := range idRefs {
		for _, ref := range entry.Refs {
			buf = binary.AppendVarint(buf, ref-lastRef)
			lastRef = ref
		}
	}
	return b.packBitmap(buf, idsEnd, mask)
}

func UnmarshalIDRefsBunch(buf []byte) []element.IDRefs {
	length, n := binary.Uvarint(buf)
	if n <= 0 {
		return nil
	}

	offset := n

	idRefs := make([]element.IDRefs, length)

	last := int64(0)
	for i := 0; uint64(i) < length; i++ {
		idRefs[i].ID, n = binary.Varint(buf[offset:])
		if n <= 0 {
			panic("no data")
		}
		offset += n
		idRefs[i].ID += last
		last = idRefs[i].ID
	}
	var numRefs uint64
	for i := 0; uint64(i) < length; i++ {
		numRefs, n = binary.Uvarint(buf[offset:])
		if n <= 0 {
			panic("no data")
		}
		offset += n
		idRefs[i].Refs = make([]int64, numRefs)
	}
	last = 0
	for idIdx := 0; uint64(idIdx) < length; idIdx++ {
		for refIdx := 0; refIdx < len(idRefs[idIdx].Refs); refIdx++ {
			idRefs[idIdx].Refs[refIdx], n = binary.Varint(buf[offset:])
			if n <= 0 {
				panic("no data")
			}
			offset += n
			idRefs[idIdx].Refs[refIdx] += last
			last = idRefs[idIdx].Refs[refIdx]
		}
	}
	return idRefs
}

func UnmarshalIDRefsBunch2(buf []byte, idRefs []element.IDRefs) []element.IDRefs {
	refs, err := DecodeIDRefsBunch(buf, idRefs)
	if err != nil {
		panic(err)
	}
	return refs
}

func DecodeIDRefsBunch(buf []byte, idRefs []element.IDRefs) ([]element.IDRefs, error) {
	return (IDBunch{}).UnmarshalRefs(buf, idRefs)
}

func (b IDBunch) UnmarshalRefs(buf []byte, idRefs []element.IDRefs) ([]element.IDRefs, error) {
	count, mask, body, err := b.readHeader(buf, 2)
	if err != nil {
		return nil, err
	}
	if cap(idRefs) < count {
		idRefs = make([]element.IDRefs, count)
	} else {
		idRefs = idRefs[:count]
	}
	body, err = b.readIDs(body, count, mask, func(i int, id int64) { idRefs[i].ID = id })
	if err != nil {
		return nil, err
	}
	var offset, n int
	var totalRefs, numRefs uint64
	for i := range idRefs {
		numRefs, n = binary.Uvarint(body[offset:])
		if n <= 0 {
			return nil, errVarInt
		}
		offset += n
		if totalRefs > uint64(len(body)-offset) || numRefs > uint64(len(body)-offset)-totalRefs {
			return nil, errVarInt
		}
		totalRefs += numRefs
		if uint64(cap(idRefs[i].Refs)) < numRefs {
			idRefs[i].Refs = make([]int64, numRefs)
		} else {
			idRefs[i].Refs = idRefs[i].Refs[:numRefs]
		}
	}
	var last int64
	for idIdx := range idRefs {
		for refIdx := 0; refIdx < len(idRefs[idIdx].Refs); refIdx++ {
			idRefs[idIdx].Refs[refIdx], n = binary.Varint(body[offset:])
			if n <= 0 {
				return nil, errVarInt
			}
			offset += n
			idRefs[idIdx].Refs[refIdx] += last
			last = idRefs[idIdx].Refs[refIdx]
		}
	}
	if mask != 0 && offset != len(body) {
		return nil, errVarInt
	}
	return idRefs, nil
}
