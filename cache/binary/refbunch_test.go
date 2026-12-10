package binary

import (
	"bytes"
	"encoding/binary"
	"maps"
	"math"
	"slices"
	"testing"

	"github.com/omniscale/imposm3/element"
)

func equalRefRows(a, b []element.IDRefs) bool {
	return slices.EqualFunc(a, b, func(a, b element.IDRefs) bool {
		return a.ID == b.ID && slices.Equal(a.Refs, b.Refs)
	})
}

// One group per parent in the coords_index fixture.
const luxembourgRefBunch = "\xc6\xc0\xed\xdf\x06\x0c" +
	"\xd9\xaf\xd1\x13\x48\x02\x04\x0b\x0c" +
	"\x86\x96\x99\xc2\x01\x47\x04\x0b\x0c"

func TestRefBunchLuxembourg(t *testing.T) {
	// Actual coords_index bunch. Slots 2, 4, 11 and 12 share three ways.
	// The first way covers slot 12. The other two use explicit slot lists.
	const a, b, c = 905818147, 946997244, 1354257154
	rows := []element.IDRefs{
		{ID: 8048502274, Refs: []int64{b}},
		{ID: 8048502276, Refs: []int64{b, c}},
		{ID: 8048502283, Refs: []int64{b, c}},
		{ID: 8048502284, Refs: []int64{a, b, c}},
	}
	wire := []byte(luxembourgRefBunch)
	const key = 125757848
	var enc RefBunchEncoder
	if got := enc.Marshal(key, rows, nil); !bytes.Equal(got, wire) {
		t.Fatalf("got %x, want %x", got, wire)
	}
	got, err := UnmarshalRefBunch(key, wire, nil)
	if err != nil || !equalRefRows(got, rows) {
		t.Fatalf("decoded %v, error %v", got, err)
	}
}

func TestRefBunchSlots(t *testing.T) {
	const full uint64 = math.MaxUint64
	check := func(mask uint64, tag byte, size int) {
		t.Helper()
		buf := appendSlots(nil, mask)
		if len(buf) != size || buf[0] != tag {
			t.Fatalf("mask %016x encoded as %x, want tag %d in %d bytes", mask, buf, tag, size)
		}
		if got, n := readSlots(buf); got != mask || n != size {
			t.Fatalf("%x decoded as %016x in %d bytes, want %016x", buf, got, n, mask)
		}
		for cut := range buf {
			if got, _ := readSlots(buf[:cut]); got != 0 {
				t.Fatalf("accepted partial slot set %x", buf[:cut])
			}
		}
	}

	check(full, slotsFull, 1)
	for lo := range 64 {
		mask := uint64(1) << lo
		check(mask, byte(lo), 1)
		for hi := lo + 1; hi < 64; hi++ {
			mask |= uint64(1) << hi
			if mask != full {
				check(mask, slotsSpan, 3)
			}
		}
	}
	// Fill every cardinality with dispersed slots. Check either side of both
	// thresholds where a bitmap becomes smaller than a list of offsets.
	var dispersed uint64
	for count := 1; count <= 63; count++ {
		dispersed |= uint64(1) << ((count * 17) & 63)
		switch {
		case count == 1:
			check(dispersed, 17, 1)
		case count <= 7:
			check(dispersed, byte(slotsPresent+count), 1+count)
		case count <= 56:
			check(dispersed, slotsBitmap, 9)
		case count == 63:
			check(dispersed, slotsSpan, 3) // all but slot zero
		default:
			check(dispersed, byte(slotsMissing+64-count), 1+64-count)
		}
	}
	check(^(uint64(1) << 32), slotsMissing+1, 2)
}

func TestRefBunchIDRange(t *testing.T) {
	parents := []int64{math.MinInt64, math.MaxInt64, -1, 0, 1, 1 << 31, 1 << 32, 1 << 53}
	// First-parent ZigZag transitions and unsigned delta transitions.
	for shift := 7; shift <= 63; shift += 7 {
		for _, magnitude := range []uint64{uint64(1) << shift, uint64(1) << (shift - 1)} {
			for _, offset := range []int64{-1, 0, 1} {
				id := int64(magnitude) + offset
				parents = append(parents, id, -id)
			}
		}
	}
	slices.Sort(parents)
	parents = slices.Compact(parents)
	sources := []int64{math.MinInt64, math.MinInt64 + 63, -65, -64, -1, 0, 63, 64,
		1<<31 - 1, 1 << 32, 1<<53 + 1, math.MaxInt64 - 63, math.MaxInt64}
	var enc RefBunchEncoder
	var buf []byte
	var got []element.IDRefs
	for _, id := range sources {
		key := RefBunchID(id)
		for _, first := range parents {
			// Includes the largest possible delta, from MinInt64 to MaxInt64.
			refs := []int64{first}
			if first < math.MaxInt64 {
				refs = append(refs, math.MaxInt64)
			}
			rows := []element.IDRefs{{ID: id, Refs: refs}}
			buf = enc.Marshal(key, rows, buf)
			var err error
			got, err = UnmarshalRefBunch(key, buf, got)
			if err != nil || !equalRefRows(got, rows) {
				t.Fatalf("source %d, parents %v: got %v, error %v", id, refs, got, err)
			}
		}
	}
}

func TestRefBunchRejectsSourceFromAnotherKey(t *testing.T) {
	// Nodes -1 and 63 share the same six slot bits.
	defer func() {
		if recover() == nil {
			t.Fatal("encoded node -1 as node 63")
		}
	}()
	var enc RefBunchEncoder
	enc.Marshal(0, []element.IDRefs{{ID: -1, Refs: []int64{100}}}, nil)
}

func TestRefBunchFanoutAndReuse(t *testing.T) {
	var enc RefBunchEncoder
	var buf []byte
	var got []element.IDRefs
	for _, numSlots := range []int{64, 1, 0, 7, 32, 63, 2, 64} {
		var rows []element.IDRefs
		for slot := range numSlots {
			// The first parent encountered belongs to the last row. This
			// exercises permutation of reused buffers during decoding.
			refs := []int64{-int64(slot + 1)}
			for i := range 512 {
				if i%2 == slot%2 {
					refs = append(refs, int64(i))
				}
			}
			rows = append(rows, element.IDRefs{ID: int64(slot), Refs: refs})
		}
		buf = enc.Marshal(0, rows, buf)
		var err error
		got, err = UnmarshalRefBunch(0, buf, got[:0])
		if err != nil || !equalRefRows(got, rows) {
			t.Fatalf("%d source slots: wrong round trip, error %v", numSlots, err)
		}
	}
}

func TestRefBunchRejectsMalformed(t *testing.T) {
	group := binary.AppendVarint(nil, math.MaxInt64)
	group = append(group, 0)
	for name, data := range map[string][]byte{
		"missing mask": {2}, "partial first parent": {0x80},
		"overlong first parent": bytes.Repeat([]byte{0xff}, 10),
		"partial delta":         {2, 0, 0x80}, "overlong delta": append([]byte{2, 0}, bytes.Repeat([]byte{0xff}, 10)...),
		"repeated parent": {2, 0, 0, 0}, "parent overflow": append(group, 1, 0),
		"empty set": {2, 64}, "unknown tag": {2, 255},
		"span in reverse": {2, slotsSpan, 5, 1}, "span outside bunch": {2, slotsSpan, 0, 64},
		"empty bitmap":           append([]byte{2, slotsBitmap}, make([]byte, 8)...),
		"duplicate offsets":      {2, slotsPresent + 2, 0, 0},
		"unsorted offsets":       {2, slotsPresent + 2, 63, 0},
		"invalid missing offset": {2, slotsMissing + 1, 64},
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := UnmarshalRefBunch(0, data, nil); err == nil {
				t.Fatalf("accepted %x", data)
			}
		})
	}
	for _, key := range []int64{math.MinInt64>>6 - 1, math.MaxInt64>>6 + 1} {
		if _, err := UnmarshalRefBunch(key, []byte{2, 0}, nil); err == nil {
			t.Fatalf("accepted out-of-range key %d", key)
		}
	}
}

func FuzzRefBunchRoundTrip(f *testing.F) {
	const omitSharedParent = 1 << 6 // the low six bits select the source slot
	f.Add(int64(0), int64(-1), []byte{})
	f.Add(int64(math.MinInt64), int64(math.MaxInt64), bytes.Repeat([]byte{0xff}, 18))
	f.Add(int64(math.MaxInt64), int64(100), []byte{0, 1, 2, 3, 4, 5, 6, 7, 8, 63})
	// Three overlapping parents, each with a different slot encoding.
	var edges []byte
	for slot := range 64 {
		for parent, mask := range []uint64{0xff, 0x5555555555555555, ^uint64(1 << 32)} {
			if mask&(uint64(1)<<slot) != 0 {
				edges = append(edges, byte(slot)|omitSharedParent)
				edges = binary.LittleEndian.AppendUint64(edges, uint64(parent))
			}
		}
	}
	f.Add(int64(64), int64(-1), edges)
	f.Fuzz(func(t *testing.T, source, first int64, edges []byte) {
		key := RefBunchID(source)
		base := key << 6
		// Independent set-of-edges model. Supply empty rows, unsorted input,
		// duplicate sources and duplicate parents to the encoder.
		model := make(map[int64]map[int64]bool)
		rows := []element.IDRefs{{ID: source}}
		for len(edges) > 0 {
			id := base + int64(edges[0]&63)
			parent := first
			if len(edges) >= 9 {
				parent = int64(binary.LittleEndian.Uint64(edges[1:]))
			}
			if model[id] == nil {
				model[id] = make(map[int64]bool)
			}
			model[id][parent] = true
			refs := []int64{parent, parent}
			if edges[0]&omitSharedParent == 0 {
				refs = append(refs, first)
				model[id][first] = true
			}
			rows = append(rows, element.IDRefs{ID: id, Refs: refs})
			edges = edges[min(9, len(edges)):]
		}
		var want []element.IDRefs
		for _, id := range slices.Sorted(maps.Keys(model)) {
			want = append(want, element.IDRefs{ID: id, Refs: slices.Sorted(maps.Keys(model[id]))})
		}
		var enc RefBunchEncoder
		wire := enc.Marshal(key, rows, nil)
		got, err := UnmarshalRefBunch(key, wire, nil)
		if err != nil || !equalRefRows(got, want) {
			t.Fatalf("got %v, want %v, error %v", got, want, err)
		}
		if !bytes.Equal(wire, enc.Marshal(key, got, nil)) {
			t.Fatal("encoding depends on source order or duplicates")
		}
	})
}

func FuzzUnmarshalRefBunch(f *testing.F) {
	f.Add([]byte{2, 63, 1, slotsFull})
	f.Add([]byte{0xff, 0xff})
	f.Add([]byte(luxembourgRefBunch))
	f.Add([]byte{2, slotsSpan, 0, 7})
	f.Add(binary.LittleEndian.AppendUint64([]byte{2, slotsBitmap}, 0x5555555555555555))
	f.Add([]byte{2, slotsMissing + 1, 32})
	f.Fuzz(func(t *testing.T, data []byte) {
		rows, err := UnmarshalRefBunch(0, data, nil)
		if err != nil {
			return
		}
		var enc RefBunchEncoder
		got, err := UnmarshalRefBunch(0, enc.Marshal(0, rows, nil), nil)
		if err != nil || !equalRefRows(rows, got) {
			t.Fatalf("unstable decoded rows for %x", data)
		}
	})
}

func TestRefBunchUnsignedDeltas(t *testing.T) {
	const first int64 = math.MinInt64
	var enc RefBunchEncoder
	for shift := 7; shift <= 63; shift += 7 {
		for _, delta := range []uint64{1<<shift - 1, 1 << shift, 1<<shift + 1} {
			second := int64(uint64(1)<<63 + delta)
			rows := []element.IDRefs{{ID: 63, Refs: []int64{first, second}}}
			// Compare against the unsigned varint for the gap independently of decoding.
			want := append(binary.AppendVarint(nil, first), 63)
			want = append(binary.AppendUvarint(want, delta), 63)
			wire := enc.Marshal(0, rows, nil)
			if !bytes.Equal(wire, want) {
				t.Fatalf("delta %d encoded in %x, want %x", delta, wire, want)
			}
			got, err := UnmarshalRefBunch(0, wire, nil)
			if err != nil || !equalRefRows(got, rows) {
				t.Fatalf("delta %d: decoded %v, error %v", delta, got, err)
			}
		}
	}
}
