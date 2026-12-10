package binary

import (
	"bytes"
	"encoding/binary"
	"maps"
	"math"
	"slices"
	"strings"
	"testing"

	osm "github.com/omniscale/go-osm/v3"
)

func FuzzNodeRoundTrip(f *testing.F) {
	f.Add(uint32(0), uint32(math.MaxUint32), "building", "yes")
	f.Add(uint32(math.MaxUint32), uint32(0), "name", "Monaco")
	f.Add(uint32(1), uint32(2), "\ue008key", "\ufffd")
	f.Add(uint32(3), uint32(4), "\x00key", "")
	f.Fuzz(func(t *testing.T, lon, lat uint32, key, value string) {
		node := osm.Node{Coord: fuzzCoord(lon, lat)}
		node.Tags = osm.Tags{"place": "city", key: value}
		wire, err := MarshalNode(&node)
		if err != nil {
			t.Fatal(err)
		}
		got, err := UnmarshalNode(wire)
		if err != nil {
			t.Fatal(err)
		}
		if math.Abs(got.X-node.X) > 1e-7 || math.Abs(got.Y-node.Y) > 1e-7 || !maps.Equal(got.Tags, node.Tags) {
			t.Fatalf("got %v, want %v", got, node)
		}
	})
}

func FuzzTagsFromArray(f *testing.F) {
	f.Add("\ue000\x00\x01Monaco\x00surface\x00gravel")
	f.Add("\ufffd\ue008\x00escaped key")
	f.Add("missing value")
	f.Fuzz(func(t *testing.T, fields string) {
		tags, err := tagsFromArray(strings.Split(fields, "\x00"))
		if err != nil {
			return
		}
		got, err := tagsFromArray(tagsAsArray(tags))
		if err != nil || !maps.Equal(got, tags) {
			t.Fatalf("got %q, want %q, error %v", got, tags, err)
		}
	})
}

func FuzzWayRoundTrip(f *testing.F) {
	var data []byte
	for _, id := range []int64{1000, 1002, 1001, 1001, math.MinInt64, math.MaxInt64} {
		data = binary.LittleEndian.AppendUint64(data, uint64(id))
	}
	f.Add([]byte{})
	f.Add(data)
	f.Fuzz(func(t *testing.T, data []byte) {
		var refs []int64
		for word := range slices.Chunk(data, 8) {
			refs = append(refs, int64(fuzzWord(word)))
		}
		way := osm.Way{Refs: slices.Clone(refs)}
		wire, err := MarshalWay(&way)
		if err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(way.Refs, refs) {
			t.Fatal("marshal modified the way's refs")
		}
		legacy := Way{Refs: deltaPack(refs)}
		oldWire, err := legacy.Marshal()
		if err != nil {
			t.Fatal(err)
		}
		for _, record := range [][]byte{wire, oldWire} {
			got, err := UnmarshalWay(record)
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(got.Refs, refs) {
				t.Fatalf("got refs %v, want %v", got.Refs, refs)
			}
		}
	})
}

func FuzzRelationRoundTrip(f *testing.F) {
	var ids []byte
	for _, id := range []int64{42, 42, -1} {
		ids = binary.LittleEndian.AppendUint64(ids, uint64(id))
	}
	f.Add([]byte{}, []byte{}, "")
	f.Add(ids, []byte{0, 1, 2}, "stop\x00outer\x00")
	f.Add(ids, []byte{1}, "stop\x00outer\x00")
	f.Add(ids, []byte{0, 1, 2}, "outer")
	f.Fuzz(func(t *testing.T, ids, types []byte, roles string) {
		// Build the three parallel fields independently so their lengths can disagree.
		record := Relation{Tags: []string{"\x01Monaco"}}
		for word := range slices.Chunk(ids, 8) {
			record.MemberIds = append(record.MemberIds, int64(fuzzWord(word)))
		}
		for _, typ := range types {
			record.MemberTypes = append(record.MemberTypes, Relation_MemberType(typ%3))
		}
		if roles != "" || len(ids) != 0 {
			record.MemberRoles = strings.Split(roles, "\x00")
		}
		wire, err := record.Marshal()
		if err != nil {
			t.Fatal(err)
		}
		got, err := UnmarshalRelation(wire)
		if len(record.MemberIds) != len(types) || len(record.MemberIds) != len(record.MemberRoles) {
			if err == nil {
				t.Fatal("accepted inconsistent relation member lists")
			}
			return
		}
		if err != nil {
			t.Fatal(err)
		}
		if len(got.Members) != len(types) || !maps.Equal(got.Tags, osm.Tags{"name": "Monaco"}) {
			t.Fatalf("unexpected decoded relation %v", got)
		}
		for i, member := range got.Members {
			if member.ID != record.MemberIds[i] || member.Type != osm.MemberType(record.MemberTypes[i]) || member.Role != record.MemberRoles[i] {
				t.Fatalf("wrong member at index %d: %v", i, member)
			}
		}
		// The input is canonical protobuf with a single tag, so its bytes are stable.
		encoded, err := MarshalRelation(got)
		if err != nil || !bytes.Equal(encoded, wire) {
			t.Fatalf("encoded %x, want %x, error %v", encoded, wire, err)
		}
	})
}
