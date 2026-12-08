package cache

import (
	"errors"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/jmhodges/levigo"
	osm "github.com/omniscale/go-osm/v3"
	"github.com/omniscale/imposm3/cache/binary"
	"github.com/omniscale/imposm3/element"
)

func (index *bunchRefCache) mustGetRefs(t *testing.T, id int64) []int64 {
	t.Helper()
	refs, err := index.GetRefs(id)
	if err != nil {
		t.Fatal(err)
	}
	return refs
}

func TestDiffCache(t *testing.T) {

	cacheDir, _ := os.MkdirTemp("", "imposm_test")
	defer os.RemoveAll(cacheDir)

	cache, err := newCoordsRefIndex(cacheDir, openOptions{createIfMissing: true})
	if err != nil {
		t.Fatal()
	}
	defer cache.Close()

	w1 := osm.Way{}
	w1.ID = 100
	w1.Refs = []int64{1000, 1001, 1002}
	cache.AddFromWay(&w1)

	w2 := osm.Way{}
	w2.ID = 200
	w2.Refs = []int64{1002, 1003, 1004}
	cache.AddFromWay(&w2)

	cache.DeleteFromWay(&w1)

	if ids := cache.mustGetRefs(t, 1000); len(ids) != 0 {
		t.Fatal(ids)
	}
	if ids := cache.mustGetRefs(t, 1002); len(ids) != 1 {
		t.Fatal(ids)
	}

}

func TestConcurrentRefAdds(t *testing.T) {
	index, err := newCoordsRefIndex(t.TempDir(), openOptions{createIfMissing: true})
	if err != nil {
		t.Fatal(err)
	}
	defer index.Close()

	// All ways share the same nodes, so their updates touch the same bunch.
	refs := make([]int64, 64)
	for i := range refs {
		refs[i] = int64(64 + i)
	}
	wayIDs := make([]int64, 16)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := range wayIDs {
		wayID := int64(i + 1)
		wayIDs[i] = wayID
		wg.Go(func() {
			<-start
			index.AddFromWay(&osm.Way{Element: osm.Element{ID: wayID}, Refs: refs})
		})
	}
	close(start)
	wg.Wait()

	for _, id := range refs {
		if got := index.mustGetRefs(t, id); !slices.Equal(got, wayIDs) {
			t.Fatalf("node %d: got way refs %v, want %v", id, got, wayIDs)
		}
	}
}

func TestRefAddsAcrossBunches(t *testing.T) {
	index := NewDiffCache(t.TempDir())
	if err := index.Open(); err != nil {
		t.Fatal(err)
	}
	defer index.Close()

	// The way crosses bunch boundaries, repeats a node, and shares a node
	// with another way. Its node order is significant for geometry.
	nodeIDs := []int64{130, 63, 65, 64, 63, 1}
	way := osm.Way{Element: osm.Element{ID: 42}, Refs: slices.Clone(nodeIDs)}
	if err := index.Coords.addRefs([]int64{64}, 42); err != nil {
		t.Fatal(err)
	}
	if err := index.Coords.addRefs([]int64{65}, 99); err != nil {
		t.Fatal(err)
	}
	index.Coords.AddFromWay(&way)

	// Looking up node 130 alone would hide any entries carried over from the previous bunch.
	key := idToKeyBuf(binary.RefBunchID(130))
	data, err := index.Coords.db.Get(index.Coords.ro, key)
	if err != nil {
		t.Fatal(err)
	}
	got, err := binary.UnmarshalRefBunch(binary.RefBunchID(130), data, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].ID != 130 {
		t.Fatalf("bunch for node 130: got %v, want only node 130", got)
	}

	index.Coords.AddFromWay(&way)
	for i, id := range nodeIDs {
		if way.Refs[i] != id {
			t.Fatalf("way node %d moved", id)
		}
		want := []int64{42}
		if id == 65 {
			want = []int64{42, 99}
		}
		if got := index.Coords.mustGetRefs(t, id); !slices.Equal(got, want) {
			t.Fatalf("node %d: got way refs %v, want %v", id, got, want)
		}
	}

	members := []osm.Member{
		{Type: osm.WayMember, ID: 130}, {Type: osm.NodeMember, ID: 64},
		{Type: osm.RelationMember, ID: 20}, {Type: osm.NodeMember, ID: 1},
		{Type: osm.WayMember, ID: 2}, {Type: osm.NodeMember, ID: 64},
	}
	original := slices.Clone(members)
	index.Ways.AddFromMembers(50, members)
	index.CoordsRel.AddFromMembers(50, members)
	for i, m := range original {
		if m.ID != members[i].ID || m.Type != members[i].Type {
			t.Fatalf("relation member %d moved", m.ID)
		}
		var ways, nodes []int64
		switch m.Type {
		case osm.WayMember:
			ways = []int64{50}
		case osm.NodeMember:
			nodes = []int64{50}
		}
		if got := index.Ways.mustGetRefs(t, m.ID); !slices.Equal(got, ways) {
			t.Fatalf("member %d: got way-to-relation refs %v, want %v", m.ID, got, ways)
		}
		if got := index.CoordsRel.mustGetRefs(t, m.ID); !slices.Equal(got, nodes) {
			t.Fatalf("member %d: got node-to-relation refs %v, want %v", m.ID, got, nodes)
		}
	}
}

func TestLinearImportWayAndRelationRefs(t *testing.T) {
	index := NewDiffCache(t.TempDir())
	if err := index.Open(); err != nil {
		t.Fatal(err)
	}
	defer index.Close()
	index.StartLinearImport(nil)

	// Both member types span several messages. Reuse the input after each
	// submission and merge the second parent's refs into the flushed bunches.
	const numNodes = 513
	for _, parent := range []int64{42, 43} {
		way := osm.Way{Refs: make([]int64, numNodes)}
		way.ID = parent
		members := make([]osm.Member, 0, 2*numNodes)
		for i := range way.Refs {
			id := int64(i + 1)
			way.Refs[i] = id
			members = append(members, osm.Member{ID: id, Type: osm.NodeMember},
				osm.Member{ID: id + 1000, Type: osm.WayMember})
		}
		if err := index.Coords.AddFromWay(&way); err != nil {
			t.Fatal(err)
		}
		if err := index.CoordsRel.AddFromMembers(parent, members); err != nil {
			t.Fatal(err)
		}
		if err := index.Ways.AddFromMembers(parent, members); err != nil {
			t.Fatal(err)
		}
		clear(way.Refs)
		clear(members)
		if parent == 42 {
			if err := index.Flush(); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := index.Close(); err != nil {
		t.Fatal(err)
	}
	if err := index.OpenExisting(); err != nil {
		t.Fatal(err)
	}
	want := []int64{42, 43}
	for id := int64(1); id <= numNodes; id++ {
		if got := index.Coords.mustGetRefs(t, id); !slices.Equal(got, want) {
			t.Fatalf("node %d has way refs %v, want %v", id, got, want)
		}
		if got := index.CoordsRel.mustGetRefs(t, id); !slices.Equal(got, want) {
			t.Fatalf("node %d has relation refs %v, want %v", id, got, want)
		}
		if got := index.Ways.mustGetRefs(t, id+1000); !slices.Equal(got, want) {
			t.Fatalf("way %d has relation refs %v, want %v", id+1000, got, want)
		}
	}
}

func TestWriteDiff(t *testing.T) {
	cacheDir, _ := os.MkdirTemp("", "imposm_test")
	defer os.RemoveAll(cacheDir)

	cache, err := newRefIndex(cacheDir, &globalCacheOptions.CoordsIndex, openOptions{createIfMissing: true})
	if err != nil {
		t.Fatal()
	}
	defer cache.Close()
	cache.SetLinearImport(true)

	// Cover negative and positive bunches on either side of zero.
	for w := range 5 {
		for n := -63; n < 200; n++ {
			if err := cache.addRefs([]int64{int64(n)}, int64(w)); err != nil {
				t.Fatal(err)
			}
		}
	}

	if err := cache.SetLinearImport(false); err != nil {
		t.Fatal(err)
	}

	for n := -63; n < 200; n++ {
		refs := cache.mustGetRefs(t, int64(n))
		if len(refs) != 5 {
			t.Fatal(refs)
		}
	}
}

func TestLinearImportMergeAcrossBunches(t *testing.T) {
	index, err := newCoordsRefIndex(t.TempDir(), openOptions{createIfMissing: true})
	if err != nil {
		t.Fatal(err)
	}
	defer index.Close()
	if err := index.SetLinearImport(true); err != nil {
		t.Fatal(err)
	}

	// Flush differently sized bunches, then insert and merge IDs into each.
	ways := [][]int64{
		{5, 3, 1, 65, 129, 131, 133},
		{3, 65, 131},
		{130, 65, 3, 2, 3},
		{132, 66, 2},
	}
	for i, nodes := range ways {
		if i == 2 {
			if err := index.Flush(); err != nil {
				t.Fatal(err)
			}
		}
		if err := index.addRefs(nodes, int64(i+1)); err != nil {
			t.Fatal(err)
		}
	}
	if err := index.SetLinearImport(false); err != nil {
		t.Fatal(err)
	}
	for id, want := range map[int64][]int64{
		1: {1}, 2: {3, 4}, 3: {1, 2, 3}, 5: {1},
		65: {1, 2, 3}, 66: {4},
		129: {1}, 130: {3}, 131: {1, 2}, 132: {4}, 133: {1},
	} {
		if got := index.mustGetRefs(t, id); !slices.Equal(got, want) {
			t.Fatalf("node %d: got way refs %v, want %v", id, got, want)
		}
	}
}

func BenchmarkWriteDiff(b *testing.B) {
	b.StopTimer()
	cacheDir, _ := os.MkdirTemp("", "imposm_test")
	defer os.RemoveAll(cacheDir)

	cache, err := newRefIndex(cacheDir, &globalCacheOptions.CoordsIndex, openOptions{createIfMissing: true})
	if err != nil {
		b.Fatal()
	}
	defer cache.Close()

	b.StartTimer()
	for i := 0; i < b.N; i++ {
		for w := range 5 {
			for n := range 200 {
				if err := cache.addRefs([]int64{int64(n)}, int64(w)); err != nil {
					b.Fatal(err)
				}
			}
		}
		cache.Flush()
	}

}

func BenchmarkAddFromWayExistingRefs(b *testing.B) {
	index, err := newCoordsRefIndex(b.TempDir(), openOptions{createIfMissing: true})
	if err != nil {
		b.Fatal(err)
	}
	defer index.Close()

	// Rebuilding a relation revisits the refs of its unchanged member ways.
	// Interleave eight nodes from each of 64 bunches.
	way := osm.Way{Element: osm.Element{ID: 42}, Refs: make([]int64, 512)}
	for i := range way.Refs {
		way.Refs[i] = int64((1+i%64)*64 + i/64)
	}
	index.AddFromWay(&way)
	b.ReportAllocs()
	for b.Loop() {
		index.AddFromWay(&way)
	}
}

func TestMergeIDRefs(t *testing.T) {
	bunch := []element.IDRefs{}

	bunch = mergeBunch(bunch, []element.IDRefs{{ID: 50, Refs: []int64{1}}})
	if b := bunch[0]; b.ID != 50 || b.Refs[0] != 1 {
		t.Fatal(bunch)
	}

	// before
	bunch = mergeBunch(bunch, []element.IDRefs{{ID: 40, Refs: []int64{3}}})
	if b := bunch[0]; b.ID != 40 || b.Refs[0] != 3 {
		t.Fatal(bunch)
	}

	// after
	bunch = mergeBunch(bunch, []element.IDRefs{{ID: 70, Refs: []int64{4}}})
	if b := bunch[2]; b.ID != 70 || b.Refs[0] != 4 {
		t.Fatal(bunch)
	}

	// in between
	bunch = mergeBunch(bunch, []element.IDRefs{{ID: 60, Refs: []int64{5}}})
	if b := bunch[2]; b.ID != 60 || b.Refs[0] != 5 {
		t.Fatal(bunch)
	}

	// same (50:1 already inserted)
	bunch = mergeBunch(bunch, []element.IDRefs{{ID: 50, Refs: []int64{0, 5}}})
	if b := bunch[1]; b.ID != 50 || len(b.Refs) != 3 ||
		b.Refs[0] != 0 || b.Refs[1] != 1 || b.Refs[2] != 5 {
		t.Fatal(bunch)
	}

	if len(bunch) != 4 {
		t.Fatal(bunch)
	}

	// remove multiple
	bunch = mergeBunch(bunch, []element.IDRefs{{ID: 40, Refs: []int64{}}, {ID: 60, Refs: []int64{}}})
	if bunch[0].ID != 50 || bunch[1].ID != 70 || len(bunch) != 2 {
		t.Fatal(bunch)
	}

	// add multiple
	bunch = mergeBunch(bunch, []element.IDRefs{{ID: 40, Refs: []int64{1}}, {ID: 60, Refs: []int64{1}}, {ID: 80, Refs: []int64{1}}})
	if len(bunch) != 5 || bunch[0].ID != 40 ||
		bunch[2].ID != 60 || bunch[4].ID != 80 {
		t.Fatal(bunch)
	}

}

func TestIDRefBunches(t *testing.T) {
	bunches := make(idRefBunches)
	var buffers bunchBuffers
	bunches.add(1, 100, 999, &buffers)

	if r := bunches[1].idRefs[0]; r.ID != 100 || r.Refs[0] != 999 {
		t.Fatal(bunches)
	}

	// before
	bunches.add(1, 99, 888, &buffers)
	if r := bunches[1].idRefs[0]; r.ID != 99 || r.Refs[0] != 888 {
		t.Fatal(bunches)
	}

	// after
	bunches.add(1, 102, 777, &buffers)
	if r := bunches[1].idRefs[2]; r.ID != 102 || r.Refs[0] != 777 {
		t.Fatal(bunches)
	}

	// in between
	bunches.add(1, 101, 666, &buffers)
	if r := bunches[1].idRefs[2]; r.ID != 101 || r.Refs[0] != 666 {
		t.Fatal(bunches)
	}

	// same id
	bunches.add(1, 100, 998, &buffers)
	if r := bunches[1].idRefs[1]; r.ID != 100 || r.Refs[0] != 998 || r.Refs[1] != 999 {
		t.Fatal(bunches)
	}

	// duplicate with same id and same ref
	bunches.add(1, 100, 998, &buffers)
	if r := bunches[1].idRefs[1]; r.ID != 100 || r.Refs[0] != 998 || r.Refs[1] != 999 {
		t.Fatal(bunches)
	}

	if len(bunches) != 1 {
		t.Fatal(bunches)
	}
	if bunches[1].id != 1 {
		t.Fatal(bunches)
	}
	if len(bunches[1].idRefs) != 4 {
		t.Fatal(bunches)
	}
}

func TestRefIndexDeleteAndReopen(t *testing.T) {
	index := NewDiffCache(t.TempDir())
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	check(index.Open())
	defer index.Close()
	stores := func() []*bunchRefCache {
		return []*bunchRefCache{index.Coords.bunchRefCache, index.CoordsRel.bunchRefCache, index.Ways.bunchRefCache}
	}
	ids := []int64{math.MinInt64, -1, 0, 1000, 1001, math.MaxInt64}
	index.StartLinearImport(nil)
	for _, store := range stores() {
		check(store.addRefs(slices.Clone(ids), math.MinInt64))
	}
	check(index.Close())
	check(index.OpenExisting())
	for _, store := range stores() {
		check(store.addRefs(slices.Clone(ids), math.MaxInt64))
		for _, id := range ids {
			if got := store.mustGetRefs(t, id); !slices.Equal(got, []int64{math.MinInt64, math.MaxInt64}) {
				t.Fatalf("%s[%d] = %v", store.path, id, got)
			}
			check(store.DeleteRef(id, math.MinInt64))
		}
		// 1000 and 1001 share a key. Removing the first must preserve its neighbor.
		check(store.DeleteRef(1000, math.MaxInt64))
		check(store.DeleteRef(1000, math.MaxInt64))
		if got := store.mustGetRefs(t, 1000); got != nil {
			t.Fatalf("deleted row: %v", got)
		}
		if got := store.mustGetRefs(t, 1001); !slices.Equal(got, []int64{math.MaxInt64}) {
			t.Fatal(got)
		}
		for i, id := range ids {
			if i%2 == 0 {
				check(store.Delete(id))
			} else {
				check(store.DeleteRef(id, math.MaxInt64))
			}
		}
	}
	check(index.Close())
	check(index.OpenExisting())
	for _, store := range stores() {
		for _, id := range ids {
			value, err := store.get(idToKeyBuf(binary.RefBunchID(id)))
			check(err)
			if value != nil {
				t.Fatalf("%s: empty bunch still stored for %d: %x", store.path, id, value)
			}
		}
		check(store.addRefs([]int64{1000}, 100))
		if got := store.mustGetRefs(t, 1000); !slices.Equal(got, []int64{100}) {
			t.Fatal(got)
		}
	}
}

func TestRefIndexRejectsOldFormat(t *testing.T) {
	// Both Open and OpenExisting must refuse to mix old and new values.
	for _, key := range [][]byte{idToKeyBuf(0), []byte("format")} {
		path := filepath.Join(t.TempDir(), "coords_index")
		old := cache{options: &globalCacheOptions.CoordsIndex}
		if err := old.open(path, openOptions{createIfMissing: true}); err != nil {
			t.Fatal(err)
		}
		if err := old.put(key, []byte{1, 0, 1, 2}); err != nil {
			t.Fatal(err)
		}
		old.Close()
		for _, create := range []bool{false, true} {
			idx, err := newCoordsRefIndex(path, openOptions{createIfMissing: create})
			if err == nil {
				idx.Close()
				t.Fatal("accepted old or unknown reverse-index format")
			}
			if !strings.Contains(err.Error(), path) || !strings.Contains(err.Error(), "rebuild") {
				t.Fatal(err)
			}
		}
	}
}

func TestCompactDiffCache(t *testing.T) {
	dir := t.TempDir()
	if err := CompactDiffCache(dir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("compacting missing indexes: %v", err)
	}
	c := NewDiffCache(dir)
	if err := c.Open(); err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	indexes := func() []*bunchRefCache {
		return []*bunchRefCache{c.Coords.bunchRefCache, c.CoordsRel.bunchRefCache, c.Ways.bunchRefCache}
	}
	var parents []int64
	for parent := range int64(128) {
		parents = append(parents, parent)
		for _, index := range indexes() {
			// Each addition replaces the previous version of the same bunch.
			if err := index.addRefs([]int64{1000, 1001}, parent); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	// An ordinary reopen recovers the import logs into sorted tables.
	if err := c.OpenExisting(); err != nil {
		t.Fatal(err)
	}
	fullRange := []levigo.Range{{Start: []byte{0}, Limit: []byte{0xff}}}
	var before []uint64
	for _, index := range indexes() {
		before = append(before, index.db.GetApproximateSizes(fullRange)[0])
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	if err := CompactDiffCache(dir); err != nil {
		t.Fatal(err)
	}
	if err := c.OpenExisting(); err != nil {
		t.Fatal(err)
	}
	for i, index := range indexes() {
		if after := index.db.GetApproximateSizes(fullRange)[0]; after == 0 || after >= before[i] {
			t.Errorf("%s: table size before %d, after %d", index.path, before[i], after)
		}
		for _, id := range []int64{1000, 1001} {
			if got := index.mustGetRefs(t, id); !slices.Equal(got, parents) {
				t.Errorf("%s[%d]: got %v, want %v", index.path, id, got, parents)
			}
		}
	}
}
