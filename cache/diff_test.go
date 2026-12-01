package cache

import (
	"os"
	"slices"
	"sync"
	"testing"

	osm "github.com/omniscale/go-osm/v2"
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

	cache, err := newCoordsRefIndex(cacheDir, true)
	if err != nil {
		t.Fatal()
	}
	defer cache.Close()

	w1 := osm.Way{}
	w1.ID = 100
	w1.Nodes = []osm.Node{
		{Element: osm.Element{ID: 1000}},
		{Element: osm.Element{ID: 1001}},
		{Element: osm.Element{ID: 1002}},
	}
	cache.AddFromWay(&w1)

	w2 := osm.Way{}
	w2.ID = 200
	w2.Nodes = []osm.Node{
		{Element: osm.Element{ID: 1002}},
		{Element: osm.Element{ID: 1003}},
		{Element: osm.Element{ID: 1004}},
	}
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
	index, err := newCoordsRefIndex(t.TempDir(), true)
	if err != nil {
		t.Fatal(err)
	}
	defer index.Close()

	// All ways share the same nodes, so their updates touch the same bunch.
	nodes := make([]osm.Node, 64)
	for i := range nodes {
		nodes[i].ID = int64(64 + i)
	}
	wayIDs := make([]int64, 16)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := range wayIDs {
		wayID := int64(i + 1)
		wayIDs[i] = wayID
		wg.Go(func() {
			<-start
			index.AddFromWay(&osm.Way{Element: osm.Element{ID: wayID}, Nodes: nodes})
		})
	}
	close(start)
	wg.Wait()

	for _, node := range nodes {
		if got := index.mustGetRefs(t, node.ID); !slices.Equal(got, wayIDs) {
			t.Fatalf("node %d: got way refs %v, want %v", node.ID, got, wayIDs)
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
	way := osm.Way{Element: osm.Element{ID: 42}}
	for _, id := range nodeIDs {
		way.Nodes = append(way.Nodes, osm.Node{Element: osm.Element{ID: id}})
	}
	if err := index.Coords.addRefs([]int64{64}, 42); err != nil {
		t.Fatal(err)
	}
	if err := index.Coords.addRefs([]int64{65}, 99); err != nil {
		t.Fatal(err)
	}
	index.Coords.AddFromWay(&way)

	// Looking up node 130 alone would hide any entries carried over from the previous bunch.
	key := idToKeyBuf(index.Coords.getBunchID(130))
	data, err := index.Coords.db.Get(index.Coords.ro, key)
	if err != nil {
		t.Fatal(err)
	}
	if got := binary.UnmarshalIDRefsBunch2(data, nil); len(got) != 1 || got[0].ID != 130 {
		t.Fatalf("bunch for node 130: got %v, want only node 130", got)
	}

	index.Coords.AddFromWay(&way)
	for i, id := range nodeIDs {
		if way.Nodes[i].ID != id {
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
		way := osm.Way{Nodes: make([]osm.Node, numNodes)}
		way.ID = parent
		members := make([]osm.Member, 0, 2*numNodes)
		for i := range way.Nodes {
			id := int64(i + 1)
			way.Nodes[i].ID = id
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
		clear(way.Nodes)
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

	cache, err := newRefIndex(cacheDir, &globalCacheOptions.CoordsIndex, true)
	if err != nil {
		t.Fatal()
	}
	defer cache.Close()
	cache.SetLinearImport(true)

	for w := range 5 {
		for n := range 200 {
			if err := cache.addRefs([]int64{int64(n)}, int64(w)); err != nil {
				t.Fatal(err)
			}
		}
	}

	if err := cache.SetLinearImport(false); err != nil {
		t.Fatal(err)
	}

	for n := range 200 {
		refs := cache.mustGetRefs(t, int64(n))
		if len(refs) != 5 {
			t.Fatal(refs)
		}
	}
}

func BenchmarkWriteDiff(b *testing.B) {
	b.StopTimer()
	cacheDir, _ := os.MkdirTemp("", "imposm_test")
	defer os.RemoveAll(cacheDir)

	cache, err := newRefIndex(cacheDir, &globalCacheOptions.CoordsIndex, true)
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
	index, err := newCoordsRefIndex(b.TempDir(), true)
	if err != nil {
		b.Fatal(err)
	}
	defer index.Close()

	// Rebuilding a relation revisits the refs of its unchanged member ways.
	// Interleave eight nodes from each of 64 bunches.
	way := osm.Way{Element: osm.Element{ID: 42}, Nodes: make([]osm.Node, 512)}
	for i := range way.Nodes {
		way.Nodes[i].ID = int64((1+i%64)*64 + i/64)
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
	bunches.add(1, 100, 999)

	if r := bunches[1].idRefs[0]; r.ID != 100 || r.Refs[0] != 999 {
		t.Fatal(bunches)
	}

	// before
	bunches.add(1, 99, 888)
	if r := bunches[1].idRefs[0]; r.ID != 99 || r.Refs[0] != 888 {
		t.Fatal(bunches)
	}

	// after
	bunches.add(1, 102, 777)
	if r := bunches[1].idRefs[2]; r.ID != 102 || r.Refs[0] != 777 {
		t.Fatal(bunches)
	}

	// in between
	bunches.add(1, 101, 666)
	if r := bunches[1].idRefs[2]; r.ID != 101 || r.Refs[0] != 666 {
		t.Fatal(bunches)
	}

	// same id
	bunches.add(1, 100, 998)
	if r := bunches[1].idRefs[1]; r.ID != 100 || r.Refs[0] != 998 || r.Refs[1] != 999 {
		t.Fatal(bunches)
	}

	// duplicate with same id and same ref
	bunches.add(1, 100, 998)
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
