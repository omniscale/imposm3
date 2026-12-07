package cache

import (
	"math"
	"math/rand"
	"os"
	"runtime"
	"sort"
	"sync"
	"testing"

	osm "github.com/omniscale/go-osm/v3"
)

func mknode(id int64) osm.Node {
	return osm.Node{
		Element: osm.Element{
			ID: id,
		},
		Coord: osm.Coord{X: 8, Y: 10},
	}
}

func TestRemoveSkippedNodes(t *testing.T) {
	nodes := []osm.Node{
		mknode(0),
		mknode(1),
		mknode(-1),
		mknode(2),
		mknode(-1),
	}
	nodes = removeSkippedNodes(nodes)
	if l := len(nodes); l != 3 {
		t.Fatal(nodes)
	}
	if nodes[0].ID != 0 || nodes[1].ID != 1 || nodes[2].ID != 2 {
		t.Fatal(nodes)
	}

	nodes = []osm.Node{
		mknode(-1),
		mknode(-1),
	}
	nodes = removeSkippedNodes(nodes)
	if l := len(nodes); l != 0 {
		t.Fatal(nodes)
	}

	nodes = []osm.Node{
		mknode(-1),
		mknode(1),
		mknode(-1),
		mknode(-1),
		mknode(-1),
		mknode(2),
	}
	nodes = removeSkippedNodes(nodes)
	if l := len(nodes); l != 2 {
		t.Fatal(nodes)
	}
	if nodes[0].ID != 1 || nodes[1].ID != 2 {
		t.Fatal(nodes)
	}
}

func TestReadWriteDeltaCoords(t *testing.T) {
	checkReadWriteDeltaCoords(t, false)
}

func TestReadWriteDeltaCoordsLinearImport(t *testing.T) {
	checkReadWriteDeltaCoords(t, true)
}

func TestReadOnlyDeltaCoords(t *testing.T) {
	t.Run("below shard count", func(t *testing.T) { checkReadOnlyDeltaCoords(t, 32, 3, 3) })
	t.Run("minimum shard count", func(t *testing.T) { checkReadOnlyDeltaCoords(t, 6, 19, 16) })
	t.Run("two shards per worker", func(t *testing.T) { checkReadOnlyDeltaCoords(t, 10, 31, 20) })
	t.Run("32 workers", func(t *testing.T) { checkReadOnlyDeltaCoords(t, 32, 64, 64) })
}

func checkReadOnlyDeltaCoords(t *testing.T, procs, capacity, wantShards int) {
	previous := runtime.GOMAXPROCS(procs)
	defer runtime.GOMAXPROCS(previous)

	cache, err := newDeltaCoordsCache(t.TempDir(), openOptions{createIfMissing: true})
	if err != nil {
		t.Fatal(err)
	}
	defer cache.Close()
	cache.capacity = capacity
	cache.initShards(1)
	cache.bunchSize = 4
	refs := make([]int64, 64)
	for i := range refs {
		refs[i] = int64(i) * cache.bunchSize
		node := mknode(refs[i])
		node.X = float64(i)
		if err := cache.PutCoords([]osm.Node{node}); err != nil {
			t.Fatal(err)
		}
	}
	if cached := len(cache.shards[0].table); cached != capacity {
		t.Fatalf("cached %d writable bunches before flush, want %d", cached, capacity)
	}
	if err := cache.SetReadOnly(true); err != nil {
		t.Fatal(err)
	}
	node, err := cache.GetCoord(refs[0])
	if err != nil {
		t.Fatal(err)
	}
	node.X = -1 // A caller can reproject its copy before FillWay reads the same coordinate.

	var wg sync.WaitGroup
	for range 6 {
		wg.Go(func() {
			way := osm.Way{Refs: refs}
			if err := cache.FillWay(&way); err != nil {
				t.Error(err)
				return
			}
			if len(way.Coords) != len(refs) {
				t.Errorf("got %d coordinates, want %d", len(way.Coords), len(refs))
				return
			}
			for i, coord := range way.Coords {
				node, err := cache.GetCoord(refs[i])
				if err != nil || node.Coord != coord {
					t.Errorf("GetCoord(%d) = %v, %v; FillWay returned %v", refs[i], node, err, coord)
					return
				}
				if math.Abs(coord.X-float64(i)) > 1e-7 || math.Abs(coord.Y-10) > 1e-7 {
					t.Errorf("ref %d: unexpected coordinate %v", refs[i], coord)
					return
				}
			}
		})
	}
	wg.Wait()
	if len(cache.shards) != wantShards {
		t.Fatalf("got %d read-only shards, want %d", len(cache.shards), wantShards)
	}
	var cached int
	for i := range cache.shards {
		shard := &cache.shards[i]
		if len(shard.table) != shard.capacity {
			t.Errorf("shard %d contains %d bunches, want %d", i, len(shard.table), shard.capacity)
		}
		for _, bunch := range shard.table {
			if cap(bunch.coords) != len(bunch.coords) {
				t.Fatalf("read-only bunch has capacity %d for %d coordinates", cap(bunch.coords), len(bunch.coords))
			}
		}
		cached += len(shard.table)
	}
	if cached != cache.capacity {
		t.Errorf("cached %d bunches, want %d", cached, cache.capacity)
	}
	if _, err := cache.GetCoord(1); err != ErrNotFound {
		t.Fatalf("missing coordinate: got %v, want ErrNotFound", err)
	}
	way := osm.Way{Refs: []int64{refs[0], 1, refs[1]}}
	if err := cache.FillWay(&way); err != ErrNotFound {
		t.Fatalf("partial way: got %v, want ErrNotFound", err)
	}
	if len(way.Coords) != 1 || math.Abs(way.Coords[0].X) > 1e-7 || math.Abs(way.Coords[0].Y-10) > 1e-7 {
		t.Fatalf("unexpected resolved prefix: %v", way.Coords)
	}
	if err := cache.SetReadOnly(false); err != nil {
		t.Fatal(err)
	}
	if len(cache.shards) != 1 {
		t.Fatalf("got %d writable shards, want 1", len(cache.shards))
	}
	insertAndCheck(t, cache, 1, 50, 51)
	insertAndCheck(t, cache, refs[0], 10, 11)
}

func TestReadOnlyBunchBufferReuse(t *testing.T) {
	c, err := newDeltaCoordsCache(t.TempDir(), openOptions{createIfMissing: true})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	c.capacity = 1
	c.bunchSize = 4
	c.initShards(1)
	for _, id := range []int64{0, 1, 2, 3, 4, 8, 9, 10} {
		node := mknode(id)
		node.X = float64(id)
		node.Y = float64(id) + 1
		if err := c.PutCoords([]osm.Node{node}); err != nil {
			t.Fatal(err)
		}
	}
	if err := c.SetReadOnly(true); err != nil {
		t.Fatal(err)
	}
	first, err := c.getBunch(0)
	if err != nil {
		t.Fatal(err)
	}
	start := &first.coords[0]
	first.Unlock()
	retained, err := c.GetCoord(1)
	if err != nil {
		t.Fatal(err)
	}
	way := osm.Way{Refs: []int64{2, 3}}
	if err := c.FillWay(&way); err != nil {
		t.Fatal(err)
	}
	for _, tt := range []struct {
		id   int64
		size int
	}{{1, 1}, {3, 0}, {2, 3}} {
		b, err := c.getBunch(tt.id)
		if err != nil {
			t.Fatal(err)
		}
		size := len(b.coords)
		same := cap(b.coords) == 4 && &b.coords[:1][0] == start
		b.Unlock()
		if !same || size != tt.size {
			t.Fatalf("bunch %d: reused = %t, size = %d, want reuse with size %d", tt.id, same, size, tt.size)
		}
	}
	if math.Abs(retained.X-1) > 1e-7 || math.Abs(way.Coords[0].X-2) > 1e-7 {
		t.Fatalf("retained result corrupted: %v %v", retained, way.Coords)
	}
}

func TestLinearImportCoordsAcrossSlices(t *testing.T) {
	cache, err := newDeltaCoordsCache(t.TempDir(), openOptions{createIfMissing: true})
	if err != nil {
		t.Fatal(err)
	}
	defer cache.Close()
	cache.bunchSize = 4
	cache.SetLinearImport(true)

	nodes := make([]osm.Node, 40)
	for i := range nodes {
		nodes[i] = mknode(int64(i))
		nodes[i].X = float64(i)
		nodes[i].Y = -float64(i)
	}
	// Each slice has several complete bunches. Both contribute to IDs 16–19.
	for _, part := range [][]osm.Node{nodes[18:], nodes[:18]} {
		if err := cache.PutCoords(part); err != nil {
			t.Fatal(err)
		}
	}
	if err := cache.Flush(); err != nil {
		t.Fatal(err)
	}
	for _, want := range nodes {
		got, err := cache.GetCoord(want.ID)
		if err != nil {
			t.Fatalf("node %d: %v", want.ID, err)
		}
		if math.Abs(got.X-want.X) > 1e-7 || math.Abs(got.Y-want.Y) > 1e-7 {
			t.Fatalf("node %d: got (%f, %f), want (%f, %f)", want.ID, got.X, got.Y, want.X, want.Y)
		}
	}
}

func checkReadWriteDeltaCoords(t *testing.T, withLinearImport bool) {
	cacheDir, _ := os.MkdirTemp("", "imposm_test")
	defer os.RemoveAll(cacheDir)

	cache, err := newDeltaCoordsCache(cacheDir, openOptions{createIfMissing: true})
	if err != nil {
		t.Fatal()
	}

	if withLinearImport {
		cache.SetLinearImport(true)
	}

	// create list with nodes from ID 0->999 in random order
	nodeIDs := rand.Perm(1000)
	nodes := make([]osm.Node, 1000)
	for i := range nodes {
		nodes[i] = mknode(int64(nodeIDs[i]))
	}

	// add nodes in batches of ten
	for i := 0; i <= len(nodes)-10; i = i + 10 {
		// sort each batch as required by PutCoords
		batch := nodes[i : i+10]
		sort.Slice(batch, func(i, j int) bool { return batch[i].ID < batch[j].ID })
		cache.PutCoords(batch)
	}

	if withLinearImport {
		cache.SetLinearImport(false)
	}

	for i := range nodes {
		data, err := cache.GetCoord(int64(i))
		if err == ErrNotFound {
			t.Fatal("missing coord:", i)
		} else if err != nil {
			t.Fatal(err)
		}
		if data.ID != int64(i) {
			t.Errorf("unexpected result of GetNode: %v", data)
		}
	}

	// test overwrite
	insertAndCheck(t, cache, 100, 50, 50)

	// test delete
	_, err = cache.GetCoord(999999)
	if err != ErrNotFound {
		t.Error("found missing node")
	}
	insertAndCheck(t, cache, 999999, 10, 10)
	deleteAndCheck(t, cache, 999999)
}

func insertAndCheck(t *testing.T, cache *DeltaCoordsCache, id int64, lon, lat float64) {
	newNode := mknode(id)
	newNode.X = lon
	newNode.Y = lat

	err := cache.PutCoords([]osm.Node{newNode})
	if err != nil {
		t.Errorf("error during PutCoords for %v: %s", newNode, err)
	}

	result, err := cache.GetCoord(id)
	if err != nil {
		t.Errorf("got error after getting inserted node %d: %s", id, err)
	}
	if result == nil || result.X != lon || result.Y != lat {
		t.Errorf("invalid coords %f, %f != %v", lon, lat, result)
	}
}

func deleteAndCheck(t *testing.T, cache *DeltaCoordsCache, id int64) {
	err := cache.DeleteCoord(id)
	if err != nil {
		t.Errorf("error during DeleteCoord for %d: %s", id, err)
	}

	result, err := cache.GetCoord(id)
	if err != ErrNotFound {
		t.Error("found deleted coord", result)
	}
}

func TestSingleUpdate(t *testing.T) {
	cacheDir, _ := os.MkdirTemp("", "imposm_test")
	defer os.RemoveAll(cacheDir)

	cache, err := newDeltaCoordsCache(cacheDir, openOptions{createIfMissing: true})
	if err != nil {
		t.Fatal()
	}

	// insert and update in empty batch
	insertAndCheck(t, cache, 123, 10, 10)
	insertAndCheck(t, cache, 123, 10, 11)

	// insert and update in same batch
	insertAndCheck(t, cache, 1, 1, 1)
	insertAndCheck(t, cache, 2, 2, 2)
	insertAndCheck(t, cache, 3, 3, 3)
	insertAndCheck(t, cache, 4, 4, 4)
	insertAndCheck(t, cache, 3, 10, 11)
	insertAndCheck(t, cache, 2, 10, 11)
	insertAndCheck(t, cache, 1, 10, 11)
	insertAndCheck(t, cache, 4, 10, 11)
	// repeat after flushing
	cache.Flush()
	insertAndCheck(t, cache, 1, 1, 1)
	insertAndCheck(t, cache, 2, 2, 2)
	insertAndCheck(t, cache, 3, 3, 3)
	insertAndCheck(t, cache, 4, 4, 4)

}

func BenchmarkWriteDeltaCoords(b *testing.B) {
	b.StopTimer()
	cacheDir, _ := os.MkdirTemp("", "imposm_test")
	defer os.RemoveAll(cacheDir)

	cache, err := newDeltaCoordsCache(cacheDir, openOptions{createIfMissing: true})
	if err != nil {
		b.Fatal()
	}
	defer cache.Close()

	nodes := make([]osm.Node, 10000)
	for i := range nodes {
		nodes[i].ID = rand.Int63n(50000)
		nodes[i].X = rand.Float64() - 0.5*360
		nodes[i].Y = rand.Float64() - 0.5*180
	}

	b.StartTimer()
	for i := 0; i < b.N; i++ {
		for _, n := range nodes {
			if err := cache.PutCoords([]osm.Node{n}); err != nil {
				b.Fatal(err)
			}
		}
	}
}

func BenchmarkReadDeltaCoords(b *testing.B) {
	b.StopTimer()
	cacheDir, _ := os.MkdirTemp("", "imposm_test")
	defer os.RemoveAll(cacheDir)

	cache, err := newDeltaCoordsCache(cacheDir, openOptions{createIfMissing: true})
	if err != nil {
		b.Fatal()
	}
	defer cache.Close()

	nodes := make([]osm.Node, 10000)
	for i := range nodes {
		nodes[i].ID = rand.Int63n(50000)
		nodes[i].X = rand.Float64() - 0.5*360
		nodes[i].Y = rand.Float64() - 0.5*180
	}
	for _, n := range nodes {
		if err := cache.PutCoords([]osm.Node{n}); err != nil {
			b.Fatal(err)
		}
	}

	b.StartTimer()
	for i := 0; i < b.N; i++ {
		for n := range 10000 {
			if _, err := cache.GetCoord(int64(n)); err != nil && err != ErrNotFound {
				b.Fatal(err)
			}
		}
	}
}
