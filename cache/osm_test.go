package cache

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/jmhodges/levigo"
	osm "github.com/omniscale/go-osm/v3"
	"github.com/omniscale/imposm3/cache/binary"
	"github.com/omniscale/imposm3/element"
)

func TestUpdateLegacyCache(t *testing.T) {
	dir := t.TempDir()
	c, idx := NewOSMCache(dir), NewDiffCache(dir)
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	check(c.Open())
	check(idx.Open())

	// Use the original count/delta ID header and the older way ref encoding.
	const coordBase int64 = 992
	coords := make([]binary.CoordEntry, 32)
	for i := range coords {
		coords[i] = binary.CoordEntry{ID: coordBase + int64(i), Coord: osm.Coord{X: 9, Y: 20}}
	}
	check(c.Coords.put(idToKeyBuf(coordBase/32), binary.MarshalDeltaNodes(coords, nil)))
	const indexBase int64 = 960
	refs := make([]element.IDRefs, 64)
	for i := range refs {
		refs[i] = element.IDRefs{ID: indexBase + int64(i), Refs: []int64{10, 20}}
	}
	var encoder binary.RefBunchEncoder
	bunchID := binary.RefBunchID(indexBase)
	check(idx.Coords.put(idToKeyBuf(bunchID), encoder.Marshal(bunchID, refs, nil)))
	legacyWay, err := hex.DecodeString("120de80702ffffffffffffffffff01")
	check(err)
	for _, id := range []int64{10, 20} {
		check(c.Ways.put(idToKeyBuf(id), legacyWay))
	}
	check(c.Close())
	check(idx.Close())

	check(c.OpenExisting())
	check(idx.OpenExisting())
	way, err := c.Ways.GetWay(10)
	check(err)
	check(c.Coords.FillWay(way))
	if !slices.Equal(way.Refs, []int64{1000, 1002, 1001}) || len(way.Coords) != 3 {
		t.Fatal(way)
	}
	way.Refs = append(way.Refs, 1000)
	check(c.Ways.PutWay(way))
	n := mknode(1000)
	n.X = 13
	check(c.Coords.PutCoords([]osm.Node{n}))
	check(c.Coords.DeleteCoord(coordBase))
	check(idx.Coords.SetLinearImport(true))
	check(idx.Coords.AddFromWay(&osm.Way{Element: osm.Element{ID: 30}, Refs: way.Refs}))
	check(idx.Coords.SetLinearImport(false))
	check(idx.Coords.DeleteRef(1002, 20))
	check(c.Close())
	check(idx.Close())

	check(c.OpenExisting())
	defer c.Close()
	check(idx.OpenExisting())
	defer idx.Close()
	updated, err := c.Ways.GetWay(10)
	check(err)
	check(c.Coords.FillWay(updated))
	if !slices.Equal(updated.Refs, []int64{1000, 1002, 1001, 1000}) || math.Abs(updated.Coords[3].X-13) > 1e-6 {
		t.Fatal(updated)
	}
	if _, err = c.Coords.GetCoord(coordBase); !errors.Is(err, ErrNotFound) {
		t.Fatalf("deleted coordinate: %v", err)
	}
	if got := idx.Coords.mustGetRefs(t, 1002); !slices.Equal(got, []int64{10, 30}) {
		t.Fatalf("updated index: %v", got)
	}
	if got := idx.Coords.mustGetRefs(t, 1001); !slices.Equal(got, []int64{10, 20, 30}) {
		t.Fatalf("merged index: %v", got)
	}
	raw, err := c.Ways.get(idToKeyBuf(20))
	check(err)
	if !bytes.Equal(raw, legacyWay) {
		t.Fatal("untouched legacy way was rewritten")
	}
	raw, err = c.Coords.get(idToKeyBuf(coordBase / 32))
	check(err)
	if len(raw) <= 1 || raw[0] != 0 {
		t.Fatal("expected upgraded coordinate bunch")
	}
}

func TestCoordinateCacheFormat(t *testing.T) {
	for _, store := range []string{"coords", "nodes"} {
		for _, version := range []string{"unmarked", "unknown"} {
			t.Run(store+"/"+version, func(t *testing.T) {
				c := NewOSMCache(t.TempDir())
				if err := c.Open(); err != nil {
					t.Fatal(err)
				}
				defer c.Close()
				db := &c.Coords.cache
				if store == "nodes" {
					db = &c.Nodes.cache
				}
				key := []byte("format")
				if got, err := db.get(key); err != nil || string(got) != "coordinates-v1" {
					t.Fatalf("format = %q, error %v", got, err)
				}
				if version == "unmarked" {
					if err := db.put(idToKeyBuf(0), []byte{1}); err != nil {
						t.Fatal(err)
					}
					if err := db.delete(key); err != nil {
						t.Fatal(err)
					}
				} else if err := db.put(key, []byte(version)); err != nil {
					t.Fatal(err)
				}
				if err := c.Close(); err != nil {
					t.Fatal(err)
				}
				for _, open := range []func() error{c.OpenExisting, c.Open} {
					err := open()
					if err == nil || !strings.Contains(err.Error(), db.path) || !strings.Contains(err.Error(), "-read") {
						t.Fatalf("opening %s %s cache: %v", version, store, err)
					}
				}
			})
		}
	}
}

func TestCacheSnappy(t *testing.T) {
	key := []byte("record")
	value := bytes.Repeat([]byte("compressible cache data"), 4096)
	wo := levigo.NewWriteOptions()
	defer wo.Close()
	compressed := func(db *levigo.DB) bool {
		t.Helper()
		if err := db.Put(wo, key, value); err != nil {
			t.Fatal(err)
		}
		db.CompactRange(levigo.Range{})
		size := db.GetApproximateSizes([]levigo.Range{{Start: []byte("a"), Limit: []byte("z")}})[0]
		if size == 0 {
			t.Fatal("missing compacted table")
		}
		return size < uint64(len(value)/2)
	}
	// Seed coords with a compressed block. Source builds can link LevelDB
	// without Snappy, so check whether the native library compressed the block.
	dir := t.TempDir()
	opts := levigo.NewOptions()
	opts.SetCreateIfMissing(true)
	opts.SetCompression(levigo.SnappyCompression)
	reference, err := levigo.Open(filepath.Join(dir, "coords"), opts)
	opts.Close()
	if err != nil {
		t.Fatal(err)
	}
	nativeSnappy := compressed(reference)
	if err := reference.Put(wo, []byte(formatKey), []byte(coordinateFormat)); err != nil {
		t.Fatal(err)
	}
	reference.Close()

	for _, snappy := range []bool{false, true} {
		osmCache, diffCache := NewOSMCache(dir), NewDiffCache(dir)
		stores := func() []*cache {
			return []*cache{
				&osmCache.Coords.cache, &osmCache.Nodes.cache, &osmCache.Ways.cache, &osmCache.Relations.cache,
				&diffCache.Coords.cache, &diffCache.CoordsRel.cache, &diffCache.Ways.cache,
			}
		}
		osmCache.Snappy = snappy
		if err := osmCache.Open(); err != nil {
			t.Fatal(err)
		}
		if err := diffCache.Open(); err != nil {
			t.Fatal(err)
		}
		if got, err := osmCache.Coords.get(key); err != nil || !bytes.Equal(got, value) {
			t.Fatalf("reading existing coords block: match %t, error %v", bytes.Equal(got, value), err)
		}
		for _, s := range stores() {
			elementStore := s == &osmCache.Nodes.cache || s == &osmCache.Ways.cache || s == &osmCache.Relations.cache
			want := snappy && nativeSnappy && elementStore
			if got := compressed(s.db); got != want {
				t.Errorf("%s: compressed = %t with Snappy setting %t", s.path, got, snappy)
			}
		}
		if err := errors.Join(osmCache.Close(), diffCache.Close()); err != nil {
			t.Fatal(err)
		}
		osmCache.Snappy = !snappy
		if err := osmCache.OpenExisting(); err != nil {
			t.Fatal(err)
		}
		if err := diffCache.OpenExisting(); err != nil {
			t.Fatal(err)
		}
		for _, s := range stores() {
			got, err := s.get(key)
			if err != nil || !bytes.Equal(got, value) {
				t.Errorf("%s: reading after changing compression: match %t, error %v", s.path, bytes.Equal(got, value), err)
			}
		}
		if err := errors.Join(osmCache.Close(), diffCache.Close()); err != nil {
			t.Fatal(err)
		}
	}
}

func TestOpenExistingCache(t *testing.T) {
	dir := t.TempDir()
	osmCache := NewOSMCache(dir)
	diffCache := NewDiffCache(dir)
	for _, c := range []struct {
		stores       []string
		open         func() error
		openExisting func() error
		close        func() error
	}{
		{[]string{"coords", "nodes", "ways", "relations"}, osmCache.Open, osmCache.OpenExisting, osmCache.Close},
		{[]string{"coords_index", "coords_rel_index", "ways_index"}, diffCache.Open, diffCache.OpenExisting, diffCache.Close},
	} {
		if err := c.open(); err != nil {
			t.Fatal(err)
		}
		c.close()
		for _, store := range c.stores {
			t.Run(store, func(t *testing.T) {
				path := filepath.Join(dir, store)
				if err := os.Rename(path, path+".saved"); err != nil {
					t.Fatal(err)
				}
				if err := c.openExisting(); !errors.Is(err, os.ErrNotExist) || !strings.HasPrefix(err.Error(), "missing cache "+path+":") {
					t.Fatalf("opening cache without %s: %v", store, err)
				}
				if _, err := os.Stat(path); !os.IsNotExist(err) {
					t.Fatalf("missing store recreated: stat %s: %v", path, err)
				}
				// A directory with a CURRENT file can still be an unreadable database.
				if err := os.Mkdir(path, 0755); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(filepath.Join(path, "CURRENT"), []byte("MANIFEST-missing\n"), 0644); err != nil {
					t.Fatal(err)
				}
				if err := c.openExisting(); err == nil || !strings.Contains(err.Error(), path) {
					t.Fatalf("opening corrupt store %s: %v", store, err)
				}
				if err := os.RemoveAll(path); err != nil {
					t.Fatal(err)
				}
				if err := os.Rename(path+".saved", path); err != nil {
					t.Fatal(err)
				}
				if err := c.openExisting(); err != nil {
					t.Fatalf("reopening restored cache: %v", err)
				}
				c.close()
			})
		}
	}
}

func TestCreateCache(t *testing.T) {
	cacheDir, _ := os.MkdirTemp("", "imposm_test")
	defer os.RemoveAll(cacheDir)

	cache, err := newNodesCache(cacheDir, openOptions{createIfMissing: true})
	if err != nil {
		t.Fatal()
	}
	defer cache.Close()

	if stat, err := os.Stat(cacheDir); err != nil || !stat.IsDir() {
		t.Error("cache dir not created")
	}
}

func TestReadWriteNode(t *testing.T) {
	cacheDir, _ := os.MkdirTemp("", "imposm_test")
	defer os.RemoveAll(cacheDir)

	cache, err := newNodesCache(cacheDir, openOptions{createIfMissing: true})
	if err != nil {
		t.Fatal()
	}
	node := &osm.Node{
		Element: osm.Element{
			ID:   1234,
			Tags: osm.Tags{"foo": "bar"}},
	}
	cache.PutNode(node)
	cache.Close()

	cache, err = newNodesCache(cacheDir, openOptions{createIfMissing: true})
	if err != nil {
		t.Fatal()
	}
	defer cache.Close()

	data, _ := cache.GetNode(1234)
	if data.ID != 1234 || data.Tags["foo"] != "bar" {
		t.Errorf("unexpected result of GetNode: %v", data)
	}

	data, _ = cache.GetNode(99)
	if data != nil {
		t.Error("missing node not nil")
	}

}

func TestReadWriteWay(t *testing.T) {
	cacheDir, _ := os.MkdirTemp("", "imposm_test")
	defer os.RemoveAll(cacheDir)

	cache, err := newWaysCache(cacheDir, openOptions{createIfMissing: true})
	if err != nil {
		t.Fatal()
	}
	way := &osm.Way{
		Element: osm.Element{
			ID:   1234,
			Tags: osm.Tags{"foo": "bar"}},
		Refs: []int64{942374923, 23948234},
	}
	cache.PutWay(way)
	cache.Close()

	cache, err = newWaysCache(cacheDir, openOptions{createIfMissing: true})
	if err != nil {
		t.Fatal()
	}
	defer cache.Close()

	data, _ := cache.GetWay(1234)

	if data.ID != 1234 || data.Tags["foo"] != "bar" {
		t.Errorf("unexpected result of GetWay: %#v", data)
	}
	if len(data.Refs) != 2 ||
		data.Refs[0] != 942374923 ||
		data.Refs[1] != 23948234 {
		t.Errorf("unexpected result of GetWay: %#v", data)
	}
}

func TestReadMissingWay(t *testing.T) {
	cacheDir, _ := os.MkdirTemp("", "imposm_test")
	defer os.RemoveAll(cacheDir)

	cache, err := newWaysCache(cacheDir, openOptions{createIfMissing: true})
	if err != nil {
		t.Fatal()
	}
	defer cache.Close()

	data, _ := cache.GetWay(1234)

	if data != nil {
		t.Errorf("missing way did not return nil")
	}
}

func BenchmarkWriteWay(b *testing.B) {
	b.StopTimer()
	cacheDir, _ := os.MkdirTemp("", "imposm_test")
	defer os.RemoveAll(cacheDir)

	cache, err := newWaysCache(cacheDir, openOptions{createIfMissing: true})
	if err != nil {
		b.Fatal()
	}
	defer cache.Close()

	b.StartTimer()
	way := &osm.Way{
		Element: osm.Element{Tags: osm.Tags{"foo": "bar"}},
		Refs:    []int64{942374923, 23948234},
	}
	for i := 0; i < b.N; i++ {
		way.ID = int64(i)
		cache.PutWay(way)
	}
}

func BenchmarkReadWay(b *testing.B) {
	b.StopTimer()
	cacheDir, _ := os.MkdirTemp("", "imposm_test")
	defer os.RemoveAll(cacheDir)

	cache, err := newWaysCache(cacheDir, openOptions{createIfMissing: true})
	if err != nil {
		b.Fatal()
	}
	defer cache.Close()

	way := &osm.Way{}
	for i := 0; i < b.N; i++ {
		way.ID = int64(i)
		cache.PutWay(way)
	}

	b.StartTimer()
	for i := int64(0); i < int64(b.N); i++ {
		if coord, err := cache.GetWay(i); err != nil || coord.ID != i {
			b.Fail()
		}
	}

}

func TestIDs(t *testing.T) {
	for range 10000 {
		id := rand.Int63()
		if idFromKeyBuf(idToKeyBuf(id)) != id {
			t.Fatal()
		}
	}

	// check that id buffers are in lexical order
	var id = int64(0)
	var prevKey string
	for range 100 {
		id += rand.Int63n(1e12)
		buf := idToKeyBuf(id)
		if prevKey > string(buf) {
			t.Fatal()
		}
		prevKey = string(buf)
	}

}

func TestNodeIteratorSkipsOnlyFormatKey(t *testing.T) {
	nodes, err := newNodesCache(t.TempDir(), openOptions{createIfMissing: true})
	if err != nil {
		t.Fatal(err)
	}
	defer nodes.Close()
	// The format key sorts between these two IDs.
	ids := []int64{42, math.MaxInt64}
	for _, id := range ids {
		n := mknode(id)
		n.Tags = osm.Tags{"place": "city"}
		if err := nodes.PutNode(&n); err != nil {
			t.Fatal(err)
		}
	}
	var got []int64
	for node := range nodes.Iter() {
		got = append(got, node.ID)
	}
	if !slices.Equal(got, ids) {
		t.Fatalf("node IDs = %v, want %v", got, ids)
	}
	if err := nodes.put([]byte("broken"), []byte{1}); err != nil {
		t.Fatal(err)
	}
	ctx, fail := context.WithCancelCause(t.Context())
	defer fail(nil)
	for range nodes.IterContext(ctx, fail) {
	}
	if err := context.Cause(ctx); err == nil || !strings.Contains(err.Error(), "invalid element key") {
		t.Fatalf("iterator error = %v", err)
	}
}

func TestIterReportsCorruptElement(t *testing.T) {
	path := filepath.Join(t.TempDir(), "ways")
	ways, err := newWaysCache(path, openOptions{createIfMissing: true})
	if err != nil {
		t.Fatal(err)
	}
	defer ways.Close()
	if err := ways.put(idToKeyBuf(42), []byte{0xff}); err != nil {
		t.Fatal(err)
	}

	ctx, fail := context.WithCancelCause(t.Context())
	defer fail(nil)
	for w := range ways.IterContext(ctx, fail) {
		t.Fatalf("decoded corrupt way %v", w.ID)
	}
	if err := context.Cause(ctx); err == nil || !strings.Contains(err.Error(), path+" element 42") {
		t.Fatalf("iterator error = %v", err)
	}
	if _, err := ways.GetWay(42); err == nil || !strings.Contains(err.Error(), path) {
		t.Fatalf("GetWay error = %v", err)
	}
}

func TestReverseIndexReportsCorruptBunch(t *testing.T) {
	path := filepath.Join(t.TempDir(), "coords_index")
	idx, err := newCoordsRefIndex(path, openOptions{createIfMissing: true})
	if err != nil {
		t.Fatal(err)
	}
	defer idx.Close()
	if err := idx.put(idToKeyBuf(binary.RefBunchID(1)), []byte{0xff}); err != nil {
		t.Fatal(err)
	}
	check := func(err error) {
		t.Helper()
		if err == nil || !strings.Contains(err.Error(), path) {
			t.Fatalf("expected index error for %s, got %v", path, err)
		}
	}
	_, err = idx.GetRefs(1)
	check(err)
	way := &osm.Way{Element: osm.Element{ID: 2}, Refs: []int64{1}}
	check(idx.AddFromWay(way))
	check(idx.DeleteRef(1, 2))
	if err := idx.SetLinearImport(true); err != nil {
		t.Fatal(err)
	}
	if err := idx.AddFromWay(way); err != nil {
		t.Fatal(err)
	}
	check(idx.Flush())
}
