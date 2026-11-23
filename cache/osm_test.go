package cache

import (
	"context"
	"errors"
	"math/rand"
	"os"
	"path/filepath"
	"strings"
	"testing"

	osm "github.com/omniscale/go-osm/v2"
)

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

	cache, err := newNodesCache(cacheDir, true)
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

	cache, err := newNodesCache(cacheDir, true)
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

	cache, err = newNodesCache(cacheDir, true)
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

	cache, err := newWaysCache(cacheDir, true)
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

	cache, err = newWaysCache(cacheDir, true)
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

	cache, err := newWaysCache(cacheDir, true)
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

	cache, err := newWaysCache(cacheDir, true)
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

	cache, err := newWaysCache(cacheDir, true)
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

func TestIterReportsCorruptElement(t *testing.T) {
	path := filepath.Join(t.TempDir(), "ways")
	ways, err := newWaysCache(path, true)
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
	idx, err := newCoordsRefIndex(path, true)
	if err != nil {
		t.Fatal(err)
	}
	defer idx.Close()
	if err := idx.put(idToKeyBuf(idx.getBunchID(1)), []byte{0xff}); err != nil {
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
	way := &osm.Way{Element: osm.Element{ID: 2}, Nodes: []osm.Node{{Element: osm.Element{ID: 1}}}}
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
