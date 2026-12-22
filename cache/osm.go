package cache

import (
	"context"
	bin "encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/jmhodges/levigo"
	osm "github.com/omniscale/go-osm/v3"
)

var (
	ErrNotFound = errors.New("not found")
)

const SKIP int64 = -1

type OSMCache struct {
	Snappy    bool // Compress newly written node, way, and relation blocks.
	dir       string
	Coords    *DeltaCoordsCache
	Ways      *WaysCache
	Nodes     *NodesCache
	Relations *RelationsCache
	opened    bool
}

func (c *OSMCache) Close() error {
	var err error
	if c.Coords != nil {
		err = c.Coords.Close()
		c.Coords = nil
	}
	if c.Nodes != nil {
		c.Nodes.Close()
		c.Nodes = nil
	}
	if c.Ways != nil {
		c.Ways.Close()
		c.Ways = nil
	}
	if c.Relations != nil {
		c.Relations.Close()
		c.Relations = nil
	}
	c.opened = false
	return err
}

func NewOSMCache(dir string) *OSMCache {
	cache := &OSMCache{dir: dir}
	return cache
}

func (c *OSMCache) Open() error {
	if err := os.MkdirAll(c.dir, 0755); err != nil {
		return err
	}
	return c.open(true)
}

// OpenExisting opens all four OSM stores without creating missing databases.
func (c *OSMCache) OpenExisting() error {
	return c.open(false)
}

func (c *OSMCache) open(createIfMissing bool) error {
	opts := openOptions{createIfMissing: createIfMissing, snappy: c.Snappy}
	var err error
	c.Coords, err = newDeltaCoordsCache(filepath.Join(c.dir, "coords"), opts)
	if err != nil {
		return err
	}
	c.Nodes, err = newNodesCache(filepath.Join(c.dir, "nodes"), opts)
	if err != nil {
		c.Close()
		return err
	}
	c.Ways, err = newWaysCache(filepath.Join(c.dir, "ways"), opts)
	if err != nil {
		c.Close()
		return err
	}
	c.Relations, err = newRelationsCache(filepath.Join(c.dir, "relations"), opts)
	if err != nil {
		c.Close()
		return err
	}
	c.opened = true
	return nil
}

func (c *OSMCache) Exists() bool {
	if c.opened {
		return true
	}
	if _, err := os.Stat(filepath.Join(c.dir, "coords")); !os.IsNotExist(err) {
		return true
	}
	if _, err := os.Stat(filepath.Join(c.dir, "nodes")); !os.IsNotExist(err) {
		return true
	}
	if _, err := os.Stat(filepath.Join(c.dir, "ways")); !os.IsNotExist(err) {
		return true
	}
	if _, err := os.Stat(filepath.Join(c.dir, "relations")); !os.IsNotExist(err) {
		return true
	}
	if _, err := os.Stat(filepath.Join(c.dir, "inserted_ways")); !os.IsNotExist(err) {
		return true
	}
	return false
}

func (c *OSMCache) Remove() error {
	if c.opened {
		if err := c.Close(); err != nil {
			return err
		}
	}
	if err := os.RemoveAll(filepath.Join(c.dir, "coords")); err != nil {
		return err
	}
	if err := os.RemoveAll(filepath.Join(c.dir, "nodes")); err != nil {
		return err
	}
	if err := os.RemoveAll(filepath.Join(c.dir, "ways")); err != nil {
		return err
	}
	if err := os.RemoveAll(filepath.Join(c.dir, "relations")); err != nil {
		return err
	}
	if err := os.RemoveAll(filepath.Join(c.dir, "inserted_ways")); err != nil {
		return err
	}
	return nil
}

// FirstMemberIsCached checks whether the first way or node member is cached.
// Also returns true if there are no members of type WayMember or NodeMember.
func (c *OSMCache) FirstMemberIsCached(members []osm.Member) (bool, error) {
	for _, m := range members {
		switch m.Type {
		case osm.WayMember:
			_, err := c.Ways.GetWay(m.ID)
			if err == ErrNotFound {
				return false, nil
			}
			if err != nil {
				return false, err
			}
			return true, nil
		case osm.NodeMember:
			_, err := c.Coords.GetCoord(m.ID)
			if err == ErrNotFound {
				return false, nil
			}
			if err != nil {
				return false, err
			}
			return true, nil
		}
	}
	return true, nil
}

const (
	formatKey          = "format" // distinct from every 8-byte ID key
	coordinateFormat   = "coordinates-v1"
	reverseIndexFormat = "grouped-parents-v1"
)

type cache struct {
	path    string
	format  string
	db      *levigo.DB
	options *cacheOptions
	cache   *levigo.Cache
	wo      *levigo.WriteOptions
	ro      *levigo.ReadOptions
}

type openOptions struct {
	createIfMissing bool
	snappy          bool
}

func (c *cache) open(path string, openOpts openOptions) error {
	if !openOpts.createIfMissing {
		// Even with creation disabled LevelDB can create the directory and lock file.
		if _, err := os.Stat(filepath.Join(path, "CURRENT")); err != nil {
			if errors.Is(err, os.ErrNotExist) {
				return fmt.Errorf("missing cache %s: %w", path, err)
			}
			return err
		}
	}
	c.path = path
	opts := levigo.NewOptions()
	defer opts.Close()
	opts.SetCreateIfMissing(openOpts.createIfMissing)
	compression := levigo.NoCompression
	if openOpts.snappy {
		compression = levigo.SnappyCompression
	}
	opts.SetCompression(compression)
	if c.options.CacheSizeM > 0 {
		c.cache = levigo.NewLRUCache(c.options.CacheSizeM * 1024 * 1024)
		opts.SetCache(c.cache)
	}
	if c.options.MaxOpenFiles > 0 {
		opts.SetMaxOpenFiles(c.options.MaxOpenFiles)
	}
	if c.options.BlockRestartInterval > 0 {
		opts.SetBlockRestartInterval(c.options.BlockRestartInterval)
	}
	if c.options.WriteBufferSizeM > 0 {
		opts.SetWriteBufferSize(c.options.WriteBufferSizeM * 1024 * 1024)
	}
	if c.options.BlockSizeK > 0 {
		opts.SetBlockSize(c.options.BlockSizeK * 1024)
	}
	if c.options.MaxFileSizeM > 0 {
		// max file size option is only available with LevelDB 1.21 and higher
		// build with -tags="ldppost121" to enable this option.
		setMaxFileSize(opts, c.options.MaxFileSizeM*1024*1024)
	}

	db, err := levigo.Open(path, opts)
	if err != nil {
		c.Close()
		return &os.PathError{Op: "open LevelDB", Path: path, Err: err}
	}
	c.db = db
	c.wo = levigo.NewWriteOptions()
	c.ro = levigo.NewReadOptions()
	if c.format != "" {
		if err := c.checkFormat(); err != nil {
			c.Close()
			return err
		}
	}
	return nil
}

// Only mark empty stores. Older records can decode successfully with different values.
func (c *cache) checkFormat() error {
	key := []byte(formatKey)
	value, err := c.get(key)
	if err != nil || string(value) == c.format {
		return err
	}
	if value == nil {
		it := c.db.NewIterator(c.ro)
		defer it.Close()
		it.SeekToFirst()
		if err := it.GetError(); err != nil {
			return c.storeError("checking format of", err)
		}
		if !it.Valid() {
			return c.put(key, []byte(c.format))
		}
	}
	if c.format == reverseIndexFormat {
		return fmt.Errorf("unsupported reverse-index format in %s: rebuild with import -write -diff", c.path)
	}
	return fmt.Errorf("unsupported coordinate format in %s: rebuild from PBF with import -read in a new cache directory or use -overwritecache", c.path)
}

func idToKeyBuf(id int64) []byte {
	b := make([]byte, 8)
	bin.BigEndian.PutUint64(b, uint64(id))
	return b[:8]
}

func idFromKeyBuf(buf []byte) int64 {
	return int64(bin.BigEndian.Uint64(buf))
}

func (c *cache) Close() {
	if c.ro != nil {
		c.ro.Close()
		c.ro = nil
	}
	if c.wo != nil {
		c.wo.Close()
		c.wo = nil
	}
	if c.db != nil {
		c.db.Close()
		c.db = nil
	}
	if c.cache != nil {
		c.cache.Close()
		c.cache = nil
	}
}

func (c *cache) storeError(op string, err error) error {
	if err != nil {
		return fmt.Errorf("%s %s: %w", op, c.path, err)
	}
	return nil
}

func (c *cache) get(key []byte) ([]byte, error) {
	data, err := c.db.Get(c.ro, key)
	return data, c.storeError("reading", err)
}

func (c *cache) put(key, data []byte) error {
	return c.storeError("writing", c.db.Put(c.wo, key, data))
}

func (c *cache) delete(key []byte) error {
	return c.storeError("deleting from", c.db.Delete(c.wo, key))
}

func (c *cache) write(batch *levigo.WriteBatch) error {
	return c.storeError("writing batch to", c.db.Write(c.wo, batch))
}

// iterate closes the iterator before its output, so writers can safely close the store after draining it.
func iterate[T any](ctx context.Context, fail func(error), c *cache, capacity int, decode func([]byte) (*T, error), setID func(*T, int64)) chan *T {
	out := make(chan *T, capacity)
	go func() {
		defer close(out)
		ro := levigo.NewReadOptions()
		defer ro.Close()
		ro.SetFillCache(false)
		it := c.db.NewIterator(ro)
		defer it.Close()
		for it.SeekToFirst(); it.Valid() && ctx.Err() == nil; it.Next() {
			key := it.Key()
			if len(key) != 8 {
				if c.format != "" && string(key) == formatKey {
					continue
				}
				fail(fmt.Errorf("iterating %s: invalid element key length %d", c.path, len(key)))
				return
			}
			id := idFromKeyBuf(key)
			elem, err := decode(it.Value())
			if err != nil {
				fail(fmt.Errorf("decoding %s element %d: %w", c.path, id, err))
				return
			}
			setID(elem, id)
			select {
			case out <- elem:
			case <-ctx.Done():
				return
			}
		}
		if err := it.GetError(); err != nil {
			fail(c.storeError("iterating", err))
		}
	}()
	return out
}
