package cache

import (
	"cmp"
	"container/list"
	"runtime"
	"slices"
	"sort"
	"sync"

	"github.com/jmhodges/levigo"
	osm "github.com/omniscale/go-osm/v3"
	"github.com/omniscale/imposm3/cache/binary"
)

type coordsBunch struct {
	sync.Mutex
	id         int64
	coords     []binary.CoordEntry
	elem       *list.Element
	needsWrite bool
	loadErr    error
}

func (b *coordsBunch) lookupCoord(id int64) (osm.Coord, error) {
	idx := sort.Search(len(b.coords), func(i int) bool {
		return b.coords[i].ID >= id
	})
	if idx < len(b.coords) && b.coords[idx].ID == id {
		return b.coords[idx].Coord, nil
	}
	return osm.Coord{}, ErrNotFound
}

func (b *coordsBunch) DeleteCoord(id int64) {
	idx := sort.Search(len(b.coords), func(i int) bool {
		return b.coords[i].ID >= id
	})
	if idx < len(b.coords) && b.coords[idx].ID == id {
		b.coords = append(b.coords[:idx], b.coords[idx+1:]...)
	}
}

// PutCoord puts a single coord into the coords bunch. This function
// does support updating nodes.
func (b *coordsBunch) PutCoord(node osm.Node) {
	entry := binary.CoordEntry{ID: node.ID, Coord: node.Coord}
	idx := sort.Search(len(b.coords), func(i int) bool {
		return b.coords[i].ID >= node.ID
	})
	if idx < len(b.coords) && b.coords[idx].ID == node.ID {
		b.coords[idx] = entry
	} else {
		b.coords = slices.Insert(b.coords, idx, entry)
	}
}

func appendCoords(dst []binary.CoordEntry, nodes []osm.Node) []binary.CoordEntry {
	dst = slices.Grow(dst, len(nodes))
	for _, node := range nodes {
		dst = append(dst, binary.CoordEntry{ID: node.ID, Coord: node.Coord})
	}
	return dst
}

// PutCoords puts multiple coords into the coords bunch. This bulk function
// does not support duplicate or updated nodes.
func (b *coordsBunch) PutCoords(nodes []osm.Node) {
	b.coords = appendCoords(b.coords, nodes)
	slices.SortFunc(b.coords, func(a, b binary.CoordEntry) int { return cmp.Compare(a.ID, b.ID) })
}

type coordsCacheShard struct {
	mu       sync.Mutex
	lruList  list.List
	table    map[int64]*coordsBunch
	capacity int
}

type DeltaCoordsCache struct {
	cache
	shards       []coordsCacheShard
	capacity     int
	linearImport bool
	bunchSize    int64
	readOnly     bool
}

func newDeltaCoordsCache(path string, opts openOptions) (*DeltaCoordsCache, error) {
	coordsCache := DeltaCoordsCache{}
	coordsCache.options = &globalCacheOptions.Coords.cacheOptions
	coordsCache.format = coordinateFormat
	// Packed coordinate bunches gain little from further compression.
	opts.snappy = false
	err := coordsCache.open(path, opts)
	if err != nil {
		return nil, err
	}
	coordsCache.bunchSize = int64(globalCacheOptions.Coords.BunchSize)
	// Each decoded coordinate uses 24 bytes.
	coordsCache.capacity = max(1, globalCacheOptions.Coords.BunchCacheCapacity)
	coordsCache.initShards(1)
	return &coordsCache, nil
}

func (c *DeltaCoordsCache) initShards(count int) {
	c.shards = make([]coordsCacheShard, count)
	for i := range c.shards {
		shard := &c.shards[i]
		shard.capacity = c.capacity / count
		if i < c.capacity%count {
			shard.capacity++
		}
		shard.table = make(map[int64]*coordsBunch, shard.capacity)
	}
}

func (c *DeltaCoordsCache) SetLinearImport(v bool) {
	c.linearImport = v
}

func (c *DeltaCoordsCache) Flush() error {
	for i := range c.shards {
		if err := c.shards[i].flush(c); err != nil {
			return err
		}
	}
	return nil
}

func (s *coordsCacheShard) flush(c *DeltaCoordsCache) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, bunch := range s.table {
		if err := c.writeDirtyBunch(bunch); err != nil {
			return err
		}
	}
	s.lruList.Init()
	clear(s.table)
	return nil
}

func (c *DeltaCoordsCache) writeDirtyBunch(bunch *coordsBunch) error {
	bunch.Lock()
	defer bunch.Unlock()
	if bunch.needsWrite {
		return c.putCoordsPacked(bunch.id, bunch.coords)
	}
	return nil
}

func (c *DeltaCoordsCache) Close() error {
	err := c.Flush()
	c.cache.Close()
	return err
}

// SetReadOnly switches LRU layouts between import phases, while cache users are idle.
func (c *DeltaCoordsCache) SetReadOnly(val bool) error {
	if c.readOnly == val {
		return nil
	}
	if err := c.Flush(); err != nil {
		return err
	}
	count := 1
	if val {
		// Import writers run GOMAXPROCS workers that share this cache.
		count = min(c.capacity, max(16, 2*runtime.GOMAXPROCS(0)))
	}
	c.initShards(count)
	c.readOnly = val
	return nil
}

func (c *DeltaCoordsCache) GetCoord(id int64) (*osm.Node, error) {
	bunchID := c.getBunchID(id)
	bunch, err := c.getBunch(bunchID)
	if err != nil {
		return nil, err
	}
	coord, err := bunch.lookupCoord(id)
	bunch.Unlock()
	if err != nil {
		return nil, err
	}
	return &osm.Node{Element: osm.Element{ID: id}, Coord: coord}, nil
}

func (c *DeltaCoordsCache) DeleteCoord(id int64) error {
	bunchID := c.getBunchID(id)
	bunch, err := c.getBunch(bunchID)
	if err != nil {
		return err
	}
	defer bunch.Unlock()
	bunch.DeleteCoord(id)
	bunch.needsWrite = true
	return nil
}

// FillWay resolves coordinates in ref order. On error Coords holds the resolved prefix.
func (c *DeltaCoordsCache) FillWay(way *osm.Way) error {
	if way == nil {
		return nil
	}
	way.Coords = make([]osm.Coord, 0, len(way.Refs))

	var err error
	var bunch *coordsBunch
	var bunchID, lastBunchID int64

	for _, id := range way.Refs {
		bunchID = c.getBunchID(id)
		// re-use bunches
		if bunch == nil || bunchID != lastBunchID {
			if bunch != nil {
				bunch.Unlock()
			}
			bunch, err = c.getBunch(bunchID)
			if err != nil {
				return err
			}
		}
		lastBunchID = bunchID

		coord, err := bunch.lookupCoord(id)
		if err != nil {
			bunch.Unlock()
			return err
		}
		way.Coords = append(way.Coords, coord)
	}
	if bunch != nil {
		bunch.Unlock()
	}
	return nil
}

func removeSkippedNodes(nodes []osm.Node) []osm.Node {
	insertPoint := 0
	for i := range nodes {
		if i != insertPoint {
			nodes[insertPoint] = nodes[i]
		}
		if nodes[i].ID != SKIP {
			insertPoint++
		}
	}
	return nodes[:insertPoint]
}

// PutCoords puts nodes into cache.
// nodes need to be sorted by ID.
func (c *DeltaCoordsCache) PutCoords(nodes []osm.Node) error {
	var start, currentBunchID int64
	nodes = removeSkippedNodes(nodes)
	if len(nodes) == 0 {
		// skipped all nodes
		return nil
	}
	currentBunchID = c.getBunchID(nodes[0].ID)
	start = 0
	totalNodes := len(nodes)
	var batch *levigo.WriteBatch
	var packed []byte
	var entries []binary.CoordEntry
	for i, node := range nodes {
		bunchID := c.getBunchID(node.ID)
		if bunchID != currentBunchID {
			if c.linearImport && int64(i) > c.bunchSize && int64(i) < int64(totalNodes)-c.bunchSize {
				// Interior bunches belong to this slice. Boundary bunches may span workers.
				if batch == nil {
					batch = levigo.NewWriteBatch()
					defer batch.Close()
				}
				entries = appendCoords(entries[:0], nodes[start:i])
				packed = c.bunchEncoding(currentBunchID).MarshalCoords(entries, packed)
				batch.Put(idToKeyBuf(currentBunchID), packed)
			} else {
				bunch, err := c.getBunch(currentBunchID)
				if err != nil {
					return err
				}
				if c.linearImport {
					bunch.PutCoords(nodes[start:i])
				} else {
					for _, node := range nodes[start:i] {
						// single inserts to handle updated coords
						bunch.PutCoord(node)
					}
				}
				bunch.needsWrite = true
				bunch.Unlock()
			}
			currentBunchID = bunchID
			start = int64(i)
		}
	}
	bunch, err := c.getBunch(currentBunchID)
	if err != nil {
		return err
	}

	if c.linearImport {
		bunch.PutCoords(nodes[start:])
	} else {
		for _, node := range nodes[start:] {
			// single inserts to handle updated coords
			bunch.PutCoord(node)
		}
	}

	bunch.needsWrite = true
	bunch.Unlock()
	if batch != nil {
		return c.write(batch)
	}
	return nil
}

func (c *DeltaCoordsCache) putCoordsPacked(bunchID int64, nodes []binary.CoordEntry) error {
	keyBuf := idToKeyBuf(bunchID)

	if len(nodes) == 0 {
		return c.delete(keyBuf)
	}

	data := make([]byte, 512)
	data = c.bunchEncoding(bunchID).MarshalCoords(nodes, data)

	err := c.put(keyBuf, data)
	if err != nil {
		return err
	}

	return nil
}

func (c *DeltaCoordsCache) getCoordsPacked(bunchID int64, nodes []binary.CoordEntry) ([]binary.CoordEntry, error) {
	keyBuf := idToKeyBuf(bunchID)

	data, err := c.get(keyBuf)
	if err != nil {
		return nil, err
	}
	if !c.readOnly {
		// Writable bunches can grow as coordinates are inserted.
		nodes = make([]binary.CoordEntry, 0, c.bunchSize)
	}
	if data == nil {
		return nodes, nil
	}
	nodes, err = c.bunchEncoding(bunchID).UnmarshalCoords(data, nodes)
	if err != nil {
		return nil, c.storeError("decoding coordinates from", err)
	}

	return nodes, nil
}

func (c *DeltaCoordsCache) bunchEncoding(bunchID int64) binary.IDBunch {
	return binary.IDBunch{FirstID: bunchID * c.bunchSize, Size: c.bunchSize}
}

func (c *DeltaCoordsCache) getBunchID(nodeID int64) int64 {
	return nodeID / c.bunchSize
}

func (c *DeltaCoordsCache) getBunch(bunchID int64) (*coordsBunch, error) {
	shard := &c.shards[uint64(bunchID)%uint64(len(c.shards))]
	shard.mu.Lock()
	bunch, ok := shard.table[bunchID]
	needsGet := false
	if !ok {
		elem := shard.lruList.PushFront(bunchID)
		bunch = &coordsBunch{id: bunchID, elem: elem}
		needsGet = true
		shard.table[bunchID] = bunch
	} else {
		shard.lruList.MoveToFront(bunch.elem)
	}
	bunch.Lock()
	reuse, err := shard.checkCapacity(c)
	if err != nil && needsGet {
		delete(shard.table, bunchID)
		shard.lruList.Remove(bunch.elem)
	}
	shard.mu.Unlock()
	if err != nil {
		bunch.Unlock()
		return nil, err
	}

	if needsGet {
		bunch.coords, bunch.loadErr = c.getCoordsPacked(bunchID, reuse)
	}

	if bunch.loadErr != nil {
		bunch.Unlock()
		return nil, bunch.loadErr
	}
	return bunch, nil
}

func (c *DeltaCoordsCache) CheckCapacity() error {
	for i := range c.shards {
		shard := &c.shards[i]
		shard.mu.Lock()
		_, err := shard.checkCapacity(c)
		shard.mu.Unlock()
		if err != nil {
			return err
		}
	}
	return nil
}

func (s *coordsCacheShard) checkCapacity(c *DeltaCoordsCache) ([]binary.CoordEntry, error) {
	var reuse []binary.CoordEntry
	for len(s.table) > s.capacity {
		elem := s.lruList.Back()
		bunchID := elem.Value.(int64)
		bunch := s.table[bunchID]
		if err := c.writeDirtyBunch(bunch); err != nil {
			return nil, err
		}
		// writeDirtyBunch waited for the last reader. The shard lock excludes new ones.
		if c.readOnly && int64(cap(bunch.coords)) <= c.bunchSize {
			reuse = bunch.coords[:0]
			bunch.coords = nil
		}
		s.lruList.Remove(elem)
		delete(s.table, bunchID)
	}
	return reuse, nil
}

func (c *DeltaCoordsCache) FirstRefIsCached(refs []int64) (bool, error) {
	if len(refs) <= 0 {
		return false, nil
	}
	_, err := c.GetCoord(refs[0])
	if err == ErrNotFound {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, nil
}
