package cache

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math/bits"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"sync"

	"github.com/jmhodges/levigo"

	osm "github.com/omniscale/go-osm/v3"
	"github.com/omniscale/imposm3/cache/binary"
	"github.com/omniscale/imposm3/element"
)

type DiffCache struct {
	Dir       string
	Coords    *CoordsRefIndex    // Stores which ways a coord references
	CoordsRel *CoordsRelRefIndex // Stores which relations a coord references
	Ways      *WaysRefIndex      // Stores which relations a way references
	opened    bool
}

func NewDiffCache(dir string) *DiffCache {
	cache := &DiffCache{Dir: dir}
	return cache
}

func (c *DiffCache) Close() error {
	var errs []error
	if c.Coords != nil {
		errs = append(errs, c.Coords.Close())
		c.Coords = nil
	}
	if c.CoordsRel != nil {
		errs = append(errs, c.CoordsRel.Close())
		c.CoordsRel = nil
	}
	if c.Ways != nil {
		errs = append(errs, c.Ways.Close())
		c.Ways = nil
	}
	c.opened = false
	return errors.Join(errs...)
}

func (c *DiffCache) Flush() error {
	if c.Coords != nil {
		if err := c.Coords.Flush(); err != nil {
			return err
		}
	}
	if c.CoordsRel != nil {
		if err := c.CoordsRel.Flush(); err != nil {
			return err
		}
	}
	if c.Ways != nil {
		return c.Ways.Flush()
	}
	return nil
}

// SyncDiff flushes a completed update batch before its checkpoint is published.
// A synchronous empty batch syncs each LevelDB log without syncing every edit.
func SyncDiff(osmCache *OSMCache, diffCache *DiffCache) error {
	if err := osmCache.Coords.Flush(); err != nil {
		return err
	}
	if err := diffCache.Flush(); err != nil {
		return err
	}
	opts := levigo.NewWriteOptions()
	defer opts.Close()
	opts.SetSync(true)
	batch := levigo.NewWriteBatch()
	defer batch.Close()
	for _, store := range []*cache{
		&osmCache.Coords.cache, &osmCache.Nodes.cache, &osmCache.Ways.cache, &osmCache.Relations.cache,
		&diffCache.Coords.cache, &diffCache.CoordsRel.cache, &diffCache.Ways.cache,
	} {
		if err := store.db.Write(opts, batch); err != nil {
			return store.storeError("syncing", err)
		}
	}
	return nil
}

func (c *DiffCache) Open() error {
	return c.open(true)
}

// OpenExisting opens the reverse indexes built during an import with -diff.
func (c *DiffCache) OpenExisting() error {
	return c.open(false)
}

// CompactDiffCache reopens the three closed reverse indexes after a bulk import.
// On reopen LevelDB recovers the import log into tables that CompactRange can merge.
func CompactDiffCache(dir string) (err error) {
	c := NewDiffCache(dir)
	if err := c.OpenExisting(); err != nil {
		return fmt.Errorf("opening reverse indexes for compaction: %w", err)
	}
	defer func() { err = errors.Join(err, c.Close()) }()

	batch := levigo.NewWriteBatch()
	defer batch.Close()
	for _, index := range []*bunchRefCache{c.Coords.bunchRefCache, c.CoordsRel.bunchRefCache, c.Ways.bunchRefCache} {
		index.db.CompactRange(levigo.Range{})
		// CompactRange has no error return. An empty write reports any
		// background error LevelDB recorded while compacting this store.
		if err := index.db.Write(index.wo, batch); err != nil {
			return index.storeError("compacting", err)
		}
	}
	return nil
}

func (c *DiffCache) open(createIfMissing bool) error {
	opts := openOptions{createIfMissing: createIfMissing}
	var err error
	c.Coords, err = newCoordsRefIndex(filepath.Join(c.Dir, "coords_index"), opts)
	if err != nil {
		c.Close()
		return err
	}
	c.CoordsRel, err = newCoordsRelRefIndex(filepath.Join(c.Dir, "coords_rel_index"), opts)
	if err != nil {
		c.Close()
		return err
	}
	c.Ways, err = newWaysRefIndex(filepath.Join(c.Dir, "ways_index"), opts)
	if err != nil {
		c.Close()
		return err
	}
	c.opened = true
	return nil
}

func (c *DiffCache) Exists() bool {
	if c.opened {
		return true
	}
	if _, err := os.Stat(filepath.Join(c.Dir, "coords_index")); !os.IsNotExist(err) {
		return true
	}
	if _, err := os.Stat(filepath.Join(c.Dir, "coords_rel_index")); !os.IsNotExist(err) {
		return true
	}
	if _, err := os.Stat(filepath.Join(c.Dir, "ways_index")); !os.IsNotExist(err) {
		return true
	}
	return false
}

func (c *DiffCache) Remove() error {
	if c.opened {
		if err := c.Close(); err != nil {
			return err
		}
	}
	if err := os.RemoveAll(filepath.Join(c.Dir, "coords_index")); err != nil {
		return err
	}
	if err := os.RemoveAll(filepath.Join(c.Dir, "coords_rel_index")); err != nil {
		return err
	}
	if err := os.RemoveAll(filepath.Join(c.Dir, "ways_index")); err != nil {
		return err
	}
	return nil
}

const bufferSize = 64 * 1024

type refBatch struct {
	ids []int64
	ref int64
}

// idRefBunch stores multiple IDRefs
type idRefBunch struct {
	id     int64 // the bunch id
	idRefs []element.IDRefs
}

// idRefBunches can hold multiple idRefBunch
type idRefBunches map[int64]idRefBunch

func (bunches idRefBunches) add(bunchID, id, ref int64, buffers *bunchBuffers) {
	bunch := bunches[bunchID]
	bunch.id = bunchID
	bunch.getCreate(id, buffers).Add(ref)
	bunches[bunchID] = bunch
}

func (bunch *idRefBunch) get(id int64) *element.IDRefs {
	var result *element.IDRefs

	i := sort.Search(len(bunch.idRefs), func(i int) bool {
		return bunch.idRefs[i].ID >= id
	})
	if i < len(bunch.idRefs) && bunch.idRefs[i].ID == id {
		result = &bunch.idRefs[i]
	}
	return result
}

func (bunch *idRefBunch) getCreate(id int64, buffers *bunchBuffers) *element.IDRefs {
	i := sort.Search(len(bunch.idRefs), func(i int) bool {
		return bunch.idRefs[i].ID >= id
	})
	if i < len(bunch.idRefs) && bunch.idRefs[i].ID == id {
		return &bunch.idRefs[i]
	}
	if buffers != nil && len(bunch.idRefs) == cap(bunch.idRefs) {
		bunch.idRefs = buffers.grow(bunch.idRefs)
	}
	bunch.idRefs = append(bunch.idRefs, element.IDRefs{})
	copy(bunch.idRefs[i+1:], bunch.idRefs[i:])
	bunch.idRefs[i] = element.IDRefs{ID: id}
	return &bunch.idRefs[i]
}

// Each dispatcher recycles full slices replaced as its bunches grow.
// Class i has capacity 1<<i, up to 64 IDs per ordinary bunch.
type bunchBuffers [7][][]element.IDRefs

func (buffers *bunchBuffers) grow(full []element.IDRefs) []element.IDRefs {
	const maxFreePerClass = 256
	class := bits.Len(uint(cap(full)))
	if class >= len(buffers) {
		return slices.Grow(full, 1)
	}

	var next []element.IDRefs
	free := buffers[class]
	if n := len(free); n > 0 {
		next = free[n-1][:len(full)]
		free[n-1] = nil
		buffers[class] = free[:n-1]
	} else {
		next = make([]element.IDRefs, len(full), 1<<class)
	}
	copy(next, full)
	if class > 0 && len(buffers[class-1]) < maxFreePerClass {
		clear(full)
		buffers[class-1] = append(buffers[class-1], full[:0])
	}
	return next
}

var idRefBunchesPool chan idRefBunches

func init() {
	idRefBunchesPool = make(chan idRefBunches, 1)
}

// bunchRefCache
type bunchRefCache struct {
	cache
	encoder      binary.RefBunchEncoder // protected by updateMu
	updateMu     sync.Mutex             // Updates read and replace an entire LevelDB bunch.
	linearImport bool
	ctx          context.Context
	fail         context.CancelCauseFunc
	onError      func(error)
	write        chan idRefBunches
	addc         chan refBatch
	waitAdd      sync.WaitGroup
	waitWrite    sync.WaitGroup
}

func newRefIndex(path string, opts *cacheOptions, openOpts openOptions) (*bunchRefCache, error) {
	index := bunchRefCache{}
	index.options = opts
	err := index.open(path, openOpts)
	if err != nil {
		return nil, err
	}

	if err := index.checkFormat(); err != nil {
		index.cache.Close()
		return nil, err
	}
	return &index, nil
}

// The two value formats can decode the same bytes differently. Identify the
// format once per LevelDB, under a key distinct from every 8-byte bunch key.
func (index *bunchRefCache) checkFormat() error {
	const format = "grouped-parents-v1"
	key := []byte("format")
	value, err := index.get(key)
	if err != nil || string(value) == format {
		return err
	}
	if value == nil {
		it := index.db.NewIterator(index.ro)
		defer it.Close()
		it.SeekToFirst()
		if err := it.GetError(); err != nil {
			return index.storeError("checking format of", err)
		}
		if !it.Valid() {
			return index.put(key, []byte(format))
		}
	}
	return fmt.Errorf("unsupported reverse-index format in %s: rebuild with import -write -diff", index.path)
}

type CoordsRefIndex struct {
	*bunchRefCache
}
type CoordsRelRefIndex struct {
	*bunchRefCache
}
type WaysRefIndex struct {
	*bunchRefCache
}

func newCoordsRefIndex(dir string, openOpts openOptions) (*CoordsRefIndex, error) {
	cache, err := newRefIndex(dir, &globalCacheOptions.CoordsIndex, openOpts)
	if err != nil {
		return nil, err
	}
	return &CoordsRefIndex{cache}, nil
}

func newCoordsRelRefIndex(dir string, openOpts openOptions) (*CoordsRelRefIndex, error) {
	cache, err := newRefIndex(dir, &globalCacheOptions.CoordsIndex, openOpts)
	if err != nil {
		return nil, err
	}
	return &CoordsRelRefIndex{cache}, nil
}

func newWaysRefIndex(dir string, openOpts openOptions) (*WaysRefIndex, error) {
	cache, err := newRefIndex(dir, &globalCacheOptions.WaysIndex, openOpts)
	if err != nil {
		return nil, err
	}
	return &WaysRefIndex{cache}, nil
}

func (index *bunchRefCache) Flush() error {
	if index.linearImport {
		if err := index.SetLinearImport(false); err != nil {
			return err
		}
		return index.SetLinearImport(true)
	}
	return nil
}

func (index *bunchRefCache) Close() error {
	err := index.SetLinearImport(false)
	index.cache.Close()
	return err
}

func (index *bunchRefCache) GetRefs(id int64) ([]int64, error) {
	if index.linearImport {
		panic("programming error: get not supported in linearImport mode")
	}
	bunch := idRefBunch{id: binary.RefBunchID(id), idRefs: idRefsPool.get()}
	defer func() { idRefsPool.release(bunch.idRefs) }()
	if err := index.readBunch(idToKeyBuf(bunch.id), &bunch); err != nil {
		return nil, err
	}
	if entry := bunch.get(id); entry != nil {
		return slices.Clone(entry.Refs), nil
	}
	return nil, nil
}

// addRefs takes ownership of ids. A bulk import may process them after it returns.
func (index *bunchRefCache) addRefs(ids []int64, ref int64) error {
	if index.linearImport {
		for chunk := range slices.Chunk(ids, 256) {
			select {
			case index.addc <- refBatch{ids: chunk, ref: ref}:
			case <-index.ctx.Done():
				return context.Cause(index.ctx)
			}
		}
		return nil
	}
	if !slices.IsSorted(ids) {
		slices.Sort(ids)
	}
	var bunch idRefBunch // Reuse the decoded refs across bunches in this call.
	for len(ids) > 0 {
		bunch.id = binary.RefBunchID(ids[0])
		end := 1
		for end < len(ids) && binary.RefBunchID(ids[end]) == bunch.id {
			end++
		}
		if err := index.addBunchRefs(&bunch, ids[:end], ref); err != nil {
			return fmt.Errorf("adding ref %d to %s: %w", ref, index.path, err)
		}
		ids = ids[end:]
	}
	return nil
}

func (index *bunchRefCache) readBunch(key []byte, bunch *idRefBunch) error {
	data, err := index.get(key)
	if err != nil {
		return err
	}
	if data != nil {
		bunch.idRefs, err = binary.UnmarshalRefBunch(bunch.id, data, bunch.idRefs)
		return index.storeError("decoding index", err)
	} else {
		bunch.idRefs = bunch.idRefs[:0]
	}
	return nil
}

func (bunch *idRefBunch) hasRefs(ids []int64, ref int64) bool {
	for _, id := range ids {
		entry := bunch.get(id)
		if entry == nil {
			return false
		}
		if _, found := slices.BinarySearch(entry.Refs, ref); !found {
			return false
		}
	}
	return true
}

func (index *bunchRefCache) addBunchRefs(bunch *idRefBunch, ids []int64, ref int64) error {
	key := idToKeyBuf(bunch.id)
	if err := index.readBunch(key, bunch); err != nil {
		return err
	}
	if bunch.hasRefs(ids, ref) {
		return nil
	}

	// Another writer may have updated the bunch since the unlocked check.
	index.updateMu.Lock()
	defer index.updateMu.Unlock()
	if err := index.readBunch(key, bunch); err != nil {
		return err
	}
	changed := false
	for _, id := range ids {
		entry := bunch.getCreate(id, nil)
		before := len(entry.Refs)
		entry.Add(ref)
		if len(entry.Refs) != before {
			changed = true
		}
	}
	if !changed {
		return nil
	}
	data := index.encoder.Marshal(bunch.id, bunch.idRefs, bytePool.get())
	defer bytePool.release(data)
	return index.put(key, data)
}

func (index *bunchRefCache) DeleteRef(id, ref int64) error {
	return index.deleteRefs(id, &ref)
}

func (index *bunchRefCache) Delete(id int64) error {
	return index.deleteRefs(id, nil)
}

// A nil parent removes all reverse dependencies for id.
func (index *bunchRefCache) deleteRefs(id int64, parent *int64) error {
	if index.linearImport {
		panic("programming error: delete not supported in linearImport mode")
	}
	index.updateMu.Lock()
	defer index.updateMu.Unlock()

	bunch := idRefBunch{id: binary.RefBunchID(id), idRefs: idRefsPool.get()}
	defer func() { idRefsPool.release(bunch.idRefs) }()
	key := idToKeyBuf(bunch.id)
	if err := index.readBunch(key, &bunch); err != nil {
		return err
	}
	entry := bunch.get(id)
	if entry == nil {
		return nil
	}
	if parent == nil {
		entry.Refs = entry.Refs[:0]
	} else {
		before := len(entry.Refs)
		entry.Delete(*parent)
		if len(entry.Refs) == before {
			return nil
		}
	}
	if len(entry.Refs) == 0 && len(bunch.idRefs) == 1 {
		return index.delete(key)
	}
	data := index.encoder.Marshal(bunch.id, bunch.idRefs, bytePool.get())
	defer bytePool.release(data)
	return index.put(key, data)
}

func (index *CoordsRefIndex) AddFromWay(way *osm.Way) error {
	return index.addRefs(slices.Clone(way.Refs), way.ID)
}

func (index *CoordsRefIndex) DeleteFromWay(way *osm.Way) error {
	if index.linearImport {
		panic("programming error: delete not supported in linearImport mode")
	}
	for _, id := range way.Refs {
		if err := index.DeleteRef(id, way.ID); err != nil {
			return err
		}
	}
	return nil
}

func (index *CoordsRelRefIndex) AddFromMembers(relID int64, members []osm.Member) error {
	return index.addFromMembers(relID, members, osm.NodeMember)
}

func (index *WaysRefIndex) AddFromMembers(relID int64, members []osm.Member) error {
	return index.addFromMembers(relID, members, osm.WayMember)
}

func (index *bunchRefCache) addFromMembers(relID int64, members []osm.Member, memberType osm.MemberType) error {
	var ids []int64
	for _, member := range members {
		if member.Type != memberType {
			continue
		}
		ids = append(ids, member.ID)
	}
	return index.addRefs(ids, relID)
}

// StartLinearImport batches writes to the reverse indexes. Workers
// report their first write failure to the import, even if no more refs are added.
func (c *DiffCache) StartLinearImport(onError func(error)) {
	for _, index := range []*bunchRefCache{c.Coords.bunchRefCache, c.CoordsRel.bunchRefCache, c.Ways.bunchRefCache} {
		index.onError = onError
		index.SetLinearImport(true)
	}
}

// SetLinearImport optimizes the cache for write operations.
// Reading or deleting refs panics during linear import.
func (index *bunchRefCache) SetLinearImport(val bool) error {
	if val == index.linearImport {
		// already in this mode
		return nil
	}
	if val {
		index.ctx, index.fail = context.WithCancelCause(context.Background())
		index.write = make(chan idRefBunches, 2)
		index.addc = make(chan refBatch, 1024)
		index.waitWrite.Add(1)
		index.waitAdd.Add(1)

		go index.writer()
		go index.dispatch()

		index.linearImport = true
	} else {
		close(index.addc)
		index.waitAdd.Wait()
		close(index.write)
		index.waitWrite.Wait()

		index.linearImport = false
		err := context.Cause(index.ctx)
		index.fail(nil)
		return err
	}
	return nil
}

type refWriterScratch struct {
	encoder binary.RefBunchEncoder
	decoded []element.IDRefs
	merged  []element.IDRefs
}

func (index *bunchRefCache) writer() {
	var scratch refWriterScratch
	for buffer := range index.write {
		if index.ctx.Err() != nil {
			continue
		}
		if err := index.writeRefs(buffer, &scratch); err != nil {
			index.fail(err)
			if index.onError != nil {
				index.onError(err)
			}
		}
	}
	index.waitWrite.Done()
}

func (index *bunchRefCache) dispatch() {
	var buffers bunchBuffers
	buffer := make(idRefBunches)
	for batch := range index.addc {
		for _, id := range batch.ids {
			buffer.add(binary.RefBunchID(id), id, batch.ref, &buffers)
		}
		if len(buffer) >= bufferSize {
			index.write <- buffer
			select {
			case buffer = <-idRefBunchesPool:
			default:
				buffer = make(idRefBunches, bufferSize)
			}
		}
	}
	if len(buffer) > 0 {
		index.write <- buffer
	}
	index.waitAdd.Done()
}

func (index *bunchRefCache) writeRefs(idRefs idRefBunches, scratch *refWriterScratch) error {
	batch := levigo.NewWriteBatch()
	defer batch.Close()

	for _, bunchID := range slices.Sorted(maps.Keys(idRefs)) {
		key := idToKeyBuf(bunchID)
		data, err := index.loadMergeMarshal(key, idRefs[bunchID].idRefs, scratch)
		if err != nil {
			return err
		}
		if len(data) == 0 {
			batch.Delete(key)
		} else {
			batch.Put(key, data)
		}
		bytePool.release(data)
	}

	clear(idRefs)
	select {
	case idRefBunchesPool <- idRefs:
	default:
	}
	return index.cache.write(batch)
}

func mergeBunch(bunch, newBunch []element.IDRefs) []element.IDRefs {
	lastIdx := 0

NextIDRef:
	// for each new idRef...
	for _, newIDRefs := range newBunch {
		// search place in bunch
		for i := lastIdx; i < len(bunch); i++ {
			if bunch[i].ID == newIDRefs.ID {
				// id already present
				if len(newIDRefs.Refs) == 0 {
					// no new refs -> delete
					bunch = append(bunch[:i], bunch[i+1:]...)
				} else { // otherwise add refs
					for _, r := range newIDRefs.Refs {
						bunch[i].Add(r)
					}
				}
				lastIdx = i
				continue NextIDRef
			}
			if bunch[i].ID > newIDRefs.ID {
				// insert before
				if len(newIDRefs.Refs) > 0 {
					bunch = append(bunch, element.IDRefs{})
					copy(bunch[i+1:], bunch[i:])
					bunch[i] = newIDRefs
				}
				lastIdx = i
				continue NextIDRef
			}
		}
		// insert at the end
		if len(newIDRefs.Refs) > 0 {
			bunch = append(bunch, newIDRefs)
			lastIdx = len(bunch) - 1
		}
	}
	return bunch
}

// loadMergeMarshal loads an existing bunch, merges the IDRefs and
// marshals the result again.
func (index *bunchRefCache) loadMergeMarshal(keyBuf []byte, newBunch []element.IDRefs, scratch *refWriterScratch) ([]byte, error) {
	data, err := index.get(keyBuf)
	if err != nil {
		return nil, err
	}

	bunchID := idFromKeyBuf(keyBuf)
	if data == nil {
		return scratch.encoder.Marshal(bunchID, newBunch, bytePool.get()), nil
	}
	scratch.decoded, err = binary.UnmarshalRefBunch(bunchID, data, scratch.decoded)
	if err != nil {
		return nil, index.storeError("decoding index", err)
	}

	// Merge moves entries and borrows Refs from newBunch. Keep the decoder's
	// entries separate so each can reuse its own Refs for the next key.
	maxEntries := len(scratch.decoded) + len(newBunch)
	scratch.merged = slices.Grow(scratch.merged[:0], maxEntries)
	bunch := append(scratch.merged, scratch.decoded...)
	bunch = mergeBunch(bunch, newBunch)
	data = scratch.encoder.Marshal(bunchID, bunch, bytePool.get())
	clear(scratch.merged[:maxEntries])
	return data, nil
}

// pools to reuse memory
var idRefsPool = make(idRefsPoolWrapper, 8)
var bytePool = make(bytePoolWrapper, 8)

type bytePoolWrapper chan []byte

func (p *bytePoolWrapper) get() []byte {
	select {
	case buf := <-(*p):
		return buf
	default:
		return nil
	}
}

func (p *bytePoolWrapper) release(buf []byte) {
	select {
	case (*p) <- buf:
	default:
	}
}

type idRefsPoolWrapper chan []element.IDRefs

func (p *idRefsPoolWrapper) get() []element.IDRefs {
	select {
	case idRefs := <-(*p):
		return idRefs
	default:
		return nil
	}
}

func (p *idRefsPoolWrapper) release(idRefs []element.IDRefs) {
	select {
	case (*p) <- idRefs:
	default:
	}
}
