package cache

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"sort"
	"sync"

	"github.com/jmhodges/levigo"

	osm "github.com/omniscale/go-osm/v2"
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

func (c *DiffCache) open(createIfMissing bool) error {
	var err error
	c.Coords, err = newCoordsRefIndex(filepath.Join(c.Dir, "coords_index"), createIfMissing)
	if err != nil {
		c.Close()
		return err
	}
	c.CoordsRel, err = newCoordsRelRefIndex(filepath.Join(c.Dir, "coords_rel_index"), createIfMissing)
	if err != nil {
		c.Close()
		return err
	}
	c.Ways, err = newWaysRefIndex(filepath.Join(c.Dir, "ways_index"), createIfMissing)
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

type idRef struct {
	id  int64
	ref int64
}

// idRefBunch stores multiple IDRefs
type idRefBunch struct {
	id     int64 // the bunch id
	idRefs []element.IDRefs
}

// idRefBunches can hold multiple idRefBunch
type idRefBunches map[int64]idRefBunch

func (bunches *idRefBunches) add(bunchID, id, ref int64) {
	idRefs := bunches.getCreate(bunchID, id)
	idRefs.Add(ref)
}

func (bunches *idRefBunches) getCreate(bunchID, id int64) *element.IDRefs {
	bunch, ok := (*bunches)[bunchID]
	if !ok {
		bunch = idRefBunch{id: bunchID}
	}
	result := bunch.getCreate(id)

	(*bunches)[bunchID] = bunch
	return result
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

func (bunch *idRefBunch) getCreate(id int64) *element.IDRefs {
	var result *element.IDRefs

	i := sort.Search(len(bunch.idRefs), func(i int) bool {
		return bunch.idRefs[i].ID >= id
	})
	if i < len(bunch.idRefs) && bunch.idRefs[i].ID >= id {
		if bunch.idRefs[i].ID == id {
			result = &bunch.idRefs[i]
		} else {
			bunch.idRefs = append(bunch.idRefs, element.IDRefs{})
			copy(bunch.idRefs[i+1:], bunch.idRefs[i:])
			bunch.idRefs[i] = element.IDRefs{ID: id}
			result = &bunch.idRefs[i]
		}
	} else {
		bunch.idRefs = append(bunch.idRefs, element.IDRefs{ID: id})
		result = &bunch.idRefs[len(bunch.idRefs)-1]
	}

	return result
}

var idRefBunchesPool chan idRefBunches

func init() {
	idRefBunchesPool = make(chan idRefBunches, 1)
}

// bunchRefCache
type bunchRefCache struct {
	cache
	updateMu     sync.Mutex // Updates read and replace an entire LevelDB bunch.
	linearImport bool
	ctx          context.Context
	fail         context.CancelCauseFunc
	onError      func(error)
	buffer       idRefBunches
	write        chan idRefBunches
	addc         chan idRef
	waitAdd      sync.WaitGroup
	waitWrite    sync.WaitGroup
}

func newRefIndex(path string, opts *cacheOptions, createIfMissing bool) (*bunchRefCache, error) {
	index := bunchRefCache{}
	index.options = opts
	err := index.open(path, createIfMissing)
	if err != nil {
		return nil, err
	}

	return &index, nil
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

func newCoordsRefIndex(dir string, createIfMissing bool) (*CoordsRefIndex, error) {
	cache, err := newRefIndex(dir, &globalCacheOptions.CoordsIndex, createIfMissing)
	if err != nil {
		return nil, err
	}
	return &CoordsRefIndex{cache}, nil
}

func newCoordsRelRefIndex(dir string, createIfMissing bool) (*CoordsRelRefIndex, error) {
	cache, err := newRefIndex(dir, &globalCacheOptions.CoordsIndex, createIfMissing)
	if err != nil {
		return nil, err
	}
	return &CoordsRelRefIndex{cache}, nil
}

func newWaysRefIndex(dir string, createIfMissing bool) (*WaysRefIndex, error) {
	cache, err := newRefIndex(dir, &globalCacheOptions.WaysIndex, createIfMissing)
	if err != nil {
		return nil, err
	}
	return &WaysRefIndex{cache}, nil
}

func (index *bunchRefCache) getBunchID(id int64) int64 {
	return id / 64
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

func (index *bunchRefCache) Get(id int64) []int64 {
	refs, err := index.GetRefs(id)
	if err != nil {
		panic(err)
	}
	return refs
}

func (index *bunchRefCache) GetRefs(id int64) ([]int64, error) {
	if index.linearImport {
		panic("programming error: get not supported in linearImport mode")
	}
	bunch := idRefBunch{id: index.getBunchID(id), idRefs: idRefsPool.get()}
	defer func() { idRefsPool.release(bunch.idRefs) }()
	if err := index.readBunch(idToKeyBuf(bunch.id), &bunch); err != nil {
		return nil, err
	}
	if entry := bunch.get(id); entry != nil {
		return slices.Clone(entry.Refs), nil
	}
	return nil, nil
}

func (index *bunchRefCache) Add(id, ref int64) error {
	bunch := idRefBunch{id: index.getBunchID(id)}
	return index.addBunchRefs(&bunch, []int64{id}, ref)
}

// addRefs takes ownership of ids so it can group them without reordering OSM elements.
func (index *bunchRefCache) addRefs(ids []int64, ref int64) error {
	if !slices.IsSorted(ids) {
		slices.Sort(ids)
	}
	var bunch idRefBunch // Reuse the decoded refs across bunches in this call.
	for len(ids) > 0 {
		bunch.id = index.getBunchID(ids[0])
		end := 1
		for end < len(ids) && index.getBunchID(ids[end]) == bunch.id {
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
		bunch.idRefs, err = binary.DecodeIDRefsBunch(data, bunch.idRefs)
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
		entry := bunch.getCreate(id)
		before := len(entry.Refs)
		entry.Add(ref)
		if len(entry.Refs) != before {
			changed = true
		}
	}
	if !changed {
		return nil
	}
	data := binary.MarshalIDRefsBunch2(bunch.idRefs, bytePool.get())
	defer bytePool.release(data)
	return index.put(key, data)
}

func (index *bunchRefCache) DeleteRef(id, ref int64) error {
	if index.linearImport {
		panic("programming error: delete not supported in linearImport mode")
	}
	index.updateMu.Lock()
	defer index.updateMu.Unlock()

	keyBuf := idToKeyBuf(index.getBunchID(id))

	data, err := index.get(keyBuf)
	if err != nil {
		return err
	}

	if data != nil {
		idRefs := idRefsPool.get()
		defer idRefsPool.release(idRefs)
		idRefs, err = binary.DecodeIDRefsBunch(data, idRefs)
		if err != nil {
			return index.storeError("decoding index", err)
		}
		idRefBunch := idRefBunch{index.getBunchID(id), idRefs}
		idRef := idRefBunch.get(id)
		if idRef != nil {
			idRef.Delete(ref)
			data := bytePool.get()
			defer bytePool.release(data)
			data = binary.MarshalIDRefsBunch2(idRefs, data)
			return index.put(keyBuf, data)
		}
	}
	return nil
}

func (index *bunchRefCache) Delete(id int64) error {
	if index.linearImport {
		panic("programming error: delete not supported in linearImport mode")
	}
	index.updateMu.Lock()
	defer index.updateMu.Unlock()

	keyBuf := idToKeyBuf(index.getBunchID(id))

	data, err := index.get(keyBuf)
	if err != nil {
		return err
	}

	if data != nil {
		idRefs := idRefsPool.get()
		defer idRefsPool.release(idRefs)
		idRefs, err = binary.DecodeIDRefsBunch(data, idRefs)
		if err != nil {
			return index.storeError("decoding index", err)
		}
		idRefBunch := idRefBunch{index.getBunchID(id), idRefs}
		idRef := idRefBunch.get(id)
		if idRef != nil {
			idRef.Refs = []int64{}
			data := bytePool.get()
			defer bytePool.release(data)
			data = binary.MarshalIDRefsBunch2(idRefs, data)
			return index.put(keyBuf, data)
		}
	}
	return nil
}

func (index *CoordsRefIndex) AddFromWay(way *osm.Way) error {
	if index.linearImport {
		for _, node := range way.Nodes {
			select {
			case index.addc <- idRef{id: node.ID, ref: way.ID}:
			case <-index.ctx.Done():
				return context.Cause(index.ctx)
			}
		}
		return nil
	}
	ids := make([]int64, len(way.Nodes))
	for i, node := range way.Nodes {
		ids[i] = node.ID
	}
	return index.addRefs(ids, way.ID)
}

func (index *CoordsRefIndex) DeleteFromWay(way *osm.Way) error {
	if index.linearImport {
		panic("programming error: delete not supported in linearImport mode")
	}
	for _, node := range way.Nodes {
		if err := index.DeleteRef(node.ID, way.ID); err != nil {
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
		if index.linearImport {
			select {
			case index.addc <- idRef{id: member.ID, ref: relID}:
			case <-index.ctx.Done():
				return context.Cause(index.ctx)
			}
		} else {
			ids = append(ids, member.ID)
		}
	}
	return index.addRefs(ids, relID)
}

// StartLinearImport batches writes to the way and coordinate indexes. Workers
// report their first write failure to the import, even if no more refs are added.
func (c *DiffCache) StartLinearImport(onError func(error)) {
	for _, index := range []*bunchRefCache{c.Ways.bunchRefCache, c.Coords.bunchRefCache} {
		index.onError = onError
		index.SetLinearImport(true)
	}
}

// SetLinearImport optimizes the cache for write operations.
// Get/Delete operations will panic during linear import.
func (index *bunchRefCache) SetLinearImport(val bool) error {
	if val == index.linearImport {
		// already in this mode
		return nil
	}
	if val {
		index.ctx, index.fail = context.WithCancelCause(context.Background())
		index.write = make(chan idRefBunches, 2)
		index.addc = make(chan idRef, 1024)
		index.buffer = make(idRefBunches, bufferSize)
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

func (index *bunchRefCache) writer() {
	for buffer := range index.write {
		if index.ctx.Err() != nil {
			continue
		}
		if err := index.writeRefs(buffer); err != nil {
			index.fail(err)
			if index.onError != nil {
				index.onError(err)
			}
		}
	}
	index.waitWrite.Done()
}

func (index *bunchRefCache) dispatch() {
	for idRef := range index.addc {
		index.buffer.add(index.getBunchID(idRef.id), idRef.id, idRef.ref)
		if len(index.buffer) >= bufferSize {
			index.write <- index.buffer
			select {
			case index.buffer = <-idRefBunchesPool:
			default:
				index.buffer = make(idRefBunches, bufferSize)
			}
		}
	}
	if len(index.buffer) > 0 {
		index.write <- index.buffer
		index.buffer = nil
	}
	index.waitAdd.Done()
}

type loadBunchItem struct {
	bunchID int64
	bunch   idRefBunch
}

type writeBunchItem struct {
	bunchIDBuf []byte
	data       []byte
	err        error
}

func (index *bunchRefCache) writeRefs(idRefs idRefBunches) error {
	batch := levigo.NewWriteBatch()
	defer batch.Close()

	wg := sync.WaitGroup{}
	putc := make(chan writeBunchItem)
	loadc := make(chan loadBunchItem)

	for i := 0; i < runtime.NumCPU(); i++ {
		wg.Go(func() {
			for item := range loadc {
				keyBuf := idToKeyBuf(item.bunchID)
				data, err := index.loadMergeMarshal(keyBuf, item.bunch.idRefs)
				putc <- writeBunchItem{keyBuf, data, err}
			}
		})
	}

	go func() {
		for bunchID, bunch := range idRefs {
			loadc <- loadBunchItem{bunchID, bunch}
		}
		close(loadc)
		wg.Wait()
		close(putc)
	}()

	var firstErr error
	for item := range putc {
		if item.err != nil {
			if firstErr == nil {
				firstErr = item.err
			}
			continue
		}
		batch.Put(item.bunchIDBuf, item.data)
		bytePool.release(item.data)
	}

	clear(idRefs)
	select {
	case idRefBunchesPool <- idRefs:
	default:
	}
	if firstErr != nil {
		return firstErr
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
func (index *bunchRefCache) loadMergeMarshal(keyBuf []byte, newBunch []element.IDRefs) ([]byte, error) {
	data, err := index.get(keyBuf)
	if err != nil {
		return nil, err
	}

	var bunch []element.IDRefs

	if data != nil {
		bunch = idRefsPool.get()
		defer idRefsPool.release(bunch)
		bunch, err = binary.DecodeIDRefsBunch(data, bunch)
		if err != nil {
			return nil, index.storeError("decoding index", err)
		}
	}

	if bunch == nil {
		bunch = newBunch
	} else {
		bunch = mergeBunch(bunch, newBunch)
	}

	data = bytePool.get()
	data = binary.MarshalIDRefsBunch2(bunch, data)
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
