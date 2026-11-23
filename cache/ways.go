package cache

import (
	"context"

	"github.com/jmhodges/levigo"
	osm "github.com/omniscale/go-osm/v2"
	"github.com/omniscale/imposm3/cache/binary"
)

type WaysCache struct {
	cache
}

func newWaysCache(path string, createIfMissing bool) (*WaysCache, error) {
	cache := WaysCache{}
	cache.options = &globalCacheOptions.Ways
	err := cache.open(path, createIfMissing)
	if err != nil {
		return nil, err
	}
	return &cache, err
}

func (c *WaysCache) PutWay(way *osm.Way) error {
	if way.ID == SKIP {
		return nil
	}
	keyBuf := idToKeyBuf(way.ID)
	data, err := binary.MarshalWay(way)
	if err != nil {
		return err
	}
	return c.put(keyBuf, data)
}

func (c *WaysCache) PutWays(ways []osm.Way) error {
	batch := levigo.NewWriteBatch()
	defer batch.Close()

	for _, way := range ways {
		if way.ID == SKIP {
			continue
		}
		keyBuf := idToKeyBuf(way.ID)
		data, err := binary.MarshalWay(&way)
		if err != nil {
			return err
		}
		batch.Put(keyBuf, data)
	}
	return c.cache.write(batch)
}

func (c *WaysCache) GetWay(id int64) (*osm.Way, error) {
	keyBuf := idToKeyBuf(id)
	data, err := c.get(keyBuf)
	if err != nil {
		return nil, err
	}
	if data == nil {
		return nil, ErrNotFound
	}
	way, err := binary.UnmarshalWay(data)
	if err != nil {
		return nil, c.storeError("decoding way from", err)
	}
	way.ID = id
	return way, nil
}

func (c *WaysCache) DeleteWay(id int64) error {
	keyBuf := idToKeyBuf(id)
	return c.delete(keyBuf)
}

func (c *WaysCache) Iter() chan *osm.Way {
	return c.IterContext(context.Background(), func(err error) { panic(err) })
}

func (c *WaysCache) IterContext(ctx context.Context, fail func(error)) chan *osm.Way {
	return iterate(ctx, fail, &c.cache, 1024, binary.UnmarshalWay, func(e *osm.Way, id int64) { e.ID = id })
}

func (c *WaysCache) FillMembers(members []osm.Member) error {
	if len(members) == 0 {
		return nil
	}
	for i, member := range members {
		if member.Type != osm.WayMember {
			continue
		}
		way, err := c.GetWay(member.ID)
		if err != nil {
			return err
		}
		members[i].Way = way
	}
	return nil
}
