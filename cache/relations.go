package cache

import (
	"context"

	"github.com/jmhodges/levigo"
	osm "github.com/omniscale/go-osm/v2"
	"github.com/omniscale/imposm3/cache/binary"
)

type RelationsCache struct {
	cache
}

func newRelationsCache(path string, createIfMissing bool) (*RelationsCache, error) {
	cache := RelationsCache{}
	cache.options = &globalCacheOptions.Relations
	err := cache.open(path, createIfMissing)
	if err != nil {
		return nil, err
	}
	return &cache, err
}

func (p *RelationsCache) PutRelation(relation *osm.Relation) error {
	if relation.ID == SKIP {
		return nil
	}
	keyBuf := idToKeyBuf(relation.ID)
	data, err := binary.MarshalRelation(relation)
	if err != nil {
		return err
	}
	return p.put(keyBuf, data)
}

func (p *RelationsCache) PutRelations(rels []osm.Relation) error {
	batch := levigo.NewWriteBatch()
	defer batch.Close()

	for _, rel := range rels {
		if rel.ID == SKIP {
			continue
		}
		if len(rel.Tags) == 0 {
			continue
		}
		keyBuf := idToKeyBuf(rel.ID)
		data, err := binary.MarshalRelation(&rel)
		if err != nil {
			return err
		}
		batch.Put(keyBuf, data)
	}
	return p.cache.write(batch)
}

func (p *RelationsCache) Iter() chan *osm.Relation {
	return p.IterContext(context.Background(), func(err error) { panic(err) })
}

func (p *RelationsCache) IterContext(ctx context.Context, fail func(error)) chan *osm.Relation {
	return iterate(ctx, fail, &p.cache, 0, binary.UnmarshalRelation, func(e *osm.Relation, id int64) { e.ID = id })
}

func (p *RelationsCache) GetRelation(id int64) (*osm.Relation, error) {
	keyBuf := idToKeyBuf(id)
	data, err := p.get(keyBuf)
	if err != nil {
		return nil, err
	}
	if data == nil {
		return nil, ErrNotFound
	}
	relation, err := binary.UnmarshalRelation(data)
	if err != nil {
		return nil, p.storeError("decoding relation from", err)
	}
	relation.ID = id
	return relation, err
}

func (p *RelationsCache) DeleteRelation(id int64) error {
	keyBuf := idToKeyBuf(id)
	return p.delete(keyBuf)
}
