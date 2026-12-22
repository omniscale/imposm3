package cache

import (
	"context"

	"github.com/jmhodges/levigo"
	osm "github.com/omniscale/go-osm/v3"
	"github.com/omniscale/imposm3/cache/binary"
)

type NodesCache struct {
	cache
}

func newNodesCache(path string, opts openOptions) (*NodesCache, error) {
	cache := NodesCache{}
	cache.options = &globalCacheOptions.Nodes
	cache.format = coordinateFormat
	err := cache.open(path, opts)
	if err != nil {
		return nil, err
	}
	return &cache, err
}

func (p *NodesCache) PutNode(node *osm.Node) error {
	if node.ID == SKIP {
		return nil
	}
	if node.Tags == nil {
		return nil
	}
	keyBuf := idToKeyBuf(node.ID)
	data, err := binary.MarshalNode(node)
	if err != nil {
		return err
	}
	return p.put(keyBuf, data)
}

func (p *NodesCache) PutNodes(nodes []osm.Node) (int, error) {
	batch := levigo.NewWriteBatch()
	defer batch.Close()

	var n int
	for _, node := range nodes {
		if node.ID == SKIP {
			continue
		}
		if len(node.Tags) == 0 {
			continue
		}
		keyBuf := idToKeyBuf(node.ID)
		data, err := binary.MarshalNode(&node)
		if err != nil {
			return 0, err
		}
		batch.Put(keyBuf, data)
		n++
	}
	return n, p.cache.write(batch)
}

func (p *NodesCache) GetNode(id int64) (*osm.Node, error) {
	keyBuf := idToKeyBuf(id)
	data, err := p.get(keyBuf)
	if err != nil {
		return nil, err
	}
	if data == nil {
		return nil, ErrNotFound
	}
	node, err := binary.UnmarshalNode(data)
	if err != nil {
		return nil, p.storeError("decoding node from", err)
	}
	node.ID = id
	return node, nil
}

func (p *NodesCache) DeleteNode(id int64) error {
	keyBuf := idToKeyBuf(id)
	return p.delete(keyBuf)
}

func (p *NodesCache) Iter() chan *osm.Node {
	return p.IterContext(context.Background(), func(err error) { panic(err) })
}

func (p *NodesCache) IterContext(ctx context.Context, fail func(error)) chan *osm.Node {
	return iterate(ctx, fail, &p.cache, 0, binary.UnmarshalNode, func(e *osm.Node, id int64) { e.ID = id })
}
