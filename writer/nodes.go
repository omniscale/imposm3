package writer

import (
	"fmt"
	"sync"

	osm "github.com/omniscale/go-osm/v2"
	"github.com/omniscale/imposm3/cache"
	"github.com/omniscale/imposm3/database"
	"github.com/omniscale/imposm3/expire"
	geomp "github.com/omniscale/imposm3/geom"
	"github.com/omniscale/imposm3/geom/geos"

	"github.com/omniscale/imposm3/mapping"
	"github.com/omniscale/imposm3/stats"
)

type NodeWriter struct {
	OsmElemWriter
	nodes        chan *osm.Node
	pointMatcher mapping.NodeMatcher
}

func NewNodeWriter(
	osmCache *cache.OSMCache,
	nodes chan *osm.Node,
	inserter database.Inserter,
	progress *stats.Statistics,
	matcher mapping.NodeMatcher,
	srid int,
) *OsmElemWriter {
	nw := NodeWriter{
		OsmElemWriter: OsmElemWriter{
			osmCache: osmCache,
			progress: progress,
			wg:       &sync.WaitGroup{},
			inserter: inserter,
			srid:     srid,
		},
		pointMatcher: matcher,
		nodes:        nodes,
	}
	nw.OsmElemWriter.writer = &nw
	return &nw.OsmElemWriter
}

func (nw *NodeWriter) loop() {
	geos := geos.NewGeos()
	geos.SetHandleSrid(nw.srid)
	defer geos.Finish()

	for n := range nw.nodes {
		if nw.ctx.Err() != nil {
			continue
		}
		nw.progress.AddNodes(1)
		matches := nw.pointMatcher.MatchNode(n)
		if len(matches) == 0 {
			continue
		}
		nw.NodeToSrid(n)
		inserted, err := nw.buildAndInsert(geos, n, matches)
		if err != nil {
			nw.fail(fmt.Errorf("writing nodes: %w", err))
			continue
		}
		if inserted && nw.expireor != nil {
			expire.ExpireProjectedNode(nw.expireor, *n, nw.srid)
		}
	}
}

func (nw *NodeWriter) buildAndInsert(g *geos.Geos, n *osm.Node, matches []mapping.Match) (bool, error) {
	point, err := geomp.Point(g, *n)
	if err != nil {
		nw.progress.InvalidGeometry()
		logInvalidGeometry(err)
		return false, nil
	}
	defer g.Destroy(point)
	geom, err := geomp.AsGeomElement(g, point)
	if err != nil {
		nw.progress.InvalidGeometry()
		logInvalidGeometry(err)
		return false, nil
	}
	if nw.limiter != nil {
		parts, err := nw.limiter.ClipWithContext(g, point)
		if err != nil {
			nw.progress.InvalidGeometry()
			logInvalidGeometry(err)
			return false, nil
		}
		destroyClippedParts(g, point, parts)
		if len(parts) == 0 {
			nw.progress.OutsideLimit()
			return false, nil
		}
	}
	geom.RowContext = g
	if err := nw.inserter.InsertPoint(n.Element, geom, matches); err != nil {
		return false, err
	}
	return true, nil
}
