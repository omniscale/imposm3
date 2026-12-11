package writer

import (
	"context"
	"runtime"
	"sync"

	osm "github.com/omniscale/go-osm/v3"
	"github.com/omniscale/imposm3/cache"
	"github.com/omniscale/imposm3/database"
	"github.com/omniscale/imposm3/expire"
	"github.com/omniscale/imposm3/geom"
	"github.com/omniscale/imposm3/geom/geos"
	"github.com/omniscale/imposm3/geom/limit"
	"github.com/omniscale/imposm3/log"
	"github.com/omniscale/imposm3/proj"
	"github.com/omniscale/imposm3/stats"
)

type ErrorLevel interface {
	Level() int
}

type looper interface {
	loop()
}

type insertStatus int

const (
	insertNotMatched insertStatus = iota
	insertFailed
	insertMissingMember
	insertSkipped
	insertSucceeded
)

type OsmElemWriter struct {
	osmCache  *cache.OSMCache
	diffCache *cache.DiffCache
	progress  *stats.Statistics
	inserter  database.Inserter
	wg        *sync.WaitGroup
	limiter   *limit.Limiter
	writer    looper
	srid      int
	expireor  expire.Expireor
	workers   int
	ctx       context.Context
	fail      context.CancelCauseFunc
}

func (writer *OsmElemWriter) newGeos() *geos.Geos {
	g := geos.NewGeos()
	g.SetHandleSrid(writer.srid)
	return g
}

func (writer *OsmElemWriter) SetLimiter(limiter *limit.Limiter) {
	writer.limiter = limiter
}

func (writer *OsmElemWriter) EnableConcurrent() {
	writer.SetWorkers(runtime.GOMAXPROCS(0))
}

func (writer *OsmElemWriter) SetWorkers(workers int) {
	writer.workers = workers
}

func (writer *OsmElemWriter) Start() {
	ctx, cancel := context.WithCancelCause(context.Background())
	writer.StartContext(ctx, cancel)
}

func (writer *OsmElemWriter) StartContext(ctx context.Context, fail context.CancelCauseFunc) {
	writer.ctx, writer.fail = ctx, fail
	for range max(1, writer.workers) {
		writer.wg.Go(writer.writer.loop)
	}
}

func (writer *OsmElemWriter) SetExpireor(exp expire.Expireor) {
	writer.expireor = exp
}

func (writer *OsmElemWriter) Wait() error {
	writer.wg.Wait()
	return context.Cause(writer.ctx)
}

func (writer *OsmElemWriter) CoordsToSrid(coords []osm.Coord) {
	if writer.srid == 4326 {
		return
	}
	if writer.srid != 3857 {
		panic("invalid srid. only 4326 and 3857 are supported")
	}

	for i, nd := range coords {
		coords[i].X, coords[i].Y = proj.WgsToMerc(nd.X, nd.Y)
	}
}

func (writer *OsmElemWriter) NodeToSrid(node *osm.Node) {
	if writer.srid == 4326 {
		return
	}
	if writer.srid != 3857 {
		panic("invalid srid. only 4326 and 3857 are supported")
	}
	node.X, node.Y = proj.WgsToMerc(node.X, node.Y)
}

// Clip returns the input when fully contained. Only newly allocated parts
// are owned in addition to the input.
func destroyClippedParts(g *geos.Geos, input *geos.Geom, parts []*geos.Geom) {
	for _, part := range parts {
		if part != input {
			g.Destroy(part)
		}
	}
}

func insertClippedParts(g *geos.Geos, input geom.Geometry, parts []*geos.Geom, insert func(geom.Geometry) error) (insertStatus, error) {
	if len(parts) == 0 {
		return insertSkipped, nil
	}
	geometries := []geom.Geometry{input}
	if len(parts) != 1 || parts[0] != input.Geom {
		// Encode every part before inserting any rows for this geometry.
		geometries = make([]geom.Geometry, len(parts))
		for i, part := range parts {
			clipped, err := geom.AsGeomElement(g, part)
			if err != nil {
				logInvalidGeometry(err)
				return insertFailed, nil
			}
			clipped.RowContext = g
			geometries[i] = clipped
		}
	}
	for _, geometry := range geometries {
		if err := insert(geometry); err != nil {
			return insertFailed, err
		}
	}
	return insertSucceeded, nil
}

func logInvalidGeometry(err error) {
	if lvl, ok := err.(ErrorLevel); !ok || lvl.Level() > 0 {
		log.Printf("[warn] Invalid geometry: %v", err)
	}
}
