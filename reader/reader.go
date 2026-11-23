package reader

import (
	"context"
	"math"
	"os"
	"runtime"
	"strconv"
	"strings"
	"sync"

	osm "github.com/omniscale/go-osm/v2"
	"github.com/omniscale/go-osm/v2/parser/pbf"
	osmcache "github.com/omniscale/imposm3/cache"
	"github.com/omniscale/imposm3/geom/geos"
	"github.com/omniscale/imposm3/geom/limit"
	"github.com/omniscale/imposm3/log"
	"github.com/omniscale/imposm3/mapping"
	"github.com/omniscale/imposm3/stats"
	"github.com/pkg/errors"
)

var skipCoords, skipNodes, skipWays bool
var nWays, nRels, nNodes, nCoords int64

func init() {
	if os.Getenv("IMPOSM_SKIP_COORDS") != "" {
		skipCoords = true
	}
	if os.Getenv("IMPOSM_SKIP_NODES") != "" {
		skipNodes = true
	}
	if os.Getenv("IMPOSM_SKIP_WAYS") != "" {
		skipWays = true
	}
	if procConf := os.Getenv("IMPOSM_READ_PROCS"); procConf != "" {
		parts := strings.Split(procConf, ":")
		// parts[0] -> nParser, not used
		nRels, _ = strconv.ParseInt(parts[1], 10, 32)
		nWays, _ = strconv.ParseInt(parts[2], 10, 32)
		nNodes, _ = strconv.ParseInt(parts[3], 10, 32)
		nCoords, _ = strconv.ParseInt(parts[3], 10, 32)
	} else {
		_, nRels, nWays, nNodes, nCoords = readersForCpus(runtime.NumCPU())
	}
}

func readersForCpus(cpus int) (int64, int64, int64, int64, int64) {
	cpuf := float64(cpus)
	return int64(math.Ceil(cpuf * 0.75)), int64(math.Ceil(cpuf * 0.25)), int64(math.Ceil(cpuf * 0.25)), int64(math.Ceil(cpuf * 0.25)), int64(math.Ceil(cpuf * 0.25))
}

func ReadPbf(
	filename string,
	cache *osmcache.OSMCache,
	progress *stats.Statistics,
	tagmapping *mapping.Mapping,
	limiter *limit.Limiter,
) error {
	return ReadPbfWithCache(filename, func() (*osmcache.OSMCache, error) { return cache, nil }, progress, tagmapping, limiter)
}

// ReadPbfWithCache opens the destination cache only after validating the PBF header.
func ReadPbfWithCache(
	filename string,
	openCache func() (*osmcache.OSMCache, error),
	progress *stats.Statistics,
	tagmapping *mapping.Mapping,
	limiter *limit.Limiter,
) (retErr error) {
	nodes := make(chan []osm.Node, 4)
	coords := make(chan []osm.Node, 4)
	ways := make(chan []osm.Way, 4)
	relations := make(chan []osm.Relation, 4)

	withLimiter := false
	if limiter != nil {
		withLimiter = true
	}

	config := pbf.Config{
		Coords:    coords,
		Nodes:     nodes,
		Ways:      ways,
		Relations: relations,
	}

	// wait for all coords/nodes to be processed before continuing with
	// ways. required for -limitto checks
	coordsSync := sync.WaitGroup{}
	config.OnFirstWay = func() {
		for i := 0; int64(i) < nCoords; i++ {
			coords <- nil
		}
		for i := 0; int64(i) < nNodes; i++ {
			nodes <- nil
		}
		coordsSync.Wait()
	}

	// wait for all ways to be processed before continuing with
	// relations. required for -limitto checks
	waysSync := sync.WaitGroup{}
	config.OnFirstRelation = func() {
		for i := 0; int64(i) < nWays; i++ {
			ways <- nil
		}
		waysSync.Wait()
	}

	f, err := os.Open(filename)
	if err != nil {
		return errors.Wrap(err, "opening PBF file")
	}
	defer func() {
		if err := f.Close(); err != nil && retErr == nil {
			retErr = errors.Wrap(err, "closing PBF file")
		}
	}()

	ctx, fail := context.WithCancelCause(context.Background())
	defer fail(nil)
	parser := pbf.New(f, config)
	header, err := parser.Header(ctx)
	if err != nil {
		return errors.Wrapf(err, "parsing PBF header in %q", filename)
	}

	cache, err := openCache()
	if err != nil {
		return err
	}
	if header.Time.Unix() != 0 {
		log.Printf("[info] reading %s with data till %v", filename, header.Time.Local())
	}

	waitWriter := sync.WaitGroup{}

	for i := 0; int64(i) < nWays; i++ {
		waysSync.Add(1)
		waitWriter.Go(func() {

			m := tagmapping.WayTagFilter()
		waysLoop:
			for ws := range ways {
				if ws == nil {
					waysSync.Done()
					waysSync.Wait()
					continue
				}
				if skipWays || ctx.Err() != nil {
					continue
				}
				for i := range ws {
					m.Filter(&ws[i].Tags)
					if withLimiter {
						cached, err := cache.Coords.FirstRefIsCached(ws[i].Refs)
						if err != nil {
							fail(errors.Wrapf(err, "checking cached refs of way %d", ws[i].ID))
							continue waysLoop
						}
						if !cached {
							ws[i].ID = osmcache.SKIP
							progress.OutsideLimit()
						}
					}
				}
				err := cache.Ways.PutWays(ws)
				if err != nil {
					fail(errors.Wrap(err, "caching ways"))
					continue
				}
				progress.AddWays(len(ws))
			}

		})
	}

	for i := 0; int64(i) < nRels; i++ {
		waitWriter.Go(func() {

			m := tagmapping.RelationTagFilter()
		relsLoop:
			for rels := range relations {
				if ctx.Err() != nil {
					continue
				}
				numWithTags := 0
				for i := range rels {
					m.Filter(&rels[i].Tags)
					if len(rels[i].Tags) > 0 {
						numWithTags++
					}
					if withLimiter {
						cached, err := cache.FirstMemberIsCached(rels[i].Members)
						if err != nil {
							fail(errors.Wrapf(err, "checking cached members of relation %d", rels[i].ID))
							continue relsLoop
						}
						if !cached {
							progress.OutsideLimit()
							rels[i].ID = osmcache.SKIP
						}
					}
				}
				err := cache.Relations.PutRelations(rels)
				if err != nil {
					fail(errors.Wrap(err, "caching relations"))
					continue
				}
				progress.AddRelations(numWithTags)
			}

		})
	}

	for i := 0; int64(i) < nCoords; i++ {
		coordsSync.Add(1)
		waitWriter.Go(func() {
			for nds := range coords {
				if nds == nil {
					coordsSync.Done()
					coordsSync.Wait()
					continue
				}
				if skipCoords || ctx.Err() != nil {
					continue
				}
				if withLimiter {
					limitNodes(limiter, nds, progress)
				}
				if err := cache.Coords.PutCoords(nds); err != nil {
					fail(errors.Wrap(err, "caching coordinates"))
					continue
				}
				progress.AddCoords(len(nds))
			}
		})
	}

	for i := 0; int64(i) < nNodes; i++ {
		coordsSync.Add(1)
		waitWriter.Go(func() {
			m := tagmapping.NodeTagFilter()
			for nds := range nodes {
				if nds == nil {
					coordsSync.Done()
					coordsSync.Wait()
					continue
				}
				if skipNodes || ctx.Err() != nil {
					continue
				}
				numWithTags := 0
				for i := range nds {
					m.Filter(&nds[i].Tags)
					if len(nds[i].Tags) > 0 {
						numWithTags++
					}
				}
				if withLimiter {
					limitNodes(limiter, nds, nil)
				}
				if _, err := cache.Nodes.PutNodes(nds); err != nil {
					fail(errors.Wrap(err, "caching nodes"))
					continue
				}
				progress.AddNodes(numWithTags)
			}
		})
	}
	if err := parser.Parse(ctx); err != nil {
		fail(err)
	}
	waitWriter.Wait()
	return errors.Wrapf(context.Cause(ctx), "reading PBF %q", filename)
}

// A batch shares one handle across its buffer checks. Idle readers hold no
// native resources, including if the PBF parser leaves its outputs open.
func limitNodes(limiter *limit.Limiter, nodes []osm.Node, progress *stats.Statistics) {
	g := geos.NewGeos()
	defer g.Finish()
	for i := range nodes {
		if !limiter.IntersectsBuffer(g, nodes[i].Long, nodes[i].Lat) {
			nodes[i].ID = osmcache.SKIP
			if progress != nil {
				progress.OutsideLimit()
			}
		}
	}
}
