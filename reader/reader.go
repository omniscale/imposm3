package reader

import (
	"context"
	"os"
	"runtime"
	"strconv"
	"strings"
	"sync"

	osm "github.com/omniscale/go-osm/v3"
	"github.com/omniscale/go-osm/v3/parser/pbf"
	osmcache "github.com/omniscale/imposm3/cache"
	"github.com/omniscale/imposm3/config"
	"github.com/omniscale/imposm3/geom/geos"
	"github.com/omniscale/imposm3/geom/limit"
	"github.com/omniscale/imposm3/log"
	"github.com/omniscale/imposm3/mapping"
	"github.com/omniscale/imposm3/stats"
	"github.com/pkg/errors"
)

var skipCoords, skipNodes, skipWays bool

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
}

func readPoolSize(workers int) int {
	// Each pool gets half the read setting, rounded up.
	return workers - workers/2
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
) error {
	return ReadPbfWithWorkers(filename, openCache, progress, tagmapping, limiter, 0)
}

// ReadPbfWithWorkers splits the read setting between PBF decoding and cache writing.
func ReadPbfWithWorkers(
	filename string,
	openCache func() (*osmcache.OSMCache, error),
	progress *stats.Statistics,
	tagmapping *mapping.Mapping,
	limiter *limit.Limiter,
	workers int,
) (retErr error) {
	nodes := make(chan []osm.Node, 4)
	coords := make(chan []osm.Node, 4)
	ways := make(chan []osm.Way, 4)
	relations := make(chan []osm.Relation, 4)

	withLimiter := false
	if limiter != nil {
		withLimiter = true
	}

	if workers <= 0 {
		workers = config.WorkerCounts{}.WithDefaults(runtime.GOMAXPROCS(0)).Read
	}
	poolSize := readPoolSize(workers)
	nRels, nWays, nNodes := poolSize, poolSize, poolSize
	if procConf := os.Getenv("IMPOSM_READ_PROCS"); procConf != "" {
		parts := strings.Split(procConf, ":")
		// parts[0] -> nParser, not used
		nRels, _ = strconv.Atoi(parts[1])
		nWays, _ = strconv.Atoi(parts[2])
		nNodes, _ = strconv.Atoi(parts[3])
	}
	nCoords := nNodes

	parserConfig := pbf.Config{
		Concurrency: poolSize,
		Coords:      coords,
		Nodes:       nodes,
		Ways:        ways,
		Relations:   relations,
	}

	// wait for all coords/nodes to be processed before continuing with
	// ways. required for -limitto checks
	coordsSync := sync.WaitGroup{}
	parserConfig.OnFirstWay = func() {
		for range nCoords {
			coords <- nil
		}
		for range nNodes {
			nodes <- nil
		}
		coordsSync.Wait()
	}

	// wait for all ways to be processed before continuing with
	// relations. required for -limitto checks
	waysSync := sync.WaitGroup{}
	parserConfig.OnFirstRelation = func() {
		for range nWays {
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
	parser := pbf.New(f, parserConfig)
	header, err := parser.Header(ctx)
	if err != nil {
		return errors.Wrapf(err, "parsing PBF header in %q", filename)
	}

	cache, err := openCache()
	if err != nil {
		return err
	}
	if header.Time.Unix() != 0 {
		log.Printf("[info] Reading %s with data till %v", filename, header.Time.Local())
	}

	waitWriter := sync.WaitGroup{}

	for range nWays {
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

	for range nRels {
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

	for range nCoords {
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

	for range nNodes {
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
		if !limiter.IntersectsBuffer(g, nodes[i].X, nodes[i].Y) {
			nodes[i].ID = osmcache.SKIP
			if progress != nil {
				progress.OutsideLimit()
			}
		}
	}
}
