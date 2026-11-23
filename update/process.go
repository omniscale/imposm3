package update

import (
	"compress/gzip"
	"context"
	"io"
	"os"

	"github.com/pkg/errors"

	osm "github.com/omniscale/go-osm"
	"github.com/omniscale/go-osm/parser/diff"
	"github.com/omniscale/imposm3/cache"
	"github.com/omniscale/imposm3/database"
	_ "github.com/omniscale/imposm3/database/postgis"
	"github.com/omniscale/imposm3/expire"
	"github.com/omniscale/imposm3/geom/geos"
	"github.com/omniscale/imposm3/geom/limit"
	"github.com/omniscale/imposm3/log"
	"github.com/omniscale/imposm3/mapping"
	"github.com/omniscale/imposm3/stats"
	"github.com/omniscale/imposm3/writer"
)

func importDiffFile(
	oscFile string,
	db database.FullDB,
	tagmapping *mapping.Mapping,
	srid int,
	geometryLimiter *limit.Limiter,
	expireor expire.Expireor,
	osmCache *cache.OSMCache,
	diffCache *cache.DiffCache,
) (retErr error) {
	diffs := make(chan osm.Diff)
	config := diff.Config{
		Diffs: diffs,
	}

	f, err := os.Open(oscFile)
	if err != nil {
		return errors.Wrap(err, "opening diff file")
	}
	gz, err := gzip.NewReader(f)
	if err != nil {
		f.Close()
		return errors.Wrap(err, "initializing diff parser")
	}

	parser := diff.New(gz, config)
	ctx, cancel := context.WithCancel(context.Background())
	parseDone := make(chan struct{})
	var parseErr error
	go func() {
		defer close(parseDone)
		parseErr = parser.Parse(ctx)
		if parseErr == nil {
			_, parseErr = io.Copy(io.Discard, gz)
		}
	}()
	defer func() {
		cancel()
		closeErr := f.Close() // interrupt any remaining reads on an early return
		<-parseDone
		if err := gz.Close(); err != nil && retErr == nil {
			retErr = errors.Wrap(err, "closing gzip reader")
		}
		if closeErr != nil && retErr == nil {
			retErr = errors.Wrap(closeErr, "closing diff file")
		}
	}()

	db.EnableGeneralizeUpdates()

	deleter := NewDeleter(
		db,
		osmCache,
		diffCache,
		tagmapping.Conf.SingleIDSpace,
		tagmapping.PointMatcher,
		tagmapping.LineStringMatcher,
		tagmapping.PolygonMatcher,
		tagmapping.RelationMatcher,
		tagmapping.RelationMemberMatcher,
	)
	deleter.SetExpireor(expireor)

	parseProgress := stats.NewStatsReporter()
	defer parseProgress.Stop()

	relTagFilter := tagmapping.RelationTagFilter()
	wayTagFilter := tagmapping.WayTagFilter()
	nodeTagFilter := tagmapping.NodeTagFilter()

	nodeIDs := make(map[int64]struct{})
	wayIDs := make(map[int64]struct{})
	relIDs := make(map[int64]struct{})

	step := log.Step("Parsing changes, updating cache and removing elements")

	var g *geos.Geos
	if geometryLimiter != nil {
		g = geos.NewGeos()
		defer g.Finish()
	}

	for elem := range diffs {
		if elem.Rel != nil {
			relTagFilter.Filter(&elem.Rel.Tags)
			parseProgress.AddRelations(1)
		} else if elem.Way != nil {
			wayTagFilter.Filter(&elem.Way.Tags)
			parseProgress.AddWays(1)
		} else if elem.Node != nil {
			nodeTagFilter.Filter(&elem.Node.Tags)
			if len(elem.Node.Tags) > 0 {
				parseProgress.AddNodes(1)
			}
			parseProgress.AddCoords(1)
		}

		// always delete, to prevent duplicate elements from overlap of initial
		// import and diff import
		if err := deleter.Delete(elem); err != nil && err != cache.ErrNotFound {
			return errors.Wrap(err, "deleting changed element")
		}
		if elem.Delete {
			// no new or modified elem -> remove from cache
			if elem.Rel != nil {
				if err := osmCache.Relations.DeleteRelation(elem.Rel.ID); err != nil && err != cache.ErrNotFound {
					return errors.Wrapf(err, "delete relation %d", elem.Rel.ID)
				}
			} else if elem.Way != nil {
				if err := osmCache.Ways.DeleteWay(elem.Way.ID); err != nil && err != cache.ErrNotFound {
					return errors.Wrapf(err, "delete way %d", elem.Way.ID)
				}
				if err := diffCache.Ways.Delete(elem.Way.ID); err != nil && err != cache.ErrNotFound {
					return errors.Wrapf(err, "delete way references %d", elem.Way.ID)
				}
			} else if elem.Node != nil {
				if err := osmCache.Nodes.DeleteNode(elem.Node.ID); err != nil && err != cache.ErrNotFound {
					return errors.Wrapf(err, "delete node %d", elem.Node.ID)
				}
				if err := osmCache.Coords.DeleteCoord(elem.Node.ID); err != nil && err != cache.ErrNotFound {
					return errors.Wrapf(err, "delete coord %d", elem.Node.ID)
				}
			}
		}
		if elem.Modify && elem.Node != nil && elem.Node.Tags == nil {
			// handle modifies where a node drops all tags
			if err := osmCache.Nodes.DeleteNode(elem.Node.ID); err != nil && err != cache.ErrNotFound {
				return errors.Wrapf(err, "delete node %d", elem.Node.ID)
			}
		}
		if elem.Create || elem.Modify {
			if elem.Rel != nil {
				// check if first member is cached to avoid caching
				// unneeded relations (typical outside of our coverage)
				cached, err := osmCache.FirstMemberIsCached(elem.Rel.Members)
				if err != nil {
					return errors.Wrapf(err, "query first member %d", elem.Rel.ID)
				}
				if cached {
					err := osmCache.Relations.PutRelation(elem.Rel)
					if err != nil {
						return errors.Wrapf(err, "put relation %d", elem.Rel.ID)
					}
					relIDs[elem.Rel.ID] = struct{}{}
				} else {
					parseProgress.MissingMember()
				}
			} else if elem.Way != nil {
				// check if first coord is cached to avoid caching
				// unneeded ways (typical outside of our coverage)
				cached, err := osmCache.Coords.FirstRefIsCached(elem.Way.Refs)
				if err != nil {
					return errors.Wrapf(err, "query first ref %d", elem.Way.ID)
				}
				if cached {
					err := osmCache.Ways.PutWay(elem.Way)
					if err != nil {
						return errors.Wrapf(err, "put way %d", elem.Way.ID)
					}
					wayIDs[elem.Way.ID] = struct{}{}
				} else {
					parseProgress.MissingMember()
				}
			} else if elem.Node != nil {
				addNode := true
				if geometryLimiter != nil {
					if !geometryLimiter.IntersectsBuffer(g, elem.Node.Long, elem.Node.Lat) {
						addNode = false
						parseProgress.OutsideLimit()
					}
				}
				if addNode {
					err := osmCache.Nodes.PutNode(elem.Node)
					if err != nil {
						return errors.Wrapf(err, "put node %d", elem.Node.ID)
					}
					err = osmCache.Coords.PutCoords([]osm.Node{*elem.Node})
					if err != nil {
						return errors.Wrapf(err, "put coord %d", elem.Node.ID)
					}
					nodeIDs[elem.Node.ID] = struct{}{}
				}
			}
		}
	}

	// mark member ways from deleted relations for re-insert
	for id := range deleter.DeletedMemberWays() {
		wayIDs[id] = struct{}{}
	}

	parseProgress.Stop()
	step()

	<-parseDone
	if parseErr != nil {
		return errors.Wrapf(parseErr, "parsing diff %s", oscFile)
	}

	step = log.Step("Importing added/modified elements")

	importProgress := stats.NewStatsReporter()
	defer importProgress.Stop()

	// mark depending ways for (re)insert
	for nodeID := range nodeIDs {
		dependers, err := diffCache.Coords.GetRefs(nodeID)
		if err != nil {
			return err
		}
		for _, way := range dependers {
			wayIDs[way] = struct{}{}
		}
	}

	// mark depending relations for (re)insert
	for nodeID := range nodeIDs {
		dependers, err := diffCache.CoordsRel.GetRefs(nodeID)
		if err != nil {
			return err
		}
		for _, rel := range dependers {
			relIDs[rel] = struct{}{}
		}
	}
	for wayID := range wayIDs {
		dependers, err := diffCache.Ways.GetRefs(wayID)
		if err != nil {
			return err
		}
		// mark depending relations for (re)insert
		for _, rel := range dependers {
			relIDs[rel] = struct{}{}
		}
	}

	err = writeDiffElements(db, tagmapping, srid, geometryLimiter, expireor, osmCache, diffCache, importProgress, relIDs, wayIDs, nodeIDs)
	if err != nil {
		return err
	}
	if err := db.GeneralizeUpdates(); err != nil {
		return errors.Wrap(err, "updating generalized tables")
	}

	importProgress.Stop()
	step()

	return nil
}

func writeDiffElements(
	db database.Inserter, tagmapping *mapping.Mapping, srid int,
	geometryLimiter *limit.Limiter, expireor expire.Expireor,
	osmCache *cache.OSMCache, diffCache *cache.DiffCache, importProgress *stats.Statistics,
	relIDs, wayIDs, nodeIDs map[int64]struct{},
) (retErr error) {
	ctx, fail := context.WithCancelCause(context.Background())
	defer fail(nil)
	relations := make(chan *osm.Relation)
	ways := make(chan *osm.Way)
	nodes := make(chan *osm.Node)

	relWriter := writer.NewRelationWriter(osmCache, diffCache,
		tagmapping.Conf.SingleIDSpace,
		relations,
		db, importProgress,
		tagmapping.PolygonMatcher,
		tagmapping.RelationMatcher,
		tagmapping.RelationMemberMatcher,
		srid)
	relWriter.SetLimiter(geometryLimiter)
	relWriter.SetExpireor(expireor)
	relWriter.StartContext(ctx, fail)

	wayWriter := writer.NewWayWriter(osmCache, diffCache,
		tagmapping.Conf.SingleIDSpace,
		ways, db,
		importProgress,
		tagmapping.PolygonMatcher,
		tagmapping.LineStringMatcher,
		srid)
	wayWriter.SetLimiter(geometryLimiter)
	wayWriter.SetExpireor(expireor)
	wayWriter.StartContext(ctx, fail)

	nodeWriter := writer.NewNodeWriter(osmCache, nodes, db,
		importProgress,
		tagmapping.PointMatcher,
		srid)
	nodeWriter.SetLimiter(geometryLimiter)
	nodeWriter.SetExpireor(expireor)
	nodeWriter.StartContext(ctx, fail)

	defer func() {
		if retErr != nil {
			fail(retErr)
		}
		close(relations)
		close(ways)
		close(nodes)

		nodeWriter.Wait()
		relWriter.Wait()
		wayWriter.Wait()
		retErr = context.Cause(ctx)
	}()

	for relID := range relIDs {
		rel, err := osmCache.Relations.GetRelation(relID)
		if err != nil {
			if err != cache.ErrNotFound {
				return errors.Wrapf(err, "fetching cached relation %v", relID)
			}
			importProgress.MissingMember()
			continue
		}
		// insert new relation
		select {
		case relations <- rel:
		case <-ctx.Done():
			return context.Cause(ctx)
		}
	}

	for wayID := range wayIDs {
		way, err := osmCache.Ways.GetWay(wayID)
		if err != nil {
			if err != cache.ErrNotFound {
				return errors.Wrapf(err, "fetching cached way %v", wayID)
			}
			importProgress.MissingMember()
			continue
		}
		// insert new way
		select {
		case ways <- way:
		case <-ctx.Done():
			return context.Cause(ctx)
		}
	}

	for nodeID := range nodeIDs {
		node, err := osmCache.Nodes.GetNode(nodeID)
		if err != nil {
			if err != cache.ErrNotFound {
				return errors.Wrapf(err, "fetching cached node %v", nodeID)
			}
			// missing nodes can still be Coords
			// no `continue` here
		}
		if node != nil {
			// insert new node
			select {
			case nodes <- node:
			case <-ctx.Done():
				return context.Cause(ctx)
			}
		}
	}

	return nil
}
