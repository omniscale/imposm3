package writer

import (
	"fmt"
	"sync"
	"time"

	osm "github.com/omniscale/go-osm/v2"
	"github.com/omniscale/imposm3/cache"
	"github.com/omniscale/imposm3/database"
	"github.com/omniscale/imposm3/element"
	"github.com/omniscale/imposm3/expire"
	geomp "github.com/omniscale/imposm3/geom"
	geosp "github.com/omniscale/imposm3/geom/geos"
	"github.com/omniscale/imposm3/log"
	"github.com/omniscale/imposm3/mapping"
	"github.com/omniscale/imposm3/stats"
)

type RelationWriter struct {
	OsmElemWriter
	singleIDSpace         bool
	rel                   chan *osm.Relation
	polygonMatcher        mapping.RelWayMatcher
	relationMatcher       mapping.RelationMatcher
	relationMemberMatcher mapping.RelationMatcher
	maxGap                float64
}

func NewRelationWriter(
	osmCache *cache.OSMCache,
	diffCache *cache.DiffCache,
	singleIDSpace bool,
	rel chan *osm.Relation,
	inserter database.Inserter,
	progress *stats.Statistics,
	matcher mapping.RelWayMatcher,
	relMatcher mapping.RelationMatcher,
	relMemberMatcher mapping.RelationMatcher,
	srid int,
) *OsmElemWriter {
	maxGap := 1e-1 // 0.1m
	if srid == 4326 {
		maxGap = 1e-6 // ~0.1m
	}
	rw := RelationWriter{
		OsmElemWriter: OsmElemWriter{
			osmCache:  osmCache,
			diffCache: diffCache,
			progress:  progress,
			wg:        &sync.WaitGroup{},
			inserter:  inserter,
			srid:      srid,
		},
		singleIDSpace:         singleIDSpace,
		polygonMatcher:        matcher,
		relationMatcher:       relMatcher,
		relationMemberMatcher: relMemberMatcher,
		rel:                   rel,
		maxGap:                maxGap,
	}
	rw.OsmElemWriter.writer = &rw
	return &rw.OsmElemWriter
}

func (rw *RelationWriter) relID(id int64) int64 {
	if !rw.singleIDSpace {
		return -id
	}
	return element.RelIDOffset - id
}

func (rw *RelationWriter) loop() {
	geos := rw.newGeos()
	defer geos.Finish()

	for r := range rw.rel {
		if rw.ctx.Err() != nil {
			continue
		}
		if err := rw.writeRelation(geos, r); err != nil {
			rw.fail(fmt.Errorf("writing relations: %w", err))
		}
	}
}

func (rw *RelationWriter) writeRelation(geos *geosp.Geos, r *osm.Relation) error {
	rw.progress.AddRelations(1)
	relMatches := rw.relationMatcher.MatchRelation(r)
	relMemberMatches := rw.relationMemberMatcher.MatchRelation(r)
	polygonMatches := rw.polygonMatcher.MatchRelation(r)
	if len(relMatches) == 0 && len(relMemberMatches) == 0 && len(polygonMatches) == 0 {
		return nil
	}
	err := rw.osmCache.Ways.FillMembers(r.Members)
	if err != nil {
		if err == cache.ErrNotFound {
			rw.progress.MissingMember()
			return nil
		}
		return err
	}
	for i, m := range r.Members {
		if m.Way == nil {
			continue
		}
		err := rw.osmCache.Coords.FillWay(m.Way)
		if err != nil {
			if err == cache.ErrNotFound {
				rw.progress.MissingMember()
				return nil
			}
			return err
		}
		rw.NodesToSrid(m.Way.Nodes)
		r.Members[i].Element = &m.Way.Element
	}

	// Multipolygon assembly can reduce r.Members. Index every original member.
	allMembers := r.Members

	members, err := handleRelationMembers(rw, r, geos, relMemberMatches)
	if err != nil {
		return err
	}
	if members == insertMissingMember {
		rw.progress.MissingMember()
	}
	inserted := members == insertSucceeded
	if len(relMatches) > 0 {
		rel := r.Element
		rel.ID = rw.relID(r.ID)
		if err := rw.inserter.InsertPolygon(rel, geomp.Geometry{}, relMatches); err != nil {
			return err
		}
		inserted = true
	}
	polygon, err := handleMultiPolygon(rw, r, geos, polygonMatches)
	if err != nil {
		return err
	}
	invalid := members == insertFailed || polygon == insertFailed
	if invalid {
		rw.progress.InvalidGeometry()
	}
	if polygon == insertSkipped {
		rw.progress.OutsideLimit()
	}
	inserted = inserted || polygon == insertSucceeded
	if (inserted || invalid || members == insertMissingMember) && rw.diffCache != nil {
		// A later member update can repair an invalid geometry.
		if err := rw.addDiffCacheRefs(r.ID, allMembers); err != nil {
			return err
		}
	}
	if inserted && rw.expireor != nil {
		for _, m := range allMembers {
			if m.Way != nil {
				expire.ExpireProjectedNodes(rw.expireor, m.Way.Nodes, rw.srid, true)
			}
		}
	}
	return nil
}

func (rw *RelationWriter) addDiffCacheRefs(relID int64, members []osm.Member) error {
	if err := rw.diffCache.Ways.AddFromMembers(relID, members); err != nil {
		return err
	}
	if err := rw.diffCache.CoordsRel.AddFromMembers(relID, members); err != nil {
		return err
	}
	for _, member := range members {
		if member.Way != nil {
			if err := rw.diffCache.Coords.AddFromWay(member.Way); err != nil {
				return err
			}
		}
	}
	return nil
}

func handleMultiPolygon(rw *RelationWriter, r *osm.Relation, geos *geosp.Geos, matches []mapping.Match) (insertStatus, error) {
	if len(matches) == 0 {
		return insertNotMatched, nil
	}

	geom, err := geomp.BuildRelation(geos, r, rw.maxGap)
	if err != nil {
		logInvalidGeometry(err)
		return insertFailed, nil
	}
	defer geos.Destroy(geom.Geom)
	geom.RowContext = geos

	if rw.limiter != nil {
		start := time.Now()
		parts, err := rw.limiter.ClipWithContext(geos, geom.Geom)
		if err != nil {
			logInvalidGeometry(err)
			return insertFailed, nil
		}
		defer destroyClippedParts(geos, geom.Geom, parts)
		if duration := time.Since(start); duration > time.Minute {
			log.Printf("[warn] Clipping relation %d to -limitto took %s", r.ID, duration)
		}
		if len(parts) == 0 {
			return insertSkipped, nil
		}
		for _, g := range parts {
			rel := osm.Relation(*r)
			rel.ID = rw.relID(r.ID)
			geom, err := geomp.AsGeomElement(geos, g)
			if err != nil {
				return insertFailed, err
			}
			geom.RowContext = geos
			err = rw.inserter.InsertPolygon(rel.Element, geom, matches)
			if err != nil {
				return insertFailed, err
			}
		}
	} else {
		rel := osm.Relation(*r)
		rel.ID = rw.relID(r.ID)
		err := rw.inserter.InsertPolygon(rel.Element, geom, matches)
		if err != nil {
			return insertFailed, err
		}
	}

	return insertSucceeded, nil
}

func handleRelationMembers(rw *RelationWriter, r *osm.Relation, geos *geosp.Geos, matches []mapping.Match) (insertStatus, error) {
	if len(matches) == 0 {
		return insertNotMatched, nil
	}
	for i, m := range r.Members {
		switch m.Type {
		case osm.RelationMember:
			mrel, err := rw.osmCache.Relations.GetRelation(m.ID)
			if err != nil {
				if err == cache.ErrNotFound {
					return insertMissingMember, nil
				}
				return insertFailed, err
			}
			r.Members[i].Element = &mrel.Element
		case osm.NodeMember:
			nd, err := rw.osmCache.Nodes.GetNode(m.ID)
			if err == cache.ErrNotFound {
				nd, err = rw.osmCache.Coords.GetCoord(m.ID)
			}
			if err != nil {
				if err == cache.ErrNotFound {
					return insertMissingMember, nil
				}
				return insertFailed, err
			}
			rw.NodeToSrid(nd)
			r.Members[i].Node = nd
			r.Members[i].Element = &nd.Element
		}
	}

	for mi, m := range r.Members {
		var g *geosp.Geom
		var err error
		if m.Node != nil {
			g, err = geomp.Point(geos, *m.Node)
		} else if m.Way != nil {
			g, err = geomp.LineString(geos, m.Way.Nodes)
		}

		if err != nil {
			logInvalidGeometry(err)
			return insertFailed, nil
		}

		if g == nil {
			g = geos.FromWkt("POLYGON EMPTY")
			if g == nil {
				return insertFailed, nil
			}
		}
		gelem, err := geomp.AsGeomElement(geos, g)
		if err != nil {
			geos.Destroy(g)
			logInvalidGeometry(err)
			return insertFailed, nil
		}
		rel := osm.Relation(*r)
		rel.ID = rw.relID(r.ID)
		gelem.RowContext = geos
		err = rw.inserter.InsertRelationMember(rel, m, mi, gelem, matches)
		geos.Destroy(g)
		if err != nil {
			return insertFailed, err
		}
	}
	return insertSucceeded, nil
}
