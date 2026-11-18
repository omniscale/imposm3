package writer

import (
	"sync"
	"time"

	osm "github.com/omniscale/go-osm"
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
	geos := geosp.NewGeos()
	geos.SetHandleSrid(rw.srid)
	defer geos.Finish()

NextRel:
	for r := range rw.rel {
		rw.progress.AddRelations(1)
		err := rw.osmCache.Ways.FillMembers(r.Members)
		if err != nil {
			if err != cache.ErrNotFound {
				log.Println("[warn]: ", err)
			}
			continue
		}
		for i, m := range r.Members {
			if m.Way == nil {
				continue
			}
			err := rw.osmCache.Coords.FillWay(m.Way)
			if err != nil {
				if err != cache.ErrNotFound {
					log.Println("[warn]: ", err)
				}
				continue NextRel
			}
			rw.NodesToSrid(m.Way.Nodes)
			r.Members[i].Element = &m.Way.Element
		}

		// handleRelation updates r.Members but we need all of them
		// for the diffCache
		allMembers := r.Members

		inserted := false
		indexOnError := false

		switch handleRelationMembers(rw, r, geos) {
		case insertSucceeded:
			inserted = true
		case insertFailed:
			indexOnError = true
		}
		if handleRelation(rw, r, geos) {
			inserted = true
		}
		switch handleMultiPolygon(rw, r, geos) {
		case insertSucceeded:
			inserted = true
		case insertFailed:
			indexOnError = true
		}

		if (inserted || indexOnError) && rw.diffCache != nil {
			// cache even on errors, so that an updated node is able to fix the relation
			rw.addDiffCacheRefs(r.ID, allMembers)
		}
		if inserted && rw.expireor != nil {
			for _, m := range allMembers {
				if m.Way != nil {
					expire.ExpireProjectedNodes(rw.expireor, m.Way.Nodes, rw.srid, true)
				}
			}
		}
	}
}

func (rw *RelationWriter) addDiffCacheRefs(relID int64, members []osm.Member) {
	rw.diffCache.Ways.AddFromMembers(relID, members)
	rw.diffCache.CoordsRel.AddFromMembers(relID, members)
	for _, member := range members {
		if member.Way != nil {
			rw.diffCache.Coords.AddFromWay(member.Way)
		}
	}
}

func handleMultiPolygon(rw *RelationWriter, r *osm.Relation, geos *geosp.Geos) insertStatus {
	matches := rw.polygonMatcher.MatchRelation(r)
	if matches == nil {
		return insertNotMatched
	}

	// prepare relation (build rings)
	prepedRel, err := geomp.PrepareRelation(r, rw.srid, rw.maxGap)
	if err != nil {
		if errl, ok := err.(ErrorLevel); !ok || errl.Level() > 0 {
			log.Println("[warn]: ", err)
		}
		return insertFailed
	}

	// build the multipolygon
	geom, err := prepedRel.Build()
	if geom.Geom != nil {
		defer geos.Destroy(geom.Geom)
	}
	if err != nil {
		if errl, ok := err.(ErrorLevel); !ok || errl.Level() > 0 {
			log.Println("[warn]: ", err)
		}
		return insertFailed
	}

	if rw.limiter != nil {
		start := time.Now()
		parts, err := rw.limiter.Clip(geom.Geom)
		if err != nil {
			log.Println("[warn]: ", err)
			return insertFailed
		}
		defer destroyClippedParts(geos, geom.Geom, parts)
		if duration := time.Since(start); duration > time.Minute {
			log.Printf("[warn]: clipping relation %d to -limitto took %s", r.ID, duration)
		}
		if len(parts) == 0 {
			return insertSkipped
		}
		for _, g := range parts {
			rel := osm.Relation(*r)
			rel.ID = rw.relID(r.ID)
			geom = geomp.Geometry{Geom: g, Wkb: geos.AsEwkbHex(g)}
			err := rw.inserter.InsertPolygon(rel.Element, geom, matches)
			if err != nil {
				if errl, ok := err.(ErrorLevel); !ok || errl.Level() > 0 {
					log.Println("[warn]: ", err)
				}
				continue
			}
		}
	} else {
		rel := osm.Relation(*r)
		rel.ID = rw.relID(r.ID)
		err := rw.inserter.InsertPolygon(rel.Element, geom, matches)
		if err != nil {
			if errl, ok := err.(ErrorLevel); !ok || errl.Level() > 0 {
				log.Println("[warn]: ", err)
			}
			return insertFailed
		}
	}

	return insertSucceeded
}

func handleRelation(rw *RelationWriter, r *osm.Relation, geos *geosp.Geos) bool {
	relMatches := rw.relationMatcher.MatchRelation(r)
	if relMatches == nil {
		return false
	}
	rel := osm.Relation(*r)
	rel.ID = rw.relID(r.ID)
	rw.inserter.InsertPolygon(rel.Element, geomp.Geometry{}, relMatches)
	return true
}

func handleRelationMembers(rw *RelationWriter, r *osm.Relation, geos *geosp.Geos) insertStatus {
	relMemberMatches := rw.relationMemberMatcher.MatchRelation(r)
	if relMemberMatches == nil {
		return insertNotMatched
	}
	for i, m := range r.Members {
		switch m.Type {
		case osm.RelationMember:
			mrel, err := rw.osmCache.Relations.GetRelation(m.ID)
			if err != nil {
				if err != cache.ErrNotFound {
					log.Println("[warn]: ", err)
				}
				return insertFailed
			}
			r.Members[i].Element = &mrel.Element
		case osm.NodeMember:
			nd, err := rw.osmCache.Nodes.GetNode(m.ID)
			if err != nil {
				if err == cache.ErrNotFound {
					nd, err = rw.osmCache.Coords.GetCoord(m.ID)
					if err != nil {
						if err != cache.ErrNotFound {
							log.Println("[warn]: ", err)
						}
						return insertFailed
					}
				} else {
					log.Println("[warn]: ", err)
					return insertFailed
				}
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
			log.Println("[warn]: ", err)
			return insertFailed
		}

		if g == nil {
			g = geos.FromWkt("POLYGON EMPTY")
			if g == nil {
				return insertFailed
			}
		}
		gelem, err := geomp.AsGeomElement(geos, g)
		if err != nil {
			geos.Destroy(g)
			log.Println("[warn]: ", err)
			return insertFailed
		}
		rel := osm.Relation(*r)
		rel.ID = rw.relID(r.ID)
		rw.inserter.InsertRelationMember(rel, m, mi, gelem, relMemberMatches)
		geos.Destroy(g)
	}
	return insertSucceeded
}
