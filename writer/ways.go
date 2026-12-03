package writer

import (
	"fmt"
	"sync"

	osm "github.com/omniscale/go-osm/v3"
	"github.com/omniscale/imposm3/cache"
	"github.com/omniscale/imposm3/database"
	"github.com/omniscale/imposm3/expire"
	geomp "github.com/omniscale/imposm3/geom"
	"github.com/omniscale/imposm3/geom/geos"

	"github.com/omniscale/imposm3/mapping"
	"github.com/omniscale/imposm3/stats"
)

type WayWriter struct {
	OsmElemWriter
	singleIDSpace  bool
	ways           chan *osm.Way
	lineMatcher    mapping.WayMatcher
	polygonMatcher mapping.WayMatcher
	maxGap         float64
}

func NewWayWriter(
	osmCache *cache.OSMCache,
	diffCache *cache.DiffCache,
	singleIDSpace bool,
	ways chan *osm.Way,
	inserter database.Inserter,
	progress *stats.Statistics,
	polygonMatcher mapping.WayMatcher,
	lineMatcher mapping.WayMatcher,
	srid int,
) *OsmElemWriter {
	maxGap := 1e-1 // 0.1m
	if srid == 4326 {
		maxGap = 1e-6 // ~0.1m
	}
	ww := WayWriter{
		OsmElemWriter: OsmElemWriter{
			osmCache:  osmCache,
			diffCache: diffCache,
			progress:  progress,
			wg:        &sync.WaitGroup{},
			inserter:  inserter,
			srid:      srid,
		},
		singleIDSpace:  singleIDSpace,
		lineMatcher:    lineMatcher,
		polygonMatcher: polygonMatcher,
		ways:           ways,
		maxGap:         maxGap,
	}
	ww.OsmElemWriter.writer = &ww
	return &ww.OsmElemWriter
}

func (ww *WayWriter) wayID(id int64) int64 {
	if !ww.singleIDSpace {
		return id
	}
	return -id
}

func (ww *WayWriter) loop() {
	geos := ww.newGeos()
	defer geos.Finish()
	for w := range ww.ways {
		if ww.ctx.Err() != nil {
			continue
		}
		ww.progress.AddWays(1)
		if err := ww.writeWay(geos, w); err != nil {
			ww.fail(fmt.Errorf("writing ways: %w", err))
		}
	}
}

func (ww *WayWriter) writeWay(g *geos.Geos, w *osm.Way) error {
	if len(w.Tags) == 0 {
		return nil
	}
	lines := ww.lineMatcher.MatchWay(w)
	polygons := ww.polygonMatcher.MatchWay(w)
	if len(lines) == 0 && len(polygons) == 0 {
		return nil
	}
	if err := ww.osmCache.Coords.FillWay(w); err != nil {
		if err == cache.ErrNotFound {
			ww.progress.MissingMember()
			return nil
		}
		return err
	}
	ww.CoordsToSrid(w.Coords)
	line, polygon := insertNotMatched, insertNotMatched
	var err error
	if len(lines) > 0 {
		line, err = ww.buildAndInsert(g, w, lines, false)
		if err != nil {
			return err
		}
	}
	if line != insertFailed && len(polygons) > 0 && w.IsClosed() {
		polygon, err = ww.buildAndInsert(g, w, polygons, true)
		if err != nil {
			return err
		}
	}
	if line == insertSkipped || polygon == insertSkipped {
		ww.progress.OutsideLimit()
	}
	// Invalid geometry still needs dependencies so a later node edit can repair it.
	invalid := line == insertFailed || polygon == insertFailed
	if invalid {
		ww.progress.InvalidGeometry()
	}
	inserted := line == insertSucceeded || polygon == insertSucceeded
	if inserted && !invalid && ww.expireor != nil {
		expire.ExpireProjectedCoords(ww.expireor, w.Coords, ww.srid, polygon == insertSucceeded)
	}
	if (invalid || inserted) && ww.diffCache != nil {
		return ww.diffCache.Coords.AddFromWay(w)
	}
	return nil
}

func (ww *WayWriter) buildAndInsert(
	g *geos.Geos,
	w *osm.Way,
	matches []mapping.Match,
	isPolygon bool,
) (insertStatus, error) {

	// make copy to avoid interference with polygon/linestring matches
	way := osm.Way(*w)
	way.ID = ww.wayID(way.ID)

	var err error
	var geosgeom *geos.Geom

	if isPolygon {
		geosgeom, err = geomp.Polygon(g, way.Coords)
		if err == nil {
			polygon := geosgeom
			geosgeom, err = g.MakeValid(polygon)
			if err != nil {
				g.Destroy(polygon)
			}
		}
	} else {
		geosgeom, err = geomp.LineString(g, way.Coords)
	}
	if err != nil {
		logInvalidGeometry(err)
		return insertFailed, nil
	}

	defer g.Destroy(geosgeom)
	geom, err := geomp.AsGeomElement(g, geosgeom)
	if err != nil {
		logInvalidGeometry(err)
		return insertFailed, nil
	}
	geom.RowContext = g

	insert := ww.inserter.InsertLineString
	if isPolygon {
		insert = ww.inserter.InsertPolygon
	}
	if ww.limiter != nil {
		parts, err := ww.limiter.ClipWithContext(g, geom.Geom)
		if err != nil {
			logInvalidGeometry(err)
			return insertFailed, nil
		}
		defer destroyClippedParts(g, geosgeom, parts)
		return insertClippedParts(g, geom, parts, func(part geomp.Geometry) error {
			return insert(way.Element, part, matches)
		})
	}
	if err := insert(way.Element, geom, matches); err != nil {
		return insertFailed, err
	}
	return insertSucceeded, nil
}
