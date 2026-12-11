package limit

import (
	"errors"
	"math"
	"os"
	"strings"
	"sync"

	geomp "github.com/omniscale/imposm3/geom"
	"github.com/omniscale/imposm3/geom/geojson"
	"github.com/omniscale/imposm3/geom/geos"
	"github.com/omniscale/imposm3/log"
	"github.com/omniscale/imposm3/proj"
)

// Tile bbox into multiple sub-boxes, each of `width` size.

// >>> list(tile_bbox((-1, 1, 0.49, 1.51), 0.5)) #doctest: +NORMALIZE_WHITESPACE
// [(-1.0, 1.0, -0.5, 1.5),
//
//	(-1.0, 1.5, -0.5, 2.0),
//	(-0.5, 1.0, 0.0, 1.5),
//	(-0.5, 1.5, 0.0, 2.0),
//	(0.0, 1.0, 0.5, 1.5),
//	(0.0, 1.5, 0.5, 2.0)]
func tileBounds(bounds geos.Bounds, width float64) []geos.Bounds {
	var results []geos.Bounds
	minX := math.Floor(bounds.MinX/width) * width
	minY := math.Floor(bounds.MinY/width) * width
	maxX := math.Ceil(bounds.MaxX/width) * width
	maxY := math.Ceil(bounds.MaxY/width) * width

	xSteps := math.Ceil((maxX - minX) / width)
	ySteps := math.Ceil((maxY - minY) / width)

	for x := 0; x < int(xSteps); x++ {
		for y := 0; y < int(ySteps); y++ {
			results = append(results, geos.Bounds{
				MinX: minX + float64(x)*width,
				MinY: minY + float64(y)*width,
				MaxX: minX + float64(x+1)*width,
				MaxY: minY + float64(y+1)*width,
			})
		}
	}
	return results
}

func splitParams(bounds geos.Bounds, maxGrids int, minGridWidth float64) (float64, float64) {
	width := bounds.MaxX - bounds.MinX
	height := bounds.MaxY - bounds.MinY

	gridWidthX := minGridWidth
	gridWidthY := minGridWidth
	if width/gridWidthX > float64(maxGrids) {
		gridWidthX = width / float64(maxGrids)
	}
	if height/gridWidthY > float64(maxGrids) {
		gridWidthY = height / float64(maxGrids)
	}

	gridWidth := math.Max(gridWidthX, gridWidthY)
	currentWidth := gridWidth

	for currentWidth <= width/2 {
		currentWidth *= 2
	}
	return gridWidth, currentWidth
}

func splitPolygonAtAutoGrid(g *geos.Geos, geom *geos.Geom, minGridWidth float64) ([]*geos.Geom, error) {
	geomBounds := g.Bounds(geom)
	if geomBounds == geos.NilBounds {
		return nil, errors.New("couldn't create bounds for geom")
	}
	gridWidth, currentGridWidth := splitParams(geomBounds, 32, minGridWidth)
	return splitPolygonAtGrid(g, geom, gridWidth, currentGridWidth)
}

func splitPolygonAtGrid(g *geos.Geos, geom *geos.Geom, gridWidth, currentGridWidth float64) (_ []*geos.Geom, err error) {
	var result []*geos.Geom
	defer func() {
		if err != nil {
			g.DestroyAll(result)
		}
	}()
	geomBounds := g.Bounds(geom)
	if geomBounds == geos.NilBounds {
		return nil, errors.New("couldn't create bounds for geom")
	}
	for _, bounds := range tileBounds(geomBounds, currentGridWidth) {
		clipGeom := g.BoundsPolygon(bounds)
		if clipGeom == nil {
			return nil, errors.New("couldn't create bounds polygon")
		}
		part := g.Intersection(geom, clipGeom)
		g.Destroy(clipGeom)
		if part == nil {
			return nil, errors.New("couldn't create intersection")
		}
		if g.IsEmpty(part) || !strings.HasSuffix(g.Type(part), "Polygon") {
			g.Destroy(part)
			continue
		}
		if gridWidth >= currentGridWidth {
			result = append(result, part)
			continue
		}
		moreParts, err := splitPolygonAtGrid(g, part, gridWidth, currentGridWidth/2)
		g.Destroy(part)
		if err != nil {
			return nil, err
		}
		result = append(result, moreParts...)
	}
	return result, nil
}

type indexedPart struct {
	mu   sync.Mutex
	geom *geos.Geom
}

type Limiter struct {
	// for quick intersections of small geometries
	index *geos.Index
	parts []indexedPart
	// for direct intersections of large geometries
	geom *geos.Geom
	// for quick contains checks
	geomPrep   *geos.PreparedGeom
	geomPrepMu sync.Mutex

	// bufferedXxx for diff elements
	// (we keep more data at the boundary to be able to build
	// geometries that intersects the limitto geometry)

	// for quick coarse contains checks
	bufferedBbox geos.Bounds
	// for quick contains checks
	bufferedGeom   *geos.Geom
	bufferedPrep   *geos.PreparedGeom
	bufferedPrepMu sync.Mutex
}

// NewFromGeoJSON builds a limiter. Call Close after its last use.
func NewFromGeoJSON(source string, buffer float64, targetSRID int) (_ *Limiter, err error) {
	f, err := os.Open(source)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	features, err := geojson.ParseGeoJSON(f)
	if err != nil {
		return nil, err
	}

	g := geos.NewGeos()
	defer g.Finish()

	l := &Limiter{index: g.CreateIndex()}
	var bufferedPolygons, polygons []*geos.Geom
	defer func() {
		if err != nil {
			l.destroy(g)
			g.DestroyAll(bufferedPolygons)
			g.DestroyAll(polygons)
		}
	}()

	if buffer != 0 {
		for _, feature := range features {
			geom, err := geomp.PolygonFromGeoJSON(g, feature.Polygon)
			if err != nil {
				return nil, err
			}
			simplified := g.SimplifyPreserveTopology(geom, 0.01)
			g.Destroy(geom)
			if simplified == nil {
				return nil, errors.New("couldn't simplify limitto")
			}
			buffered := g.Buffer(simplified, buffer)
			g.Destroy(simplified)
			if buffered == nil {
				return nil, errors.New("couldn't buffer limitto")
			}
			// buffered gets destroyed in UnionPolygons
			bufferedPolygons = append(bufferedPolygons, buffered)
		}
	}
	for _, feature := range features {
		if targetSRID != 4326 {
			// transforms polygon in-place
			transformPolygon(feature.Polygon, targetSRID)
		}
		geom, err := geomp.PolygonFromGeoJSON(g, feature.Polygon)
		if err != nil {
			return nil, err
		}

		polygons = append(polygons, geom)

		minGridWidth := 50000.0
		if targetSRID == 4326 {
			minGridWidth = 0.5
		}
		parts, err := splitPolygonAtAutoGrid(g, geom, minGridWidth)

		if err != nil {
			return nil, err
		}
		for _, part := range parts {
			g.IndexAdd(l.index, part)
			l.parts = append(l.parts, indexedPart{geom: part})
		}
	}

	if len(bufferedPolygons) > 0 {
		union := g.UnionPolygons(bufferedPolygons)
		bufferedPolygons = nil // UnionPolygons consumes its inputs
		if union == nil {
			return nil, errors.New("unable to union limitto polygons")
		}
		l.bufferedGeom = g.SimplifyPreserveTopology(union, 0.05)
		g.Destroy(union)
		if l.bufferedGeom == nil {
			return nil, errors.New("unable to simplify limitto polygons")
		}
		l.bufferedBbox = g.Bounds(l.bufferedGeom)
		l.bufferedPrep = g.Prepare(l.bufferedGeom)
		if l.bufferedPrep == nil {
			return nil, errors.New("unable to prepare limitto polygons")
		}
	}
	l.geom = g.UnionPolygons(polygons)
	polygons = nil
	if l.geom == nil {
		return nil, errors.New("unable to union limitto polygons")
	}
	l.geomPrep = g.Prepare(l.geom)
	if l.geomPrep == nil {
		return nil, errors.New("unable to prepare limitto polygons")
	}
	return l, nil
}

// Close releases the limiter after all readers and writers have stopped.
func (l *Limiter) Close() {
	g := geos.NewGeos()
	defer g.Finish()
	l.destroy(g)
}

func (l *Limiter) destroy(g *geos.Geos) {
	g.PreparedDestroy(l.geomPrep)
	g.PreparedDestroy(l.bufferedPrep)
	g.Destroy(l.geom)
	g.Destroy(l.bufferedGeom)
	g.DestroyIndex(l.index)
	for i := range l.parts {
		g.Destroy(l.parts[i].geom)
	}
	l.parts = nil
}

func filterGeometryByType(g *geos.Geos, geom *geos.Geom, targetType string) []*geos.Geom {
	// Filter (multi)geometry for compatible `geom_type`,
	// because we can't insert points into linestring tables for example

	geomType := g.Type(geom)

	if geomType == targetType {
		// same type is fine
		return []*geos.Geom{geom}
	}
	if geomType == "Polygon" && targetType == "MultiPolygon" {
		// multipolygon mappings also support polygons
		return []*geos.Geom{geom}
	}
	if geomType == "MultiPolygon" && targetType == "Polygon" {
		// polygon mappings should also support multipolygons
		return []*geos.Geom{geom}
	}

	if g.NumGeoms(geom) >= 1 {
		// GeometryCollection or MultiLineString? return list of geometries
		var geoms []*geos.Geom
		for _, part := range g.Geoms(geom) {
			// only parts with same type
			if g.Type(part) == targetType {
				geoms = append(geoms, g.Clone(part))
			}
		}
		g.Destroy(geom)
		if len(geoms) != 0 {
			return geoms
		}
		return []*geos.Geom{}
	}
	g.Destroy(geom)
	return []*geos.Geom{}
}

// Clip returns geom (in targetSRID) clipped to the LimitTo geometry.
// Returns nil if geom is outside of the LimitTo geometry.
// Returns only similar geometry types (e.g. clipped Polygon will return
// one or more Polygons, but no LineString or Point, etc.)
func (l *Limiter) Clip(geom *geos.Geom) ([]*geos.Geom, error) {
	g := geos.NewGeos()
	defer g.Finish()
	return l.ClipWithContext(g, geom)
}

// ClipWithContext clips geom using the caller's GEOS handle. A fully contained
// geometry is returned as-is. The caller owns any newly created parts.
func (l *Limiter) ClipWithContext(g *geos.Geos, geom *geos.Geom) ([]*geos.Geom, error) {
	// check if geom is completely contained
	l.geomPrepMu.Lock()
	if g.PreparedContains(l.geomPrep, geom) {
		l.geomPrepMu.Unlock()
		return []*geos.Geom{geom}, nil
	}
	l.geomPrepMu.Unlock()

	// we have intersections, query index to get intersecting parts
	hits := g.IndexQuery(l.index, geom)

	geomType := g.Type(geom)

	// too many intersecting parts, it probably faster to
	// intersect with the original geometry
	if len(hits) > 50 {
		l.geomPrepMu.Lock()
		newPart := g.Intersection(l.geom, geom)
		l.geomPrepMu.Unlock()
		if newPart == nil {
			return nil, nil
		}
		newParts := filterGeometryByType(g, newPart, geomType)
		return mergeGeometries(g, newParts, geomType), nil
	}

	var intersections []*geos.Geom
	// intersect with each part...
	for _, hit := range hits {
		part := &l.parts[hit]
		part.mu.Lock()
		newPart := g.Intersection(part.geom, geom)
		part.mu.Unlock()
		if newPart == nil {
			continue
		}
		newParts := filterGeometryByType(g, newPart, geomType)
		intersections = append(intersections, newParts...)
	}
	// and merge parts back to our clipped intersection
	return mergeGeometries(g, intersections, geomType), nil
}

// IntersectsBuffer returns true if the point (EPSG:4326) intersects the buffered
// LimitTo geometry.
func (l *Limiter) IntersectsBuffer(g *geos.Geos, x, y float64) bool {
	if l.bufferedPrep == nil {
		return true
	}
	if x < l.bufferedBbox.MinX ||
		y < l.bufferedBbox.MinY ||
		x > l.bufferedBbox.MaxX ||
		y > l.bufferedBbox.MaxY {
		return false
	}
	p := g.Point(x, y)
	if p == nil {
		return false
	}
	defer g.Destroy(p)

	l.bufferedPrepMu.Lock()
	defer l.bufferedPrepMu.Unlock()
	return g.PreparedIntersects(l.bufferedPrep, p)
}

func flattenPolygons(g *geos.Geos, geoms []*geos.Geom) []*geos.Geom {
	var result []*geos.Geom
	for _, geom := range geoms {
		if g.Type(geom) == "MultiPolygon" {
			for _, part := range g.Geoms(geom) {
				result = append(result, g.Clone(part))
			}
			g.Destroy(geom)
		} else if g.Type(geom) == "Polygon" {
			result = append(result, geom)
		} else {
			log.Printf("[warn] Unexpected geometry type in flattenPolygons: %s", g.Type(geom))
			g.Destroy(geom)
		}
	}
	return result
}

func flattenLineStrings(g *geos.Geos, geoms []*geos.Geom) []*geos.Geom {
	var result []*geos.Geom
	for _, geom := range geoms {
		if g.Type(geom) == "MultiLineString" {
			for _, part := range g.Geoms(geom) {
				result = append(result, g.Clone(part))
			}
			g.Destroy(geom)
		} else if g.Type(geom) == "LineString" {
			result = append(result, geom)
		} else {
			log.Printf("[warn] Unexpected geometry type in flattenLineStrings: %s", g.Type(geom))
			g.Destroy(geom)
		}
	}
	return result
}

func filterInvalidLineStrings(g *geos.Geos, geoms []*geos.Geom) []*geos.Geom {
	var result []*geos.Geom
	for _, geom := range geoms {
		if g.Length(geom) > 1e-9 {
			result = append(result, geom)
		} else {
			g.Destroy(geom)
		}
	}
	return result
}

// mergeGeometries
func mergeGeometries(g *geos.Geos, geoms []*geos.Geom, geomType string) []*geos.Geom {
	// intersections from multiple sub-polygons
	// try to merge them back to a single geometry
	if strings.HasSuffix(geomType, "Polygon") {
		polygons := flattenPolygons(g, geoms)
		polygon := g.UnionPolygons(polygons)
		if polygon == nil {
			return nil
		}
		g.DestroyLater(polygon)
		return []*geos.Geom{polygon}
	} else if strings.HasSuffix(geomType, "LineString") {
		linestrings := flattenLineStrings(g, geoms)
		linestrings = filterInvalidLineStrings(g, linestrings)
		if len(linestrings) == 0 {
			return nil
		}
		union := g.LineMerge(linestrings)
		for _, l := range union {
			g.DestroyLater(l)
		}
		return union
	} else if geomType == "Point" {
		if len(geoms) >= 1 {
			g.DestroyAll(geoms[1:])
			g.DestroyLater(geoms[0])
			return geoms[0:1]
		}
		return nil
	} else {
		panic("unexpected geometry type" + geomType)
	}
}

const maxMercLat = 85.05112877980659

func transformPolygon(p geojson.Polygon, targetSRID int) {
	if targetSRID != 3857 {
		panic("transformation to non-4326/3856 not implemented")
	}
	for _, ls := range p {
		for i := range ls {
			lat := max(-maxMercLat, min(maxMercLat, ls[i].Lat))
			ls[i].Long, ls[i].Lat = proj.WgsToMerc(ls[i].Long, lat)
		}
	}
}
