package geom

import (
	"errors"
	"math"

	osm "github.com/omniscale/go-osm/v3"
	"github.com/omniscale/imposm3/geom/geojson"
	"github.com/omniscale/imposm3/geom/geos"
)

type GeometryError struct {
	message string
	level   int
}

type Geometry struct {
	Geom *geos.Geom
	EWKB []byte
	// RowContext is the writer goroutine's GEOS handle, borrowed during row
	// evaluation. Standalone callers may leave it nil.
	RowContext *geos.Geos
}

func (e *GeometryError) Error() string {
	return e.message
}

func (e *GeometryError) Level() int {
	return e.level
}

func newGeometryError(message string, level int) *GeometryError {
	return &GeometryError{message, level}
}

var (
	ErrorOneNodeWay = newGeometryError("need at least two separate nodes for way", 0)
	ErrorNoRing     = newGeometryError("linestrings do not form ring", 0)
)

func Point(g *geos.Geos, node osm.Node) (*geos.Geom, error) {
	geom := g.Point(node.X, node.Y)
	if geom == nil {
		return nil, newGeometryError("couldn't create point", 1)
	}
	g.DestroyLater(geom)
	return geom, nil
}

func coordsEqual(a, b osm.Coord) bool {
	if d := a.X - b.X; math.Abs(d) < 1e-9 {
		if d := a.Y - b.Y; math.Abs(d) < 1e-9 {
			return true
		}
	}
	return false
}

func unduplicateCoords(coords []osm.Coord) []osm.Coord {
	if len(coords) < 2 {
		return coords
	}
	foundDup := false
	for i := 1; i < len(coords); i++ {
		if coordsEqual(coords[i-1], coords[i]) {
			foundDup = true
			break
		}
	}
	if !foundDup {
		return coords
	}

	result := make([]osm.Coord, 0, len(coords))
	result = append(result, coords[0])
	for i := 1; i < len(coords); i++ {
		if coordsEqual(coords[i-1], coords[i]) {
			continue
		}
		result = append(result, coords[i])
	}
	return result
}

func LineString(g *geos.Geos, coords []osm.Coord) (*geos.Geom, error) {
	coords = unduplicateCoords(coords)
	if len(coords) < 2 {
		return nil, ErrorOneNodeWay
	}

	coordSeq, err := g.CoordSeqFromXY(coords)
	if err != nil {
		return nil, err
	}
	geom, err := coordSeq.AsLineString(g)
	if err != nil {
		return nil, err
	}
	g.DestroyLater(geom)
	return geom, nil
}

func Polygon(g *geos.Geos, coords []osm.Coord) (*geos.Geom, error) {
	coords = unduplicateCoords(coords)
	if len(coords) < 4 {
		return nil, ErrorNoRing
	}

	coordSeq, err := g.CoordSeqFromXY(coords)
	if err != nil {
		return nil, err
	}
	ring, err := coordSeq.AsLinearRing(g)
	if err != nil {
		return nil, err
	}

	geom := g.Polygon(ring, nil)
	if geom == nil {
		return nil, errors.New("unable to create polygon")
	}
	g.DestroyLater(geom)
	return geom, nil
}

func AsGeomElement(g *geos.Geos, geom *geos.Geom) (Geometry, error) {
	if geom == nil {
		return Geometry{}, errors.New("missing geometry")
	}
	ewkb := g.AsEWKB(geom)
	if len(ewkb) == 0 {
		return Geometry{}, errors.New("could not create EWKB")
	}
	return Geometry{Geom: geom, EWKB: ewkb}, nil
}

func geosRing(g *geos.Geos, ls geojson.LineString) (*geos.Geom, error) {
	xy := make([]osm.Coord, len(ls))
	for i, p := range ls {
		xy[i] = osm.Coord{X: p.Long, Y: p.Lat}
	}
	coordSeq, err := g.CoordSeqFromXY(xy)
	if err != nil {
		return nil, err
	}
	return coordSeq.AsLinearRing(g)
}

// PolygonFromGeoJSON constructs an owned GEOS polygon.
func PolygonFromGeoJSON(g *geos.Geos, polygon geojson.Polygon) (*geos.Geom, error) {
	if len(polygon) == 0 {
		return nil, errors.New("empty polygon")
	}

	shell, err := geosRing(g, polygon[0])
	if err != nil {
		return nil, err
	}

	holes := make([]*geos.Geom, len(polygon)-1)

	for i, ls := range polygon[1:] {
		hole, err := geosRing(g, ls)
		if err != nil {
			g.Destroy(shell)
			g.DestroyAll(holes[:i])
			return nil, err
		}
		holes[i] = hole
	}

	geom := g.Polygon(shell, holes)
	if geom == nil {
		return nil, errors.New("unable to create polygon")
	}
	return geom, nil
}
