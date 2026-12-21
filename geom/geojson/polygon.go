package geojson

import (
	"errors"

	osm "github.com/omniscale/go-osm/v3"
	"github.com/omniscale/imposm3/geom/geos"
)

func geosRing(g *geos.Geos, ls LineString) (*geos.Geom, error) {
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

// Geom constructs a GEOS polygon owned by the caller.
func (polygon Polygon) Geom(g *geos.Geos) (*geos.Geom, error) {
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
