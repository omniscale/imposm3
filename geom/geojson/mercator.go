package geojson

import (
	"errors"
	"fmt"

	"github.com/omniscale/imposm3/geom/geos"
	"github.com/omniscale/imposm3/proj"
)

// Latitude of the square Web Mercator tile extent, atan(sinh(pi)) in degrees.
const mercatorMaxLat = 85.0511287798066

func (p *parser) mercatorFeatures(poly Polygon, geom *geos.Geom) ([]Feature, error) {
	bounds := p.g.Bounds(geom)
	if bounds == geos.NilBounds {
		return nil, errors.New("unable to read polygon bounds")
	}
	if bounds.MinY >= mercatorMaxLat || bounds.MaxY <= -mercatorMaxLat {
		p.discarded++
		return nil, nil
	}
	if bounds.MinY >= -mercatorMaxLat && bounds.MaxY <= mercatorMaxLat {
		projected := make(Polygon, len(poly))
		for i, ring := range poly {
			projected[i] = make(LineString, len(ring))
			for j, point := range ring {
				projected[i][j] = mercatorPoint(point.Long, point.Lat)
			}
		}
		return []Feature{{Polygon: projected}}, nil
	}

	// Intersect in degrees so diagonal edges meet the boundary at the right
	// longitude. Clipping can split a polygon or open a hole into the shell.
	extent := p.g.BoundsPolygon(geos.MakeBounds(-180, -mercatorMaxLat, 180, mercatorMaxLat))
	if extent == nil {
		return nil, errors.New("unable to create Web Mercator extent")
	}
	defer p.g.Destroy(extent)
	clipped := p.g.Intersection(geom, extent)
	if clipped == nil {
		return nil, errors.New("unable to clip polygon to Web Mercator extent")
	}
	defer p.g.Destroy(clipped)
	features, err := projectedParts(p.g, clipped)
	if err != nil {
		return nil, err
	}
	if len(features) == 0 {
		p.discarded++
	} else {
		p.clipped++
	}
	return features, nil
}

func mercatorPoint(lon, lat float64) Point {
	x, y := proj.WgsToMerc(lon, lat)
	return Point{Long: x, Lat: y}
}

func projectedParts(g *geos.Geos, geom *geos.Geom) ([]Feature, error) {
	if g.IsEmpty(geom) {
		return nil, nil
	}
	switch kind := g.Type(geom); kind {
	case "Polygon":
		rings, err := g.PolygonRings(geom)
		if err != nil {
			return nil, err
		}
		poly := make(Polygon, len(rings))
		for i, ring := range rings {
			poly[i] = make(LineString, len(ring))
			for j, point := range ring {
				poly[i][j] = mercatorPoint(point.X, point.Y)
			}
		}
		return []Feature{{Polygon: poly}}, nil
	case "MultiPolygon", "GeometryCollection":
		components := g.Geoms(geom)
		if len(components) == 0 {
			return nil, errors.New("unable to read clipped polygon parts")
		}
		var features []Feature
		for _, part := range components {
			parts, err := projectedParts(g, part)
			if err != nil {
				return nil, err
			}
			features = append(features, parts...)
		}
		return features, nil
	case "Point", "MultiPoint", "LineString", "MultiLineString":
		// Contacts along the latitude boundary have no polygonal area.
		return nil, nil
	default:
		return nil, fmt.Errorf("unexpected clipped geometry type %s", kind)
	}
}
