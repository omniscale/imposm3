package expire

import (
	osm "github.com/omniscale/go-osm/v3"
	"github.com/omniscale/imposm3/proj"
)

type Expireor interface {
	Expire(long, lat float64)
	// Both ordinates are NaN for an unresolved vertex during diff deletion.
	ExpireCoords(coords []osm.Coord, closed bool)
}

func ExpireProjectedCoords(expireor Expireor, coords []osm.Coord, srid int, closed bool) {
	switch srid {
	case 4326:
		expireor.ExpireCoords(coords, closed)
	case 3857:
		wgs := make([]osm.Coord, len(coords))
		for i, nd := range coords {
			wgs[i].X, wgs[i].Y = proj.MercToWgs(nd.X, nd.Y)
		}
		expireor.ExpireCoords(wgs, closed)
	default:
		panic("unsupported srid")
	}
}

func ExpireProjectedNode(expireor Expireor, node osm.Node, srid int) {
	switch srid {
	case 4326:
		expireor.Expire(node.X, node.Y)
	case 3857:
		long, lat := proj.MercToWgs(node.X, node.Y)
		expireor.Expire(long, lat)
	default:
		panic("unsupported srid")
	}
}
