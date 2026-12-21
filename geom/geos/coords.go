package geos

/*
#cgo LDFLAGS: -lgeos_c
#include "geos_c.h"
#include <stdlib.h>
*/
import "C"
import (
	"math"
	"runtime"

	osm "github.com/omniscale/go-osm/v3"
)

type CoordSeq struct {
	v *C.GEOSCoordSequence
}

// PolygonRings copies the exterior ring followed by any holes of a polygon.
func (g *Geos) PolygonRings(polygon *Geom) ([][]osm.Coord, error) {
	defer runtime.KeepAlive(polygon)
	holes := int(C.GEOSGetNumInteriorRings_r(g.v, polygon.v))
	if holes < 0 {
		return nil, Error("unable to read polygon interior rings")
	}
	rings := make([][]osm.Coord, holes+1)
	for i := range rings {
		var ring *C.GEOSGeometry
		if i == 0 {
			ring = C.GEOSGetExteriorRing_r(g.v, polygon.v)
		} else {
			ring = C.GEOSGetInteriorRingN_r(g.v, polygon.v, C.int(i-1))
		}
		if ring == nil {
			return nil, Error("unable to read polygon ring")
		}
		seq := C.GEOSGeom_getCoordSeq_r(g.v, ring)
		var n C.uint
		if seq == nil || C.GEOSCoordSeq_getSize_r(g.v, seq, &n) == 0 || n == 0 {
			return nil, Error("unable to read polygon ring coordinates")
		}
		xy := make([]osm.Coord, n)
		if C.GEOSCoordSeq_copyToBuffer_r(g.v, seq, (*C.double)(&xy[0].X), 0, 0) == 0 {
			return nil, Error("unable to copy polygon ring coordinates")
		}
		rings[i] = xy
	}
	return rings, nil
}

// CoordSeqFromXY copies XY pairs into a two-dimensional GEOS coordinate sequence.
func (g *Geos) CoordSeqFromXY(xy []osm.Coord) (*CoordSeq, error) {
	if uint64(len(xy)) > math.MaxUint32 {
		return nil, CreateError("too many coordinates for CoordSeq")
	}
	var seq *C.GEOSCoordSequence
	if len(xy) == 0 {
		// GEOS 3.10 and 3.11 infer three dimensions from an empty buffer.
		seq = C.GEOSCoordSeq_create_r(g.v, 0, 2)
	} else {
		// GEOS reads each Coord as two consecutive doubles, X then Y.
		seq = C.GEOSCoordSeq_copyFromBuffer_r(g.v, (*C.double)(&xy[0].X), C.uint(len(xy)), 0, 0)
	}
	if seq == nil {
		return nil, CreateError("could not create CoordSeq")
	}
	return &CoordSeq{seq}, nil
}

func (g *CoordSeq) SetXY(handle *Geos, i uint32, x, y float64) error {
	if C.GEOSCoordSeq_setX_r(handle.v, g.v, C.uint(i), C.double(x)) == 0 {
		return Error("unable to SetY")
	}
	if C.GEOSCoordSeq_setY_r(handle.v, g.v, C.uint(i), C.double(y)) == 0 {
		return Error("unable to SetX")
	}
	return nil
}

func (g *CoordSeq) AsPoint(handle *Geos) (*Geom, error) {
	geom := C.GEOSGeom_createPoint_r(handle.v, g.v)
	g.v = nil // consumed by GEOS, including on failure
	if geom == nil {
		return nil, CreateError("unable to create Point")
	}
	return &Geom{v: geom}, nil
}

func (g *CoordSeq) AsLineString(handle *Geos) (*Geom, error) {
	geom := C.GEOSGeom_createLineString_r(handle.v, g.v)
	g.v = nil // consumed by GEOS, including on failure
	if geom == nil {
		return nil, CreateError("unable to create LineString")
	}
	return &Geom{v: geom}, nil
}

func (g *CoordSeq) AsLinearRing(handle *Geos) (*Geom, error) {
	ring := C.GEOSGeom_createLinearRing_r(handle.v, g.v)
	g.v = nil // consumed by GEOS, including on failure
	if ring == nil {
		return nil, CreateError("unable to create LinearRing")
	}
	return &Geom{v: ring}, nil
}

func (g *Geos) DestroyCoordSeq(coordSeq *CoordSeq) {
	if coordSeq.v != nil {
		C.GEOSCoordSeq_destroy_r(g.v, coordSeq.v)
		coordSeq.v = nil
	} else {
		panic("double free?")
	}
}
