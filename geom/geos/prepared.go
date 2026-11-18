package geos

/*
#cgo LDFLAGS: -lgeos_c
#include "geos_c.h"
#include <stdlib.h>
*/
import "C"
import "runtime"

type PreparedGeom struct {
	v    *C.GEOSPreparedGeometry
	base *Geom
}

func (g *Geos) Prepare(geom *Geom) *PreparedGeom {
	prep := C.GEOSPrepare_r(g.v, geom.v)
	if prep == nil {
		return nil
	}
	return &PreparedGeom{v: prep, base: geom}
}

func (g *Geos) PreparedContains(a *PreparedGeom, b *Geom) bool {
	defer runtime.KeepAlive(a)
	defer runtime.KeepAlive(b)
	result := C.GEOSPreparedContains_r(g.v, a.v, b.v)
	if result == 1 {
		return true
	}
	// result == 2 -> exception (already logged to console)
	return false
}

func (g *Geos) PreparedIntersects(a *PreparedGeom, b *Geom) bool {
	defer runtime.KeepAlive(a)
	defer runtime.KeepAlive(b)
	result := C.GEOSPreparedIntersects_r(g.v, a.v, b.v)
	if result == 1 {
		return true
	}
	// result == 2 -> exception (already logged to console)
	return false
}

func (g *Geos) PreparedDestroy(geom *PreparedGeom) {
	if geom != nil && geom.v != nil {
		C.GEOSPreparedGeom_destroy_r(g.v, geom.v)
		geom.v = nil
		geom.base = nil
	}
}
