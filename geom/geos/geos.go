package geos

/*
#cgo LDFLAGS: -lgeos_c
#include "geos_c.h"
#include <stdlib.h>

extern void goLogString(char *msg);
extern void debug_wrap(const char *fmt, ...);
extern GEOSContextHandle_t initGEOS_r_debug();
extern void initGEOS_debug();
*/
import "C"

import (
	"errors"
	"runtime"
	"unsafe"

	"github.com/omniscale/imposm3/log"
)

//export goLogString
func goLogString(msg *C.char) {
	log.Print(C.GoString(msg))
}

// Geos owns a reentrant handle and its cached WKB writer. Use it from one goroutine at a time.
type Geos struct {
	v         C.GEOSContextHandle_t
	srid      int
	wkbwriter *C.GEOSWKBWriter
}

type Geom struct {
	v            *C.GEOSGeometry
	parent       *Geom // borrowed component, kept alive with its owner
	hasFinalizer bool
}

type CreateError string
type Error string

func (e Error) Error() string {
	return string(e)
}

func (e CreateError) Error() string {
	return string(e)
}

func NewGeos() *Geos {
	geos := &Geos{}
	geos.v = C.initGEOS_r_debug()
	return geos
}

func (g *Geos) Finish() {
	if g.v != nil {
		if g.wkbwriter != nil {
			C.GEOSWKBWriter_destroy_r(g.v, g.wkbwriter)
			g.wkbwriter = nil
		}
		C.finishGEOS_r(g.v)
		g.v = nil
	}
}

func init() {
	// The context-free measurement methods use the global GEOS API.
	C.initGEOS_debug()
}

// take transfers ownership to a GEOS constructor or destructor.
func (geom *Geom) take() *C.GEOSGeometry {
	if geom.parent != nil {
		panic("cannot transfer a borrowed GEOS geometry")
	}
	if geom.hasFinalizer {
		runtime.SetFinalizer(geom, nil)
		geom.hasFinalizer = false
	}
	ptr := geom.v
	geom.v = nil
	return ptr
}

func (g *Geos) Destroy(geom *Geom) {
	if geom != nil && geom.v != nil {
		C.GEOSGeom_destroy_r(g.v, geom.take())
	}
}

func (g *Geos) DestroyAll(geoms []*Geom) {
	for _, geom := range geoms {
		g.Destroy(geom)
	}
}

func destroyGeom(geom *Geom) {
	g := NewGeos()
	C.GEOSGeom_destroy_r(g.v, geom.v)
	g.Finish()
}

func (g *Geos) DestroyLater(geom *Geom) {
	if geom.parent != nil {
		panic("cannot finalize a borrowed GEOS geometry")
	}
	if !geom.hasFinalizer {
		runtime.SetFinalizer(geom, destroyGeom)
		geom.hasFinalizer = true
	}
}

func (g *Geos) Clone(geom *Geom) *Geom {
	defer runtime.KeepAlive(geom)
	if geom == nil || geom.v == nil {
		return nil
	}

	result := C.GEOSGeom_clone_r(g.v, geom.v)
	if result == nil {
		return nil
	}
	return &Geom{v: result}
}

func (g *Geos) SetHandleSrid(srid int) {
	g.srid = srid
}

func (g *Geos) NumGeoms(geom *Geom) int32 {
	defer runtime.KeepAlive(geom)
	count := int32(C.GEOSGetNumGeometries_r(g.v, geom.v))
	return count
}

func (g *Geos) NumCoordinates(geom *Geom) int32 {
	defer runtime.KeepAlive(geom)
	count := int32(C.GEOSGetNumCoordinates_r(g.v, geom.v))
	return count
}

func (g *Geos) Geoms(geom *Geom) []*Geom {
	count := g.NumGeoms(geom)
	var result []*Geom
	for i := 0; int32(i) < count; i++ {
		part := C.GEOSGetGeometryN_r(g.v, geom.v, C.int(i))
		if part == nil {
			return nil
		}
		result = append(result, &Geom{v: part, parent: geom})
	}
	return result
}

func (g *Geos) ExteriorRing(geom *Geom) *Geom {
	ring := C.GEOSGetExteriorRing_r(g.v, geom.v)
	if ring == nil {
		return nil
	}
	return &Geom{v: ring, parent: geom}
}

func (g *Geos) BoundsPolygon(bounds Bounds) *Geom {
	coordSeq, err := g.CreateCoordSeq(5, 2)
	if err != nil {
		return nil
	}
	corners := [5][2]float64{
		{bounds.MinX, bounds.MinY}, {bounds.MaxX, bounds.MinY},
		{bounds.MaxX, bounds.MaxY}, {bounds.MinX, bounds.MaxY},
		{bounds.MinX, bounds.MinY},
	}
	for i, xy := range corners {
		if err := coordSeq.SetXY(g, uint32(i), xy[0], xy[1]); err != nil {
			g.DestroyCoordSeq(coordSeq)
			return nil
		}
	}
	geom, err := coordSeq.AsLinearRing(g)
	if err != nil {
		return nil
	}
	return g.Polygon(geom, nil)
}

func (g *Geos) Point(x, y float64) *Geom {
	coordSeq, err := g.CreateCoordSeq(1, 2)
	if err != nil {
		return nil
	}
	if err := coordSeq.SetXY(g, 0, x, y); err != nil {
		g.DestroyCoordSeq(coordSeq)
		return nil
	}
	geom, err := coordSeq.AsPoint(g)
	if err != nil {
		return nil
	}
	return geom
}

func (g *Geos) Polygon(exterior *Geom, interiors []*Geom) *Geom {
	interiorPtr := make([]*C.GEOSGeometry, len(interiors))
	for i, hole := range interiors {
		interiorPtr[i] = hole.take()
	}
	geom := C.GEOSGeom_createPolygon_r(g.v, exterior.take(), unsafe.SliceData(interiorPtr), C.uint(len(interiors)))
	if geom == nil {
		return nil
	}
	err := C.GEOSNormalize_r(g.v, geom)
	if err != 0 {
		C.GEOSGeom_destroy_r(g.v, geom)
		return nil
	}
	return &Geom{v: geom}
}

func (g *Geos) MultiPolygon(polygons []*Geom) *Geom {
	if len(polygons) == 0 {
		return nil
	}
	polygonPtr := make([]*C.GEOSGeometry, len(polygons))
	for i, geom := range polygons {
		polygonPtr[i] = geom.take()
	}
	geom := C.GEOSGeom_createCollection_r(g.v, C.GEOS_MULTIPOLYGON, &polygonPtr[0], C.uint(len(polygons)))
	if geom == nil {
		return nil
	}
	return &Geom{v: geom}
}
func (g *Geos) MultiLineString(lines []*Geom) *Geom {
	if len(lines) == 0 {
		return nil
	}
	linePtr := make([]*C.GEOSGeometry, len(lines))
	for i, geom := range lines {
		linePtr[i] = geom.take()
	}
	geom := C.GEOSGeom_createCollection_r(g.v, C.GEOS_MULTILINESTRING, &linePtr[0], C.uint(len(lines)))
	if geom == nil {
		return nil
	}
	return &Geom{v: geom}
}

func (g *Geos) IsValid(geom *Geom) bool {
	defer runtime.KeepAlive(geom)
	if C.GEOSisValid_r(g.v, geom.v) == 1 {
		return true
	}
	return false
}

func (g *Geos) IsSimple(geom *Geom) bool {
	defer runtime.KeepAlive(geom)
	if C.GEOSisSimple_r(g.v, geom.v) == 1 {
		return true
	}
	return false
}

func (g *Geos) IsEmpty(geom *Geom) bool {
	defer runtime.KeepAlive(geom)
	if C.GEOSisEmpty_r(g.v, geom.v) == 1 {
		return true
	}
	return false
}

func (g *Geos) Type(geom *Geom) string {
	defer runtime.KeepAlive(geom)
	geomType := C.GEOSGeomType_r(g.v, geom.v)
	if geomType == nil {
		return "Unknown"
	}
	defer C.GEOSFree_r(g.v, unsafe.Pointer(geomType))
	return C.GoString(geomType)
}

func (g *Geos) Equals(a, b *Geom) bool {
	defer runtime.KeepAlive(a)
	defer runtime.KeepAlive(b)
	result := C.GEOSEquals_r(g.v, a.v, b.v)
	return result == 1
}

// MakeValid returns the input or an owned replacement. On error the caller still owns the input.
func (g *Geos) MakeValid(geom *Geom) (*Geom, error) {
	if g.IsValid(geom) {
		return geom, nil
	}
	fixed := g.Buffer(geom, 0)
	if fixed == nil {
		return nil, errors.New("Error while fixing geom with buffer(0)")
	}
	g.Destroy(geom)

	return fixed, nil
}

func (g *Geom) Area() float64 {
	defer runtime.KeepAlive(g)
	var area C.double
	if ret := C.GEOSArea(g.v, &area); ret == 1 {
		return float64(area)
	}
	return 0
}

func (g *Geom) Length() float64 {
	defer runtime.KeepAlive(g)
	var length C.double
	if ret := C.GEOSLength(g.v, &length); ret == 1 {
		return float64(length)
	}
	return 0
}

type Bounds struct {
	MinX float64
	MinY float64
	MaxX float64
	MaxY float64
}

func MakeBounds(minx, miny, maxx, maxy float64) Bounds {
	return Bounds{
		MinX: minx,
		MinY: miny,
		MaxX: maxx,
		MaxY: maxy,
	}
}

var NilBounds = Bounds{1e20, 1e20, -1e20, -1e20}

func (g *Geom) Bounds() Bounds {
	defer runtime.KeepAlive(g)
	geom := C.GEOSEnvelope(g.v)
	if geom == nil {
		return NilBounds
	}
	defer C.GEOSGeom_destroy(geom)
	extRing := C.GEOSGetExteriorRing(geom)
	if extRing == nil {
		return NilBounds
	}
	cs := C.GEOSGeom_getCoordSeq(extRing)
	var csLen C.uint
	C.GEOSCoordSeq_getSize(cs, &csLen)
	minx := 1.e+20
	maxx := -1e+20
	miny := 1.e+20
	maxy := -1e+20
	var temp C.double
	for i := 0; i < int(csLen); i++ {
		C.GEOSCoordSeq_getX(cs, C.uint(i), &temp)
		x := float64(temp)
		if x < minx {
			minx = x
		}
		if x > maxx {
			maxx = x
		}
		C.GEOSCoordSeq_getY(cs, C.uint(i), &temp)
		y := float64(temp)
		if y < miny {
			miny = y
		}
		if y > maxy {
			maxy = y
		}
	}

	return Bounds{minx, miny, maxx, maxy}
}
