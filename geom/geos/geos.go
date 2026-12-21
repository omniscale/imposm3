package geos

/*
#cgo LDFLAGS: -lgeos_c
#include "geos_c.h"
#include <stdlib.h>

extern void goLogString(char *msg);
extern void debug_wrap(const char *fmt, ...);
extern GEOSContextHandle_t initGEOS_r_debug();
extern int geomBounds(GEOSContextHandle_t, const GEOSGeometry *, double *);
*/
import "C"

import (
	"errors"
	"runtime"
	"unsafe"

	osm "github.com/omniscale/go-osm/v3"
	"github.com/omniscale/imposm3/log"
)

//export goLogString
func goLogString(msg *C.char) {
	log.Printf("[error] GEOS: %s", C.GoString(msg))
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
	coordSeq, err := g.CoordSeqFromXY([]osm.Coord{
		{X: bounds.MinX, Y: bounds.MinY}, {X: bounds.MaxX, Y: bounds.MinY},
		{X: bounds.MaxX, Y: bounds.MaxY}, {X: bounds.MinX, Y: bounds.MaxY},
		{X: bounds.MinX, Y: bounds.MinY},
	})
	if err != nil {
		return nil
	}
	geom, err := coordSeq.AsLinearRing(g)
	if err != nil {
		return nil
	}
	return g.Polygon(geom, nil)
}

func (g *Geos) Point(x, y float64) *Geom {
	geom := C.GEOSGeom_createPointFromXY_r(g.v, C.double(x), C.double(y))
	if geom == nil {
		return nil
	}
	return &Geom{v: geom}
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

// ValidityReason returns GEOS's explanation of the validity of geom.
func (g *Geos) ValidityReason(geom *Geom) string {
	defer runtime.KeepAlive(geom)
	reason := C.GEOSisValidReason_r(g.v, geom.v)
	if reason == nil {
		return "unknown reason"
	}
	defer C.GEOSFree_r(g.v, unsafe.Pointer(reason))
	return C.GoString(reason)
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

func (geom *Geom) Area() float64 {
	g := NewGeos()
	defer g.Finish()
	return g.Area(geom)
}

func (g *Geos) Area(geom *Geom) float64 {
	defer runtime.KeepAlive(geom)
	var area C.double
	if ret := C.GEOSArea_r(g.v, geom.v, &area); ret == 1 {
		return float64(area)
	}
	return 0
}

func (geom *Geom) Length() float64 {
	g := NewGeos()
	defer g.Finish()
	return g.Length(geom)
}

func (g *Geos) Length(geom *Geom) float64 {
	defer runtime.KeepAlive(geom)
	var length C.double
	if ret := C.GEOSLength_r(g.v, geom.v, &length); ret == 1 {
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

func (geom *Geom) Bounds() Bounds {
	g := NewGeos()
	defer g.Finish()
	return g.Bounds(geom)
}

func (g *Geos) Bounds(geom *Geom) Bounds {
	defer runtime.KeepAlive(geom)
	var b [4]C.double
	if C.geomBounds(g.v, geom.v, &b[0]) == 0 {
		return NilBounds
	}
	// The original envelope-based API returns NilBounds for a point envelope.
	if b[0] == b[2] && b[1] == b[3] {
		return NilBounds
	}
	return MakeBounds(float64(b[0]), float64(b[1]), float64(b[2]), float64(b[3]))
}
