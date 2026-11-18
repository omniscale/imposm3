package geos

/*
#cgo LDFLAGS: -lgeos_c
#include "geos_c.h"
#include <stdint.h>
#include <stdlib.h>
#include <stdarg.h>
#include <stdio.h>
#include <string.h>

extern void goLogString(char *msg);

void debug_wrap(const char *fmt, ...) {
	va_list a_list;
    va_start(a_list, fmt);

	char buf[1024];
	vsnprintf(buf, sizeof(buf), fmt, a_list);
	va_end(a_list);
	goLogString((char *)&buf);
}

void devnull(const char *fmt, ...) {
}

GEOSContextHandle_t initGEOS_r_debug() {
	return initGEOS_r(devnull, debug_wrap);
}

int geomBounds(GEOSContextHandle_t handle, const GEOSGeometry *geom, double *bounds) {
#if GEOS_VERSION_MAJOR > 3 || (GEOS_VERSION_MAJOR == 3 && GEOS_VERSION_MINOR >= 11)
    return GEOSGeom_getExtent_r(handle, geom, &bounds[0], &bounds[1], &bounds[2], &bounds[3]);
#else
    GEOSGeometry *envelope = GEOSEnvelope_r(handle, geom);
    if (!envelope) return 0;
    const GEOSGeometry *ring = GEOSGetExteriorRing_r(handle, envelope);
    const GEOSCoordSequence *seq = ring ? GEOSGeom_getCoordSeq_r(handle, ring) : NULL;
    unsigned int size;
    int ok = seq && GEOSCoordSeq_getSize_r(handle, seq, &size) && size > 0;
    for (unsigned int i = 0; ok && i < size; i++) {
        double x, y;
        if (!GEOSCoordSeq_getX_r(handle, seq, i, &x) || !GEOSCoordSeq_getY_r(handle, seq, i, &y)) {
            ok = 0;
            break;
        }
        if (i == 0 || x < bounds[0]) bounds[0] = x;
        if (i == 0 || y < bounds[1]) bounds[1] = y;
        if (i == 0 || x > bounds[2]) bounds[2] = x;
        if (i == 0 || y > bounds[3]) bounds[3] = y;
    }
    GEOSGeom_destroy_r(handle, envelope);
    return ok;
#endif
}

typedef struct {
    uint32_t num;
    uint32_t *arr;
    uint32_t arrCap;
} queryResult;

void queryResultAppend(queryResult *r, int idx) {
    if ((r->num+1) >= r->arrCap) {
        uint32_t newCap = r->arrCap > 0 ? r->arrCap * 2 : 2;
        uint32_t *newArr = malloc(sizeof(uint32_t) * newCap);
        if (r->arrCap == 0) {
            r->arr = newArr;
        } else {
            memcpy(newArr, r->arr, sizeof(uint32_t) * r->arrCap);
            free(r->arr);
            r->arr = newArr;
        }
        r->arrCap = newCap;
    }
    r->arr[r->num] = idx;
    r->num += 1;
}

void IndexQueryCallback(void *item, void *userdata) {
    int idx = (size_t)item;
    queryResult *result = (queryResult *)userdata;
    queryResultAppend(result, idx);
}

void IndexAdd(
    GEOSContextHandle_t handle,
    GEOSSTRtree *tree,
    const GEOSGeometry *g,
    size_t id)
{
    // instead of storing a void *, we just store our id
    // this is safe since GEOS doesn't access the item pointer
    GEOSSTRtree_insert_r(handle, tree, g, (void *)id);
}


// query with our custom callback
uint32_t *IndexQuery(
    GEOSContextHandle_t handle,
    GEOSSTRtree *tree,
    const GEOSGeometry *g,
    uint32_t *num)
{
    queryResult result = {0};
    GEOSSTRtree_query_r(handle, tree, g, IndexQueryCallback, &result);
    *num = result.num;
    return result.arr;
}
*/
import "C"
