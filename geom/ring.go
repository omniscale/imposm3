package geom

import (
	"math"
	"slices"

	osm "github.com/omniscale/go-osm/v3"
	"github.com/omniscale/imposm3/geom/geos"
)

type ring struct {
	ways        []*osm.Way
	refs        []int64
	coords      []osm.Coord
	geom        *geos.Geom
	holes       []*ring
	containedBy int
	area        float64
	outer       bool
}

func (r *ring) isClosed() bool {
	return len(r.refs) >= 4 && r.refs[0] == r.refs[len(r.refs)-1]
}

// tryClose closes the way if both end coords are nearly identical.
// Returns true if it succeeds.
func (r *ring) tryClose(maxRingGap float64) bool {
	if len(r.refs) < 4 {
		return false
	}
	start, end := r.coords[0], r.coords[len(r.coords)-1]
	dist := math.Hypot(start.Y-end.Y, start.X-end.X)
	if dist < maxRingGap {
		r.refs[len(r.refs)-1] = r.refs[0]
		r.coords[len(r.coords)-1] = r.coords[0]
		return true
	}
	return false
}

func newRing(way *osm.Way) *ring {
	return &ring{
		ways:        []*osm.Way{way},
		refs:        slices.Clone(way.Refs),
		coords:      slices.Clone(way.Coords),
		containedBy: -1,
	}
}

func mergeRings(rings []*ring) []*ring {
	endpoints := make(map[int64]*ring)

	for _, ring := range rings {
		if len(ring.refs) < 2 {
			continue
		}
		left := ring.refs[0]
		right := ring.refs[len(ring.refs)-1]

		if origRing, ok := endpoints[left]; ok {
			// left node connects to..
			delete(endpoints, left)
			if left == origRing.refs[len(origRing.refs)-1] {
				// .. right end
				origRing.refs = append(origRing.refs, ring.refs[1:]...)
				origRing.coords = append(origRing.coords, ring.coords[1:]...)
			} else {
				// .. left end, reverse ring
				slices.Reverse(origRing.refs)
				origRing.refs = append(origRing.refs, ring.refs[1:]...)
				slices.Reverse(origRing.coords)
				origRing.coords = append(origRing.coords, ring.coords[1:]...)
			}
			origRing.ways = append(origRing.ways, ring.ways...)
			if rightRing, ok := endpoints[right]; ok && rightRing != origRing {
				// right node connects to another ring, close ring
				delete(endpoints, right)
				if right == rightRing.refs[0] {
					origRing.refs = append(origRing.refs, rightRing.refs[1:]...)
					origRing.coords = append(origRing.coords, rightRing.coords[1:]...)
				} else {
					slices.Reverse(rightRing.refs)
					origRing.refs = append(origRing.refs[:len(origRing.refs)-1], rightRing.refs...)
					slices.Reverse(rightRing.coords)
					origRing.coords = append(origRing.coords[:len(origRing.coords)-1], rightRing.coords...)
				}
				origRing.ways = append(origRing.ways, rightRing.ways...)
				right := origRing.refs[len(origRing.refs)-1]
				endpoints[right] = origRing
			} else {
				endpoints[right] = origRing
			}
		} else if origRing, ok := endpoints[right]; ok {
			// right node connects to..
			delete(endpoints, right)
			if right == origRing.refs[0] {
				// .. left end
				origRing.refs = append(ring.refs[:len(ring.refs)-1], origRing.refs...)
				origRing.coords = append(ring.coords[:len(ring.coords)-1], origRing.coords...)
			} else {
				// .. right end, reverse ring
				slices.Reverse(ring.refs)
				origRing.refs = append(origRing.refs[:len(origRing.refs)-1], ring.refs...)
				slices.Reverse(ring.coords)
				origRing.coords = append(origRing.coords[:len(origRing.coords)-1], ring.coords...)
			}
			origRing.ways = append(origRing.ways, ring.ways...)
			endpoints[left] = origRing
		} else {
			// ring is not connected (yet)
			endpoints[left] = ring
			endpoints[right] = ring
		}
	}
	uniqueRings := make(map[*ring]bool)
	for _, ring := range endpoints {
		uniqueRings[ring] = true
	}
	result := make([]*ring, 0, len(uniqueRings))
	for ring := range uniqueRings {
		result = append(result, ring)
	}
	return result
}
