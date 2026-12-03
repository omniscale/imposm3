package update

import (
	"math"
	"testing"

	osm "github.com/omniscale/go-osm/v3"
)

func TestFillWayFromDeleted(t *testing.T) {
	d := Deleter{deletedNodes: map[int64]osm.Coord{1: {X: 1}, 3: {Y: 3}}}
	w := osm.Way{Refs: []int64{1, 2, 3}, Coords: []osm.Coord{{}}}
	d.fillWayFromDeleted(&w)
	if len(w.Coords) != 3 || w.Coords[0] != (osm.Coord{}) || w.Coords[2] != d.deletedNodes[3] {
		t.Fatalf("unexpected restored way: %v", w.Coords)
	}
	if !math.IsNaN(w.Coords[1].X) || !math.IsNaN(w.Coords[1].Y) {
		t.Fatalf("expected gap for missing ref 2, got %v", w.Coords[1])
	}
}
