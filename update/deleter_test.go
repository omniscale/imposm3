package update

import (
	"math"
	"testing"

	osm "github.com/omniscale/go-osm/v3"
	"github.com/omniscale/imposm3/cache"
)

func TestFillRemainingCoords(t *testing.T) {
	c := cache.NewOSMCache(t.TempDir())
	if err := c.Open(); err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	d := Deleter{osmCache: c, deletedNodes: map[int64]osm.Coord{1: {X: 1}, 3: {Y: 3}}}
	w := osm.Way{Refs: []int64{1, 2, 3}, Coords: []osm.Coord{{}}}
	if err := d.fillRemainingCoords(&w); err != nil {
		t.Fatal(err)
	}
	if len(w.Coords) != 3 || w.Coords[0] != (osm.Coord{}) || w.Coords[2] != d.deletedNodes[3] {
		t.Fatalf("unexpected restored way: %v", w.Coords)
	}
	if !math.IsNaN(w.Coords[1].X) || !math.IsNaN(w.Coords[1].Y) {
		t.Fatalf("expected gap for missing ref 2, got %v", w.Coords[1])
	}
}
