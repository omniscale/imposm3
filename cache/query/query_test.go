package query

import (
	"encoding/json"
	"testing"

	osm "github.com/omniscale/go-osm/v3"
	"github.com/omniscale/imposm3/cache"
)

func TestQueryNodeCoordinates(t *testing.T) {
	c := cache.NewOSMCache(t.TempDir())
	if err := c.Open(); err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	n := osm.Node{Element: osm.Element{ID: 17}, Coord: osm.Coord{X: -8.5, Y: 51}}
	if err := c.Coords.PutCoords([]osm.Node{n}); err != nil {
		t.Fatal(err)
	}
	got, err := json.Marshal(collectNodes(c, nil, []int64{17}, false))
	if err != nil {
		t.Fatal(err)
	}
	const want = `{"17":{"ID":17,"Tags":null,"Metadata":null,"Lat":51,"Long":-8.5}}`
	if string(got) != want {
		t.Fatalf("got %s, want %s", got, want)
	}
}
