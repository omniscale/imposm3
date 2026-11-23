package writer

import (
	"testing"

	osm "github.com/omniscale/go-osm/v2"
	"github.com/omniscale/imposm3/database"
	"github.com/omniscale/imposm3/geom"
	"github.com/omniscale/imposm3/geom/geos"
	"github.com/omniscale/imposm3/mapping"
)

type pointInserter struct {
	database.Inserter
	rowContext *geos.Geos
}

func (i *pointInserter) InsertPoint(_ osm.Element, point geom.Geometry, _ []mapping.Match) error {
	i.rowContext = point.RowContext
	return nil
}

func TestNodeWriterPassesRowContext(t *testing.T) {
	g := geos.NewGeos()
	defer g.Finish()
	inserter := &pointInserter{}
	w := NodeWriter{}
	w.inserter = inserter
	inserted, err := w.buildAndInsert(g, &osm.Node{}, nil)
	if err != nil || !inserted {
		t.Fatalf("inserting point: inserted=%t err=%v", inserted, err)
	}
	if inserter.rowContext != g {
		t.Errorf("point row context = %p, want writer context %p", inserter.rowContext, g)
	}
}
