package mapping

import (
	"errors"
	"os"
	"runtime"
	"sync"

	osm "github.com/omniscale/go-osm/v2"
	"github.com/omniscale/imposm3/geom"
	"github.com/omniscale/imposm3/geom/geojson"
	"github.com/omniscale/imposm3/geom/geos"
	"github.com/omniscale/imposm3/mapping/config"
	"github.com/omniscale/imposm3/proj"
)

type feature struct {
	mu         sync.Mutex // GEOS builds prepared indexes lazily
	geom       *geos.Geom
	prepared   *geos.PreparedGeom
	properties map[string]string
}

type featureSet struct {
	index    *geos.Index
	features []feature
}

func (s *featureSet) close() {
	g := geos.NewGeos()
	defer g.Finish()
	g.DestroyIndex(s.index)
	for i := range s.features {
		f := &s.features[i]
		g.PreparedDestroy(f.prepared)
		g.Destroy(f.geom)
	}
	s.features = nil
}

func loadFeatures(field config.Column) (_ *featureSet, err error) {
	filename, ok := field.Args["geojson"]
	if !ok {
		return nil, errors.New("missing geojson in args for geojson_feature_intersections")
	}
	path, ok := filename.(string)
	if !ok {
		return nil, errors.New("geojson in args for geojson_feature_intersections not a string")
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	jsonFeatures, err := geojson.ParseGeoJSON(f)
	if err != nil {
		return nil, err
	}

	g := geos.NewGeos()
	defer g.Finish()
	s := &featureSet{index: g.CreateIndex()}
	defer func() {
		if err != nil {
			s.close()
		}
	}()
	for _, f := range jsonFeatures {
		// TODO make SRID configurable
		transformPolygon(f.Polygon, 3857)
		polygon, err := geom.PolygonFromGeoJSON(g, f.Polygon)
		if err != nil {
			return nil, err
		}
		prepared := g.Prepare(polygon)
		if prepared == nil {
			g.Destroy(polygon)
			return nil, errors.New("unable to prepare GeoJSON feature")
		}
		g.IndexAdd(s.index, polygon)
		s.features = append(s.features, feature{geom: polygon, prepared: prepared, properties: f.Properties})
	}
	return s, nil
}

type intersectionColumn struct {
	set      *featureSet
	property *string // nil selects the boolean intersection column
	cleanup  runtime.Cleanup
}

func (c *intersectionColumn) value(_ string, _ *osm.Element, geom *geom.Geometry, _ Match) any {
	defer runtime.KeepAlive(c)
	s := c.set
	if geom != nil && geom.Geom != nil {
		g := geom.RowContext
		if g == nil {
			g = geos.NewGeos()
			defer g.Finish()
		}
		for _, i := range g.IndexQuery(s.index, geom.Geom) {
			f := &s.features[i]
			f.mu.Lock()
			intersects := g.PreparedIntersects(f.prepared, geom.Geom)
			f.mu.Unlock()
			if intersects {
				if c.property == nil {
					return true
				}
				if value, ok := f.properties[*c.property]; ok {
					return value
				}
			}
		}
	}
	if c.property == nil {
		return false
	}
	return nil
}

func newIntersectionColumn(t ColumnType, field config.Column, property *string) (MakeValue, error) {
	set, err := loadFeatures(field)
	if err != nil {
		return nil, err
	}
	c := &intersectionColumn{set: set, property: property}
	// Standalone factories return only a function. Mappings also offer
	// deterministic release after the last writer has finished.
	c.cleanup = runtime.AddCleanup(c, (*featureSet).close, set)
	if t.owner != nil {
		t.owner.intersectionColumns = append(t.owner.intersectionColumns, c)
	}
	return c.value, nil
}

func MakeIntersectsFeatureField(_ string, t ColumnType, field config.Column) (MakeValue, error) {
	value, ok := field.Args["property"]
	if !ok {
		return nil, errors.New("missing property in args for geojson_intersects_feature")
	}
	property, ok := value.(string)
	if !ok {
		return nil, errors.New("property in args for geojson_intersects_feature not a string")
	}
	return newIntersectionColumn(t, field, &property)
}

func MakeIntersectsField(_ string, t ColumnType, field config.Column) (MakeValue, error) {
	return newIntersectionColumn(t, field, nil)
}

const maxMercLat = 85.05112877980659

// TODO duplicate of imposm3/geom/limit
func transformPolygon(p geojson.Polygon, targetSRID int) {
	if targetSRID != 3857 {
		panic("transformation to non-4326/3856 not implemented")
	}
	for _, ls := range p {
		for i := range ls {
			lat := max(-maxMercLat, min(maxMercLat, ls[i].Lat))
			ls[i].Long, ls[i].Lat = proj.WgsToMerc(ls[i].Long, lat)
		}
	}
}
