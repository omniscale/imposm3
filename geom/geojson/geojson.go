package geojson

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"

	"github.com/omniscale/imposm3/geom/geos"
	"github.com/omniscale/imposm3/log"
)

type object struct {
	Type        string          `json:"type"`
	Features    []object        `json:"features"`
	Geometry    json.RawMessage `json:"geometry"`
	Coordinates []any           `json:"coordinates"`
	Properties  map[string]any  `json:"properties"`
}

type Point struct {
	Long float64
	Lat  float64
}

func newPointFromCoords(coords []any) (Point, error) {
	p := Point{}
	if len(coords) != 2 && len(coords) != 3 {
		return p, errors.New("point list length not 2 or 3")
	}
	var ok bool
	p.Long, ok = coords[0].(float64)
	if !ok {
		return p, errors.New("invalid lon")
	}
	p.Lat, ok = coords[1].(float64)
	if !ok {
		return p, errors.New("invalid lat")
	}

	if p.Long > 180.0 || p.Long < -180.0 || p.Lat > 90.0 || p.Lat < -90.0 {
		return p, fmt.Errorf("coordinates [%g,%g] outside the bounds of EPSG:4326", p.Long, p.Lat)
	}

	return p, nil
}

type LineString []Point

func newLineStringFromCoords(coords []any) (LineString, error) {
	ls := LineString{}

	for i, part := range coords {
		coord, ok := part.([]any)
		if !ok {
			return nil, fmt.Errorf("point[%d] is not a list", i)
		}
		p, err := newPointFromCoords(coord)
		if err != nil {
			return nil, fmt.Errorf("point[%d]: %w", i, err)
		}
		ls = append(ls, p)
	}
	return ls, nil
}

type Polygon []LineString

type Feature struct {
	Polygon    Polygon
	Properties map[string]string
}

func stringProperties(properties map[string]any) map[string]string {
	result := make(map[string]string, len(properties))
	for k, v := range properties {
		result[k] = fmt.Sprintf("%v", v)
	}
	return result
}

func (p *parser) newPolygonFromCoords(coords []any) ([]Feature, error) {
	poly := Polygon{}

	for i, part := range coords {
		lsCoords, ok := part.([]any)
		if !ok {
			return nil, fmt.Errorf("ring[%d] is not a list", i)
		}
		if len(lsCoords) == 0 {
			return nil, fmt.Errorf("empty ring[%d] in polygon", i)
		}
		if len(lsCoords) < 4 {
			return nil, fmt.Errorf("ring[%d] must have at least 4 points", i)
		}
		ls, err := newLineStringFromCoords(lsCoords)
		if err != nil {
			return nil, fmt.Errorf("ring[%d]: %w", i, err)
		}
		if ls[0] != ls[len(ls)-1] {
			return nil, fmt.Errorf("ring[%d] is not closed", i)
		}
		poly = append(poly, ls)
	}
	geom, err := poly.Geom(p.g)
	if err != nil {
		return nil, err
	}
	defer p.g.Destroy(geom)
	if !p.g.IsValid(geom) {
		return nil, fmt.Errorf("invalid polygon: %s", p.g.ValidityReason(geom))
	}
	p.originals = append(p.originals, poly)
	if p.srid == 3857 {
		return p.mercatorFeatures(poly, geom)
	}
	return []Feature{{Polygon: poly}}, nil
}

func (p *parser) newMultiPolygonFeaturesFromCoords(coords []any) ([]Feature, error) {
	features := []Feature{}

	for i, part := range coords {
		polyCoords, ok := part.([]any)
		if !ok {
			return nil, fmt.Errorf("polygon[%d] is not a list", i)
		}
		if len(polyCoords) == 0 {
			return nil, fmt.Errorf("empty polygon[%d] in MultiPolygon", i)
		}
		parts, err := p.newPolygonFromCoords(polyCoords)
		if err != nil {
			return nil, fmt.Errorf("polygon[%d]: %w", i, err)
		}
		features = append(features, parts...)
	}
	return features, nil
}

// ParseGeoJSON returns valid WGS84 polygons, skipping null and empty geometries.
// It returns an error for invalid polygons or if no usable polygons remain.
func ParseGeoJSON(r io.Reader) ([]Feature, error) {
	features, _, err := ParseGeoJSONForSRID(r, 4326)
	return features, err
}

// ParseGeoJSONForSRID clips to the tile extent before projecting to EPSG:3857.
// It also returns the original WGS84 polygons for cache buffering, including
// those outside the extent. For EPSG:4326 the two results share coordinates.
func ParseGeoJSONForSRID(r io.Reader, srid int) ([]Feature, []Polygon, error) {
	if srid != 4326 && srid != 3857 {
		return nil, nil, fmt.Errorf("unsupported GeoJSON target SRID %d", srid)
	}
	source := "GeoJSON"
	if f, ok := r.(interface{ Name() string }); ok {
		source = f.Name()
	}
	var obj object
	if err := json.NewDecoder(r).Decode(&obj); err != nil {
		return nil, nil, fmt.Errorf("%s: %w", source, err)
	}

	p := parser{g: geos.NewGeos(), srid: srid}
	defer p.g.Finish()
	polygons, err := p.polygonFeatures(&obj)
	if err != nil {
		return nil, nil, fmt.Errorf("%s: %w", source, err)
	}
	if len(polygons) == 0 {
		if p.discarded > 0 {
			return nil, nil, fmt.Errorf("%s: no usable polygons within the Web Mercator extent", source)
		}
		return nil, nil, fmt.Errorf("%s: no usable polygons", source)
	}
	var warnings []string
	if p.skipped > 0 {
		warnings = append(warnings, fmt.Sprintf("skipped %d due to null or empty geometry", p.skipped))
	}
	if p.clipped > 0 {
		warnings = append(warnings, fmt.Sprintf("clipped %d to the Web Mercator extent", p.clipped))
	}
	if p.discarded > 0 {
		warnings = append(warnings, fmt.Sprintf("discarded %d outside the Web Mercator extent", p.discarded))
	}
	if len(warnings) > 0 {
		log.Printf("[warn] %s: %s", source, strings.Join(warnings, ", "))
	}
	return polygons, p.originals, nil
}

type parser struct {
	g         *geos.Geos
	srid      int
	originals []Polygon
	skipped   int
	clipped   int
	discarded int
}

func (p *parser) polygonFeatures(obj *object) ([]Feature, error) {
	switch obj.Type {
	case "Point", "LineString":
		return nil, errors.New("only polygon or MultiPolygon are supported")
	case "Polygon", "MultiPolygon":
		if obj.Coordinates == nil {
			return nil, fmt.Errorf("missing or null coordinates for %s", obj.Type)
		}
		if len(obj.Coordinates) == 0 {
			p.skipped++
			return nil, nil
		}
		if obj.Type == "MultiPolygon" {
			return p.newMultiPolygonFeaturesFromCoords(obj.Coordinates)
		}
		return p.newPolygonFromCoords(obj.Coordinates)
	case "Feature":
		// An explicit null is an unlocated feature. An omitted geometry is invalid.
		if obj.Geometry == nil {
			return nil, errors.New("missing geometry")
		}
		var geometry *object
		if err := json.Unmarshal(obj.Geometry, &geometry); err != nil {
			return nil, fmt.Errorf("geometry: %w", err)
		}
		if geometry == nil {
			p.skipped++
			return nil, nil
		}
		features, err := p.polygonFeatures(geometry)
		if err != nil {
			return nil, err
		}
		properties := stringProperties(obj.Properties)
		for i := range features {
			features[i].Properties = properties
		}
		return features, nil
	case "FeatureCollection":
		features := make([]Feature, 0)

		for i := range obj.Features {
			f, err := p.polygonFeatures(&obj.Features[i])
			if err != nil {
				return nil, fmt.Errorf("features[%d]: %w", i, err)
			}
			features = append(features, f...)
		}
		return features, nil
	default:
		return nil, errors.New("unknown type: " + obj.Type)
	}
}
