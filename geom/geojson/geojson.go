package geojson

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"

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
		log.Printf("[warn] Coordinates %v are outside the bounds of EPSG:4326", p)
	}

	return p, nil
}

type LineString []Point

func newLineStringFromCoords(coords []any) (LineString, error) {
	ls := LineString{}

	for _, part := range coords {
		coord, ok := part.([]any)
		if !ok {
			return ls, errors.New("point not a list")
		}
		p, err := newPointFromCoords(coord)
		if err != nil {
			return ls, err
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

func newPolygonFromCoords(coords []any) (Polygon, error) {
	poly := Polygon{}

	for _, part := range coords {
		lsCoords, ok := part.([]any)
		if !ok {
			return poly, errors.New("polygon LineString not a list")
		}
		if len(lsCoords) == 0 {
			return nil, errors.New("empty ring in polygon")
		}
		ls, err := newLineStringFromCoords(lsCoords)
		if err != nil {
			return poly, err
		}
		poly = append(poly, ls)
	}
	return poly, nil
}

func newMultiPolygonFeaturesFromCoords(coords []any) ([]Feature, error) {
	features := []Feature{}

	for _, part := range coords {
		polyCoords, ok := part.([]any)
		if !ok {
			return features, errors.New("multipolygon polygon not a list")
		}
		if len(polyCoords) == 0 {
			return nil, errors.New("empty polygon in MultiPolygon")
		}
		poly, err := newPolygonFromCoords(polyCoords)
		if err != nil {
			return features, err
		}
		features = append(features, Feature{poly, nil})
	}
	return features, nil
}

// ParseGeoJSON returns WGS84 polygons, skipping null and empty geometries.
// It returns an error if no usable polygons remain.
func ParseGeoJSON(r io.Reader) ([]Feature, error) {
	source := "GeoJSON"
	if f, ok := r.(interface{ Name() string }); ok {
		source = f.Name()
	}
	var obj object
	if err := json.NewDecoder(r).Decode(&obj); err != nil {
		return nil, fmt.Errorf("%s: %w", source, err)
	}

	var p parser
	polygons, err := p.polygonFeatures(&obj)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", source, err)
	}
	if len(polygons) == 0 {
		return nil, fmt.Errorf("%s: no usable polygons", source)
	}
	if p.skipped > 0 {
		log.Printf("[warn] %s: skipped %d due to null or empty geometry", source, p.skipped)
	}
	return polygons, nil
}

type parser struct {
	skipped int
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
			return newMultiPolygonFeaturesFromCoords(obj.Coordinates)
		}
		poly, err := newPolygonFromCoords(obj.Coordinates)
		return []Feature{{poly, nil}}, err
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
