package mapping

import (
	"database/sql/driver"
	"math"
	"regexp"
	"strconv"
	"strings"

	osm "github.com/omniscale/go-osm/v2"
	"github.com/omniscale/imposm3/log"

	"github.com/omniscale/imposm3/geom"
	"github.com/omniscale/imposm3/geom/geos"
	"github.com/omniscale/imposm3/mapping/config"
	"github.com/pkg/errors"
)

var AvailableColumnTypes map[string]ColumnType

func init() {
	AvailableColumnTypes = map[string]ColumnType{
		"bool":                 {"bool", "bool", Bool, nil, nil, false, nil},
		"boolint":              {"boolint", "int8", BoolInt, nil, nil, false, nil},
		"id":                   {"id", "int64", ID, nil, nil, false, nil},
		"string":               {"string", "string", String, nil, nil, false, nil},
		"direction":            {"direction", "int8", Direction, nil, nil, false, nil},
		"integer":              {"integer", "int32", Integer, nil, nil, false, nil},
		"mapping_key":          {"mapping_key", "string", KeyName, nil, nil, false, nil},
		"mapping_value":        {"mapping_value", "string", ValueName, nil, nil, false, nil},
		"member_id":            {"member_id", "int64", nil, nil, RelationMemberID, true, nil},
		"member_role":          {"member_role", "string", nil, nil, RelationMemberRole, true, nil},
		"member_type":          {"member_type", "int8", nil, nil, RelationMemberType, true, nil},
		"member_index":         {"member_index", "int32", nil, nil, RelationMemberIndex, true, nil},
		"geometry":             {"geometry", "geometry", Geometry, nil, nil, false, nil},
		"validated_geometry":   {"validated_geometry", "validated_geometry", Geometry, nil, nil, false, nil},
		"hstore_tags":          {"hstore_tags", "hstore", nil, MakeHStore, nil, false, nil},
		"wayzorder":            {"wayzorder", "int32", nil, MakeWayZOrder, nil, false, nil},
		"pseudoarea":           {"pseudoarea", "float32", nil, MakePseudoArea, nil, false, nil},
		"area":                 {"area", "float32", Area, nil, nil, false, nil},
		"webmerc_area":         {"webmerc_area", "float32", WebmercArea, nil, nil, false, nil},
		"zorder":               {"zorder", "int32", nil, MakeZOrder, nil, false, nil},
		"enumerate":            {"enumerate", "int32", nil, MakeEnumerate, nil, false, nil},
		"string_suffixreplace": {"string_suffixreplace", "string", nil, MakeSuffixReplace, nil, false, nil},

		"categorize_int":             {Name: "categorize_int", GoType: "int32", MakeFunc: MakeCategorizeInt},
		"geojson_intersects":         {Name: "geojson_intersects", GoType: "bool", MakeFunc: MakeIntersectsField},
		"geojson_intersects_feature": {Name: "geojson_intersects_feature", GoType: "string", MakeFunc: MakeIntersectsFeatureField},
	}
}

type MakeValue func(string, *osm.Element, *geom.Geometry, Match) any
type MakeMemberValue func(*osm.Relation, *osm.Member, int, Match) any

type MakeMakeValue func(string, ColumnType, config.Column) (MakeValue, error)

type Key string
type Value string

type ColumnType struct {
	Name       string
	GoType     string
	Func       MakeValue
	MakeFunc   MakeMakeValue
	MemberFunc MakeMemberValue
	FromMember bool
	owner      *Mapping // construction only, for columns with native resources
}

func Bool(val string, elem *osm.Element, geom *geom.Geometry, match Match) any {
	if val == "" || val == "0" || val == "false" || val == "no" {
		return false
	}
	return true
}

func BoolInt(val string, elem *osm.Element, geom *geom.Geometry, match Match) any {
	if val == "" || val == "0" || val == "false" || val == "no" {
		return 0
	}
	return 1
}

func String(val string, elem *osm.Element, geom *geom.Geometry, match Match) any {
	return val
}

func Integer(val string, elem *osm.Element, geom *geom.Geometry, match Match) any {
	v, err := strconv.ParseInt(val, 10, 32)
	if err != nil {
		return nil
	}
	return v
}

func ID(val string, elem *osm.Element, geom *geom.Geometry, match Match) any {
	return elem.ID
}

func KeyName(val string, elem *osm.Element, geom *geom.Geometry, match Match) any {
	return match.Key
}

func ValueName(val string, elem *osm.Element, geom *geom.Geometry, match Match) any {
	return match.Value
}

func RelationMemberType(rel *osm.Relation, member *osm.Member, memberIndex int, match Match) any {
	return member.Type
}

func RelationMemberRole(rel *osm.Relation, member *osm.Member, memberIndex int, match Match) any {
	return member.Role
}

func RelationMemberID(rel *osm.Relation, member *osm.Member, memberIndex int, match Match) any {
	return member.ID
}

func RelationMemberIndex(rel *osm.Relation, member *osm.Member, memberIndex int, match Match) any {
	return memberIndex
}

func Direction(val string, elem *osm.Element, geom *geom.Geometry, match Match) any {
	switch val {
	case "1", "yes", "true":
		return 1
	case "-1":
		return -1
	default:
		return 0
	}
}

// missingGeometry makes the driver reject the row during encoding. Older PostGIS
// versions can crash when they receive zero-length EWKB.
type missingGeometry struct{}

func (missingGeometry) Value() (driver.Value, error) {
	return nil, errors.New("missing EWKB for geometry column")
}

func Geometry(val string, elem *osm.Element, geom *geom.Geometry, match Match) any {
	if geom == nil || len(geom.EWKB) == 0 {
		return missingGeometry{}
	}
	return geom.EWKB
}

func MakePseudoArea(columnName string, columnType ColumnType, column config.Column) (MakeValue, error) {
	log.Println("[warn] The pseudoarea type is deprecated and will be removed. See the area and webmerc_area types.")
	return Area, nil
}

func Area(val string, elem *osm.Element, geom *geom.Geometry, match Match) any {
	return geometryArea(geom, false)
}

func WebmercArea(val string, elem *osm.Element, geom *geom.Geometry, match Match) any {
	return geometryArea(geom, true)
}

func geometryArea(geom *geom.Geometry, webmerc bool) any {
	if geom == nil || geom.Geom == nil {
		return nil
	}
	g := geom.RowContext
	if g == nil {
		g = geos.NewGeos()
		defer g.Finish()
	}
	area := g.Area(geom.Geom)
	if area == 0.0 {
		return nil
	}
	if !webmerc {
		return float32(area)
	}
	bounds := g.Bounds(geom.Geom)
	midY := bounds.MinY + (bounds.MaxY-bounds.MinY)/2

	pole := 6378137 * math.Pi // 20037508.342789244
	midLat := 2*math.Atan(math.Exp((midY/pole)*math.Pi)) - math.Pi/2

	area = area * math.Pow(math.Cos(midLat), 2)

	return float32(area)
}

func MakeHStore(columnName string, columnType ColumnType, column config.Column) (MakeValue, error) {
	var include map[string]int
	if _, ok := column.Args["include"]; ok {
		var err error
		include, err = decodeEnumArg(column, "include")
		if err != nil {
			return nil, err
		}
	}
	return func(val string, elem *osm.Element, geom *geom.Geometry, match Match) any {
		tags := make(map[string]*string, len(elem.Tags))
		for k, v := range elem.Tags {
			if include == nil || include[k] != 0 {
				tags[k] = &v
			}
		}
		return tags
	}, nil
}

func MakeWayZOrder(columnName string, columnType ColumnType, column config.Column) (MakeValue, error) {
	if _, ok := column.Args["ranks"]; !ok {
		return DefaultWayZOrder, nil
	}
	ranks, err := decodeEnumArg(column, "ranks")
	if err != nil {
		return nil, err
	}
	levelOffset := len(ranks)

	defaultRank := 0
	if val, ok := column.Args["default"].(float64); ok {
		defaultRank = int(val)
	}

	wayZOrder := func(val string, elem *osm.Element, geom *geom.Geometry, match Match) any {
		var z int
		layer, _ := strconv.ParseInt(elem.Tags["layer"], 10, 32)

		z += int(layer) * levelOffset

		rank, ok := ranks[match.Value]
		if !ok {
			z += defaultRank
		}

		z += rank

		tunnel := elem.Tags["tunnel"]
		if tunnel == "true" || tunnel == "yes" || tunnel == "1" {
			z -= levelOffset
		}
		bridge := elem.Tags["bridge"]
		if bridge == "true" || bridge == "yes" || bridge == "1" {
			z += levelOffset
		}

		if z < math.MinInt32 || z > math.MaxInt32 {
			return nil
		}
		return z
	}
	return wayZOrder, nil
}

var defaultRanks map[string]int

func init() {
	defaultRanks = map[string]int{
		"minor":          3,
		"road":           3,
		"unclassified":   3,
		"residential":    3,
		"tertiary_link":  3,
		"tertiary":       4,
		"secondary_link": 3,
		"secondary":      5,
		"primary_link":   3,
		"primary":        6,
		"trunk_link":     3,
		"trunk":          8,
		"motorway_link":  3,
		"motorway":       9,
	}
}

func DefaultWayZOrder(val string, elem *osm.Element, geom *geom.Geometry, match Match) any {
	var z int
	layer, _ := strconv.ParseInt(elem.Tags["layer"], 10, 64)
	z += int(layer) * 10

	rank := defaultRanks[match.Value]

	if rank == 0 {
		if _, ok := elem.Tags["railway"]; ok {
			rank = 7
		}
	}
	z += rank

	tunnel := elem.Tags["tunnel"]
	if tunnel == "true" || tunnel == "yes" || tunnel == "1" {
		z -= 10
	}
	bridge := elem.Tags["bridge"]
	if bridge == "true" || bridge == "yes" || bridge == "1" {
		z += 10
	}

	if z < math.MinInt32 || z > math.MaxInt32 {
		return nil
	}
	return z
}

func MakeZOrder(columnName string, columnType ColumnType, column config.Column) (MakeValue, error) {
	log.Println("[warn] The zorder type is deprecated and will be removed. See the enumerate type.")
	_rankList, ok := column.Args["ranks"]
	if !ok {
		return nil, errors.New("missing ranks in args for zorder")
	}

	rankList, ok := _rankList.([]any)
	if !ok {
		return nil, errors.New("ranks in args for zorder not a list")
	}

	var key string
	_key, ok := column.Args["key"]
	if ok {
		key, ok = _key.(string)
		if !ok {
			return nil, errors.New("key in args for zorder not a string")
		}
	}

	ranks := make(map[string]int)
	for i, rank := range rankList {
		rankName, ok := rank.(string)
		if !ok {
			return nil, errors.New("rank in ranks not a string")
		}

		ranks[rankName] = len(rankList) - i
	}

	zOrder := func(val string, elem *osm.Element, geom *geom.Geometry, match Match) any {
		if key != "" {
			if r, ok := ranks[elem.Tags[key]]; ok {
				return r
			}
			return 0
		}
		if r, ok := ranks[match.Value]; ok {
			return r
		}
		return 0
	}

	return zOrder, nil
}

func MakeEnumerate(columnName string, columnType ColumnType, column config.Column) (MakeValue, error) {
	values, err := decodeEnumArg(column, "values")
	if err != nil {
		return nil, err
	}
	enumerate := func(val string, elem *osm.Element, geom *geom.Geometry, match Match) any {
		if column.Key != "" {
			if r, ok := values[val]; ok {
				return r
			}
			return 0
		}
		if r, ok := values[match.Value]; ok {
			return r
		}
		return 0
	}

	return enumerate, nil
}

func decodeEnumArg(column config.Column, key string) (map[string]int, error) {
	_valuesList, ok := column.Args[key]
	if !ok {
		return nil, errors.Errorf("missing '%v' in args for %s", key, column.Type)
	}

	valuesList, ok := _valuesList.([]any)
	if !ok {
		return nil, errors.Errorf("'%v' in args for %s not a list", key, column.Type)
	}

	values := make(map[string]int)
	for i, value := range valuesList {
		valueName, ok := value.(string)
		if !ok {
			return nil, errors.Errorf("value in '%v' not a string", key)
		}

		values[valueName] = i + 1
	}
	return values, nil
}

func MakeSuffixReplace(columnName string, columnType ColumnType, column config.Column) (MakeValue, error) {
	_changes, ok := column.Args["suffixes"]
	if !ok {
		return nil, errors.New("missing suffixes in args for string_suffixreplace")
	}

	changes, ok := _changes.(map[any]any)
	if !ok {
		return nil, errors.New("suffixes in args for string_suffixreplace not a dict")
	}
	strChanges := make(map[string]string, len(changes))
	for k, v := range changes {
		_, kok := k.(string)
		_, vok := v.(string)
		if !kok || !vok {
			return nil, errors.New("suffixes in args for string_suffixreplace not strings")
		}
		strChanges[k.(string)] = v.(string)
	}
	var suffixes []string
	for k := range strChanges {
		suffixes = append(suffixes, k)
	}
	reStr := `(` + strings.Join(suffixes, "|") + `)\b`
	re := regexp.MustCompile(reStr)

	replFunc := func(match string) string {
		return strChanges[match]
	}

	suffixReplace := func(val string, elem *osm.Element, geom *geom.Geometry, match Match) any {
		if val != "" {
			return re.ReplaceAllStringFunc(val, replFunc)
		}
		return val
	}

	return suffixReplace, nil
}
