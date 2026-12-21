package postgis

import (
	"fmt"

	"github.com/omniscale/imposm3/log"
)

type ColumnType interface {
	Name() string
	PrepareInsertSQL(i int,
		spec *TableSpec) string
	GeneralizeSQL(colSpec *ColumnSpec, spec *GeneralizedTableSpec) string
}

type simpleColumnType struct {
	name string
}

func (t *simpleColumnType) Name() string {
	return t.name
}

func (t *simpleColumnType) PrepareInsertSQL(i int, spec *TableSpec) string {
	return fmt.Sprintf("$%d", i)
}

func (t *simpleColumnType) GeneralizeSQL(colSpec *ColumnSpec, spec *GeneralizedTableSpec) string {
	return "\"" + colSpec.Name + "\""
}

type geometryType struct {
	validate bool
}

func (t *geometryType) Name() string {
	return "GEOMETRY"
}

func (t *geometryType) PrepareInsertSQL(i int, spec *TableSpec) string {
	return fmt.Sprintf("$%d::Geometry",
		i,
	)
}

func (t *geometryType) GeneralizeSQL(colSpec *ColumnSpec, spec *GeneralizedTableSpec) string {
	expr := fmt.Sprintf(`ST_SimplifyPreserveTopology("%s", %f)`, colSpec.Name, spec.Tolerance)
	if t.validate {
		if spec.Source.GeometryType != "polygon" {
			log.Printf("[warn] The validated_geometry column is intended for polygon tables (%s)", spec.FullName)
		}
		expr = fmt.Sprintf(`ST_MakeValid(%s, 'method=structure keepcollapsed=false')`, expr)
	}
	// CREATE TABLE AS takes the geometry subtype and SRID from the final cast.
	return fmt.Sprintf(`%s::geometry(%s,%d) AS "%s"`, expr, spec.Source.geometrySubtype(), spec.Source.Srid, colSpec.Name)
}

var pgTypes map[string]ColumnType

func init() {
	pgTypes = map[string]ColumnType{
		"string":             &simpleColumnType{"VARCHAR"},
		"bool":               &simpleColumnType{"BOOL"},
		"int8":               &simpleColumnType{"SMALLINT"},
		"int32":              &simpleColumnType{"INT"},
		"int64":              &simpleColumnType{"BIGINT"},
		"float32":            &simpleColumnType{"REAL"},
		"hstore":             &simpleColumnType{"HSTORE"},
		"geometry":           &geometryType{},
		"validated_geometry": &geometryType{validate: true},
	}
}
