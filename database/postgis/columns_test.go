package postgis

import (
	"strings"
	"testing"

	"github.com/omniscale/imposm3/mapping"
)

func TestGeneralizeSQLPreservesSRID(t *testing.T) {
	colSpec := &ColumnSpec{
		Name:      "geometry",
		FieldType: mapping.AvailableColumnTypes["geometry"],
		Type:      pgTypes["geometry"],
	}
	validatedColSpec := &ColumnSpec{
		Name:      "geometry",
		FieldType: mapping.AvailableColumnTypes["validated_geometry"],
		Type:      pgTypes["validated_geometry"],
	}

	spec := &GeneralizedTableSpec{
		Name:      "roads_gen1",
		FullName:  "osm_roads_gen1",
		Schema:    "import",
		Tolerance: 50,
		Source: &TableSpec{
			Name:         "roads",
			FullName:     "osm_roads",
			Schema:       "import",
			GeometryType: "polygon",
			Srid:         3857,
			Columns: []ColumnSpec{
				{Name: "osm_id", FieldType: mapping.AvailableColumnTypes["id"], Type: pgTypes["int64"]},
				*colSpec,
			},
		},
	}

	got := colSpec.Type.GeneralizeSQL(colSpec, spec)
	want := `ST_SimplifyPreserveTopology("geometry", 50.000000)::Geometry(Geometry, 3857) as "geometry"`
	if got != want {
		t.Errorf("geometry GeneralizeSQL:\ngot:  %s\nwant: %s", got, want)
	}

	gotValidated := validatedColSpec.Type.GeneralizeSQL(validatedColSpec, spec)
	wantValidated := `ST_MakeValid(ST_SimplifyPreserveTopology("geometry", 50.000000), 'method=structure')::Geometry(Geometry, 3857) as "geometry"`
	if gotValidated != wantValidated {
		t.Errorf("validated_geometry GeneralizeSQL:\ngot:  %s\nwant: %s", gotValidated, wantValidated)
	}

	insertSQL := spec.InsertSQL()
	if !strings.Contains(insertSQL, "::Geometry(Geometry, 3857)") {
		t.Errorf("InsertSQL did not preserve SRID typmod: %s", insertSQL)
	}

	// SRID 0 falls back to untyped ::Geometry.
	specNoSRID := &GeneralizedTableSpec{
		Name:      "roads_gen1",
		FullName:  "osm_roads_gen1",
		Schema:    "import",
		Tolerance: 50,
		Source: &TableSpec{
			GeometryType: "polygon",
			Srid:         0,
		},
	}
	gotNoSRID := colSpec.Type.GeneralizeSQL(colSpec, specNoSRID)
	wantNoSRID := `ST_SimplifyPreserveTopology("geometry", 50.000000)::Geometry as "geometry"`
	if gotNoSRID != wantNoSRID {
		t.Errorf("SRID 0 GeneralizeSQL:\ngot:  %s\nwant: %s", gotNoSRID, wantNoSRID)
	}
}
