package postgis

import (
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/omniscale/imposm3/mapping/config"
)

func TestGeneralizedGeometryInsertSQL(t *testing.T) {
	pg := &PostGIS{}
	pg.Config.Srid = 4326
	for _, tc := range []struct {
		tableType, columnType, wantCast string
	}{
		{"point", "geometry", "::geometry(POINT,4326)"},
		{"linestring", "geometry", "::geometry(LINESTRING,4326)"},
		{"linestring", "validated_geometry", "::geometry(LINESTRING,4326)"},
		{"polygon", "geometry", "::geometry(GEOMETRY,4326)"},
		{"polygon", "validated_geometry", "::geometry(GEOMETRY,4326)"},
		{"geometry", "geometry", "::geometry(GEOMETRY,4326)"},
		{"relation_member", "geometry", "::geometry(GEOMETRY,4326)"},
	} {
		t.Run(tc.tableType+"/"+tc.columnType, func(t *testing.T) {
			base, err := NewTableSpec(pg, &config.Table{
				Name: "base", Type: tc.tableType,
				Columns: []*config.Column{{Name: "osm_id", Type: "id"}, {Name: "shape", Type: tc.columnType}},
			})
			if err != nil {
				t.Fatal(err)
			}
			table := GeneralizedTableSpec{FullName: "generalized", Source: base, Tolerance: 0.1}
			sql := table.InsertSQL()
			if !strings.Contains(sql, tc.wantCast+` AS "shape"`) {
				t.Errorf("missing geometry cast %s in %s", tc.wantCast, sql)
			}
			if tc.columnType == "validated_geometry" {
				if !strings.Contains(sql, `'method=structure keepcollapsed=false')`+tc.wantCast) {
					t.Errorf("expected repair before geometry cast in %s", sql)
				}
			} else if strings.Contains(sql, "ST_MakeValid") {
				t.Errorf("unexpected repair in %s", sql)
			}
		})
	}
}

func TestGeneralizeTables(t *testing.T) {
	pg := &PostGIS{
		Tables: map[string]*TableSpec{"base": {}},
		GeneralizedTables: map[string]*GeneralizedTableSpec{
			"slow":   {FullName: "slow", SourceName: "base"},
			"fast":   {FullName: "fast", SourceName: "base"},
			"first":  {FullName: "first", SourceName: "fast"},
			"second": {FullName: "second", SourceName: "fast"},
		},
	}
	if err := pg.prepareGeneralizedTableSources(); err != nil {
		t.Fatal(err)
	}

	t.Run("dependents start as workers become free", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			start := time.Now()
			starts := make(chan time.Duration, 2)
			err := runReadyJobs(2, pg.tableJobs(tableOperations{generalize: func(table *GeneralizedTableSpec) error {
				switch table.FullName {
				case "slow":
					time.Sleep(5 * time.Second)
				case "fast":
					time.Sleep(time.Second)
				default:
					starts <- time.Since(start)
					time.Sleep(time.Second)
				}
				return nil
			}}), nil)
			if err != nil {
				t.Fatal(err)
			}
			close(starts)
			var got []time.Duration
			for elapsed := range starts {
				got = append(got, elapsed)
			}
			if !slices.Equal(got, []time.Duration{time.Second, 2 * time.Second}) {
				t.Errorf("dependent start times = %v, want [1s 2s]", got)
			}
		})
	})

	t.Run("source failure waits for running tables", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			start := time.Now()
			failure := errors.New("commit failed")
			err := runReadyJobs(2, pg.tableJobs(tableOperations{generalize: func(table *GeneralizedTableSpec) error {
				switch table.FullName {
				case "slow":
					time.Sleep(5 * time.Second)
				case "fast":
					time.Sleep(time.Second)
					return failure
				default:
					t.Errorf("started %s after its source failed", table.FullName)
				}
				return nil
			}}), nil)
			if !errors.Is(err, failure) || !strings.Contains(err.Error(), "fast") {
				t.Errorf("expected fast table commit error, got %v", err)
			}
			if elapsed := time.Since(start); elapsed != 5*time.Second {
				t.Errorf("returned after %s, want 5s", elapsed)
			}
		})
	})
}

func TestIndexBuildsOverlapGeneralization(t *testing.T) {
	pg := &PostGIS{
		Tables: map[string]*TableSpec{
			"roads":     {FullName: "roads"},
			"buildings": {FullName: "buildings"},
		},
		GeneralizedTables: map[string]*GeneralizedTableSpec{
			"fine":   {FullName: "fine", SourceName: "roads"},
			"medium": {FullName: "medium", SourceName: "roads"},
			"coarse": {FullName: "coarse", SourceName: "fine"},
		},
	}
	if err := pg.prepareGeneralizedTableSources(); err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		name      string
		clusterAt map[string]int
		indexAt   map[string]int
	}{
		{"ordinary import", nil, map[string]int{"buildings": 0, "roads": 0, "fine": 1, "medium": 3, "coarse": 5}},
		{"optimized import",
			map[string]int{"buildings": 0, "roads": 3, "fine": 5, "medium": 3, "coarse": 5},
			map[string]int{"buildings": 1, "roads": 4, "fine": 6, "medium": 4, "coarse": 6}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				start := time.Now()
				var mu sync.Mutex
				indexes := map[string]int{}
				checkStart := func(name string, want int) {
					t.Helper()
					if elapsed := time.Since(start); elapsed != time.Duration(want)*time.Second {
						t.Errorf("%s started at %v, want %ds", name, elapsed, want)
					}
				}
				ops := tableOperations{
					generalize: func(table *GeneralizedTableSpec) error {
						duration := map[string]int{"fine": 1, "medium": 3, "coarse": 4}
						time.Sleep(time.Duration(duration[table.FullName]) * time.Second)
						return nil
					},
					indexes: func(name string, _ []ColumnSpec, _ bool) []func() error {
						build := func() error {
							checkStart("index "+name, tc.indexAt[name])
							mu.Lock()
							indexes[name]++
							mu.Unlock()
							time.Sleep(time.Second)
							return nil
						}
						return []func() error{build, build}
					},
				}
				if tc.clusterAt != nil {
					ops.cluster = func(name string, _ int, _ []ColumnSpec) error {
						checkStart("cluster "+name, tc.clusterAt[name])
						time.Sleep(time.Second)
						return nil
					}
				}
				if err := runReadyJobs(8, pg.tableJobs(ops), nil); err != nil {
					t.Fatal(err)
				}
				for name := range tc.indexAt {
					if indexes[name] != 2 {
						t.Errorf("built %d indexes on %s, want 2", indexes[name], name)
					}
				}
			})
		})
	}
}

func TestCyclicGeneralizedTableSources(t *testing.T) {
	pg := PostGIS{GeneralizedTables: map[string]*GeneralizedTableSpec{
		"a": {SourceName: "b"},
		"b": {SourceName: "a"},
	}}
	if err := pg.prepareGeneralizedTableSources(); err == nil || !strings.Contains(err.Error(), "cyclic") {
		t.Fatalf("expected a cycle error, got %v", err)
	}
}

func TestStandaloneOptimizationOrder(t *testing.T) {
	for _, tc := range []struct {
		name      string
		workers   int
		lookupErr error
		want      []string
	}{
		{"largest first", 1, nil, []string{"buildings", "roads", "a", "z"}},
		{"all fit", 4, nil, []string{"a", "buildings", "roads", "z"}},
		{"sizes unavailable", 1, errors.New("sizes unavailable"), []string{"z", "roads", "a", "buildings"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			names := []string{"z", "roads", "a", "buildings"}
			starts := make(chan string, len(names))
			var jobs []*tableJob
			for _, name := range names {
				jobs = append(jobs, &tableJob{inputTable: name, run: func() error {
					starts <- name
					return nil
				}})
			}
			err := runReadyJobs(tc.workers, jobs, func(input []string, out map[string]int64) error {
				if tc.workers >= len(jobs) || !slices.Equal(input, names) {
					t.Fatalf("unexpected size lookup: %v", input)
				}
				out["buildings"], out["roads"] = 100, 80
				out["a"], out["z"] = 5, 5
				return tc.lookupErr
			})
			if err != nil {
				t.Fatal(err)
			}
			close(starts)
			var got []string
			for name := range starts {
				got = append(got, name)
			}
			if tc.workers == len(jobs) {
				slices.Sort(got) // All four jobs can start together.
			}
			if !slices.Equal(got, tc.want) {
				t.Errorf("table order = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestCombinedOptimizationOrder(t *testing.T) {
	pg := &PostGIS{
		Tables: map[string]*TableSpec{
			"roads": {FullName: "osm_roads"},
			"land":  {FullName: "osm_land"},
			"huts":  {FullName: "osm_huts"},
		},
		GeneralizedTables: map[string]*GeneralizedTableSpec{
			"fine":   {FullName: "osm_fine", SourceName: "roads"},
			"coarse": {FullName: "osm_coarse", SourceName: "fine"},
		},
	}
	if err := pg.prepareGeneralizedTableSources(); err != nil {
		t.Fatal(err)
	}
	sizes := map[string]int64{"osm_roads": 100, "osm_land": 50, "osm_huts": 1}
	var starts []string
	jobs := pg.tableJobs(tableOperations{
		generalize: func(table *GeneralizedTableSpec) error {
			starts = append(starts, "generalize "+table.FullName)
			if table.FullName == "osm_fine" {
				sizes[table.FullName] = 2
			} else {
				sizes[table.FullName] = 0
			}
			return nil
		},
		cluster: func(name string, _ int, _ []ColumnSpec) error {
			starts = append(starts, "cluster "+name)
			return nil
		},
		indexes: func(name string, _ []ColumnSpec, _ bool) []func() error {
			return []func() error{func() error {
				starts = append(starts, "index "+name)
				return nil
			}}
		},
	})
	lookedUp := make(map[string]bool)
	err := runReadyJobs(1, jobs, func(names []string, out map[string]int64) error {
		for _, name := range names {
			size, exists := sizes[name]
			if !exists || lookedUp[name] {
				t.Fatalf("size lookup for unbuilt or already measured table %s", name)
			}
			out[name] = size
			lookedUp[name] = true
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	want := []string{
		"generalize osm_fine", "cluster osm_roads", "index osm_roads",
		"cluster osm_land", "index osm_land",
		"generalize osm_coarse", "cluster osm_fine", "index osm_fine",
		"cluster osm_huts", "index osm_huts", "cluster osm_coarse", "index osm_coarse",
	}
	if !slices.Equal(starts, want) {
		t.Errorf("job order = %v, want %v", starts, want)
	}
}
