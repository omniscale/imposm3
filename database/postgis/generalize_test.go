package postgis

import (
	"errors"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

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
	pg.prepareGeneralizations()

	t.Run("dependents start as workers become free", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			start := time.Now()
			starts := make(chan time.Duration, 2)
			err := pg.generalizeTables(2, func(table *GeneralizedTableSpec) error {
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
			})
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
			err := pg.generalizeTables(2, func(table *GeneralizedTableSpec) error {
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
			})
			if !errors.Is(err, failure) || !strings.Contains(err.Error(), "fast") {
				t.Errorf("expected fast table commit error, got %v", err)
			}
			if elapsed := time.Since(start); elapsed != 5*time.Second {
				t.Errorf("returned after %s, want 5s", elapsed)
			}
		})
	})
}
