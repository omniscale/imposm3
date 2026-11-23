package stats

import (
	"bytes"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/omniscale/imposm3/log"
)

func TestProgressRates(t *testing.T) {
	for _, tc := range []struct {
		name    string
		elapsed time.Duration
		want    string
		coords  float64
	}{
		{"subsecond", 10 * time.Millisecond, "[progress] 10ms C: 100000/s (100000) N: 5/s (5) W: 2/s (2) R: 0/s (0)", 100000},
		{"before first tick", 2500 * time.Millisecond, "[progress] 2.5s C: 40000/s (100000) N: 2/s (5) W: <1/s (2) R: 0/s (0)", 40000},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var output bytes.Buffer
				defer log.DefaultLogger.SetOutput(log.DefaultLogger.Writer())
				log.DefaultLogger.SetOutput(&output)

				s := NewStatsReporter()
				s.AddCoords(50000)
				s.AddNodes(2)
				s.AddWays(1)
				time.Sleep(tc.elapsed)
				s.AddCoords(50000)
				s.AddNodes(3)
				s.AddWays(1)
				counts := s.Stop()
				if got := strings.Join(strings.Fields(output.String()), " "); got != tc.want {
					t.Errorf("progress line = %q, want %q", got, tc.want)
				}
				if counts.Coords.Rps != tc.coords || counts.Coords.LastRps != tc.coords {
					t.Errorf("coordinate rates = %+v, want %g/s", counts.Coords, tc.coords)
				}
			})
		})
	}
}

func TestElementOutcomesLog(t *testing.T) {
	var output bytes.Buffer
	defer log.DefaultLogger.SetOutput(log.DefaultLogger.Writer())
	log.DefaultLogger.SetOutput(&output)

	s := NewStatsReporter()
	s.MissingMember()
	s.Stop()
	if !strings.Contains(output.String(), "[progress] Element outcomes: missing member=1, invalid geometry=0, outside limit=0\n") {
		t.Errorf("unexpected element outcomes log: %s", output.String())
	}
}

func TestRatesForSequentialElementTypes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := NewCounter()
		c.Nodes.Add(0)
		time.Sleep(10 * time.Second)
		c.Nodes.Add(80)
		time.Sleep(4 * time.Second)
		c.Nodes.Add(20)

		time.Sleep(time.Minute)
		c.Tick()
		c.Nodes.Add(0)
		time.Sleep(10 * time.Second)
		c.Ways.Add(10)
		time.Sleep(2 * time.Second)
		c.Ways.Add(20)
		c.Relations.Add(1)
		time.Sleep(3 * time.Second)
		c.Relations.Add(5)
		time.Sleep(time.Minute)

		counts := c.CurrentCount()
		if counts.Nodes.Rps != 25 || counts.Nodes.LastRps != 0 {
			t.Errorf("node rates = %+v, want 25/s overall and 0/s since the tick", counts.Nodes)
		}
		if counts.Ways.Rps != 15 || counts.Ways.LastRps != 15 {
			t.Errorf("way rates = %+v, want 15/s for both", counts.Ways)
		}
		if counts.Relations.Rps != 2 || counts.Relations.LastRps != 2 {
			t.Errorf("relation rates = %+v, want 2/s for both", counts.Relations)
		}
	})
}

func TestRatesAfterTick(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := NewRpsCounter()
		r.Add(126)
		time.Sleep(time.Minute)
		r.Tick()
		time.Sleep(6 * time.Second)
		r.Add(6)
		if got := r.Count(); got.Rps != 2 || got.LastRps != 1 {
			t.Errorf("rates after tick = %+v, want overall 2/s and last interval 1/s", got)
		}
	})
}
