package writer

import (
	"errors"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/omniscale/imposm3/geom"
	"github.com/omniscale/imposm3/geom/geos"
)

type countingWriter struct {
	starts atomic.Int32
}

func (w *countingWriter) loop() { w.starts.Add(1) }

func TestWriterWorkerCount(t *testing.T) {
	for _, workers := range []int{1, 3} {
		counter := &countingWriter{}
		w := OsmElemWriter{writer: counter, wg: &sync.WaitGroup{}}
		w.SetWorkers(workers)
		w.Start()
		if err := w.Wait(); err != nil {
			t.Fatal(err)
		}
		if got := int(counter.starts.Load()); got != workers {
			t.Errorf("started %d workers, want %d", got, workers)
		}
	}
}

func TestConcurrentWriterUsesGOMAXPROCS(t *testing.T) {
	limit := 1
	if runtime.NumCPU() == 1 {
		limit = 2
	}
	previous := runtime.GOMAXPROCS(limit)
	defer runtime.GOMAXPROCS(previous)

	counter := &countingWriter{}
	w := OsmElemWriter{writer: counter, wg: &sync.WaitGroup{}}
	w.EnableConcurrent()
	w.Start()
	if err := w.Wait(); err != nil {
		t.Fatal(err)
	}
	if got := int(counter.starts.Load()); got != limit {
		t.Errorf("started %d workers with GOMAXPROCS=%d", got, limit)
	}
}

func TestInsertClippedParts(t *testing.T) {
	g := geos.NewGeos()
	defer g.Finish()
	line := g.FromWkt("LINESTRING(0 0, 3 0)")
	defer g.Destroy(line)
	input, err := geom.AsGeomElement(g, line)
	if err != nil {
		t.Fatal(err)
	}
	input.RowContext = g
	part := g.FromWkt("LINESTRING(0 0, 1 0)")
	defer g.Destroy(part)

	dbErr := errors.New("insert failed")
	for _, tc := range []struct {
		name   string
		parts  []*geos.Geom
		status insertStatus
		rows   int
		err    error
	}{
		{"outside", nil, insertSkipped, 0, nil},
		{"contained", []*geos.Geom{line}, insertSucceeded, 1, nil},
		{"clipped", []*geos.Geom{part}, insertSucceeded, 1, nil},
		{"invalid second part", []*geos.Geom{part, nil}, insertFailed, 0, nil},
		{"database error", []*geos.Geom{part}, insertFailed, 1, dbErr},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rows := 0
			status, err := insertClippedParts(g, input, tc.parts, func(value geom.Geometry) error {
				if rows >= len(tc.parts) || value.Geom != tc.parts[rows] || value.RowContext != g || len(value.EWKB) == 0 {
					t.Fatal("incorrect clipped geometry passed to inserter")
				}
				rows++
				return tc.err
			})
			if status != tc.status || err != tc.err || rows != tc.rows {
				t.Errorf("got status %v, error %v and %d inserts, want %v, %v and %d", status, err, rows, tc.status, tc.err, tc.rows)
			}
		})
	}
}
