package writer

import (
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
)

type countingWriter struct {
	starts atomic.Int32
}

func (w *countingWriter) loop() { w.starts.Add(1) }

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
