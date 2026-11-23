package stats

import (
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/omniscale/imposm3/log"
)

type Counter struct {
	start     time.Time
	Coords    *RpsCounter
	Nodes     *RpsCounter
	Ways      *RpsCounter
	Relations *RpsCounter
}

func (c *Counter) Tick() {
	c.Coords.Tick()
	c.Nodes.Tick()
	c.Ways.Tick()
	c.Relations.Tick()
}

func NewCounter() *Counter {
	return &Counter{
		start:     time.Now(),
		Coords:    NewRpsCounter(),
		Nodes:     NewRpsCounter(),
		Ways:      NewRpsCounter(),
		Relations: NewRpsCounter(),
	}
}

func NewCounterWithEstimate(counts ElementCounts) *Counter {
	counter := NewCounter()
	counter.Coords.total = counts.Coords.Current
	counter.Nodes.total = counts.Nodes.Current
	counter.Ways.total = counts.Ways.Current
	counter.Relations.total = counts.Relations.Current
	return counter
}

type ElementCounts struct {
	Coords, Nodes, Ways, Relations ElementCount
}

// Duration returns the duration since start with seconds precission.
func (c *Counter) CurrentCount() *ElementCounts {
	return &ElementCounts{
		Coords:    c.Coords.Count(),
		Nodes:     c.Nodes.Count(),
		Ways:      c.Ways.Count(),
		Relations: c.Relations.Count(),
	}
}

// Duration returns the elapsed time in whole seconds.
func (c *Counter) Duration() time.Duration {
	return time.Since(c.start).Truncate(time.Second)
}

type Statistics struct {
	counter                   *Counter
	done                      chan struct{}
	stopped                   chan struct{}
	stopOnce                  sync.Once
	missing, invalid, limited atomic.Int64
}

const (
	RESET = iota
	START
	STOP
	QUIT
)

func (s *Statistics) AddCoords(n int)    { s.counter.Coords.Add(n) }
func (s *Statistics) AddNodes(n int)     { s.counter.Nodes.Add(n) }
func (s *Statistics) AddWays(n int)      { s.counter.Ways.Add(n) }
func (s *Statistics) AddRelations(n int) { s.counter.Relations.Add(n) }
func (s *Statistics) MissingMember()     { s.missing.Add(1) }
func (s *Statistics) InvalidGeometry()   { s.invalid.Add(1) }
func (s *Statistics) OutsideLimit()      { s.limited.Add(1) }

func (s *Statistics) Stop() *ElementCounts {
	s.stopOnce.Do(func() { close(s.done) })
	<-s.stopped
	return s.counter.CurrentCount()
}

func NewStatsReporter() *Statistics { return NewStatsReporterWithEstimate(nil) }

func NewStatsReporterWithEstimate(counts *ElementCounts) *Statistics {
	s := Statistics{}
	if counts != nil {
		s.counter = NewCounterWithEstimate(*counts)
	} else {
		s.counter = NewCounter()
	}
	s.done = make(chan struct{})
	s.stopped = make(chan struct{})

	go s.loop()
	return &s
}

func (s *Statistics) loop() {
	defer close(s.stopped)
	tock := time.NewTicker(time.Minute)
	for {
		select {
		case <-s.done:
			tock.Stop()
			s.counter.PrintStats()
			if m, i, l := s.missing.Load(), s.invalid.Load(), s.limited.Load(); m+i+l > 0 {
				log.Printf("[progress] Element outcomes: missing member=%d, invalid geometry=%d, outside limit=%d", m, i, l)
			}
			return
		case <-tock.C:
			s.counter.Tick()
			s.counter.PrintStats()
		}
	}
}

func fmtPercentOrVal(progress float64, value int64) string {
	if progress == -1.0 {
		return fmt.Sprintf("%d", value)
	}
	return fmt.Sprintf("%4.1f%%", progress*100)
}

func fmtRate(rate float64) string {
	if rate > 0 && rate < 1 {
		return "<1"
	}
	return fmt.Sprintf("%.0f", rate)
}

func (c *Counter) PrintStats() {
	elapsed := c.Duration()
	if elapsed < time.Minute {
		elapsed = time.Since(c.start).Round(time.Millisecond)
	}
	log.Printf("[progress] %6s C: %7s/s (%s) N: %7s/s (%s) W: %7s/s (%s) R: %6s/s (%s)",
		elapsed,
		fmtRate(c.Coords.Rps()),
		fmtPercentOrVal(c.Coords.Progress(), c.Coords.Value()),
		fmtRate(c.Nodes.Rps()),
		fmtPercentOrVal(c.Nodes.Progress(), c.Nodes.Value()),
		fmtRate(c.Ways.Rps()),
		fmtPercentOrVal(c.Ways.Progress(), c.Ways.Value()),
		fmtRate(c.Relations.Rps()),
		fmtPercentOrVal(c.Relations.Progress(), c.Relations.Value()),
	)
}
