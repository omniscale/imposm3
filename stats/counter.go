package stats

import (
	"sync"
	"time"
)

type ElementCount struct {
	Current int64
	Total   int64
	Rps     float64
	LastRps float64
}

func NewRpsCounter() *RpsCounter {
	return &RpsCounter{}
}

// Reads and writes process element types in sequence. Measure each type from
// its first to its last positive Add so time spent on other types is excluded.
type RpsCounter struct {
	mu        sync.Mutex
	counter   int64
	total     int64
	firstAdd  time.Time
	lastAdd   time.Time
	lastTick  time.Time
	lastCount int64
}

func (r *RpsCounter) Add(n int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.counter += int64(n)
	if n > 0 {
		r.lastAdd = time.Now()
		if r.firstAdd.IsZero() {
			r.firstAdd = r.lastAdd
			r.lastTick = r.firstAdd
		}
	}
}

func (r *RpsCounter) Value() int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.counter
}

// Use at least one second so that brief phases don't extrapolate a short burst.
func perSecond(count int64, elapsed time.Duration) float64 {
	return float64(count) / max(elapsed, time.Second).Seconds()
}

func (r *RpsCounter) Rps() float64 {
	return r.Count().Rps
}

func (r *RpsCounter) LastRps() float64 {
	return r.Count().LastRps
}

func (r *RpsCounter) Progress() float64 {
	if r.total == 0 {
		return -1.0
	}

	return float64(r.Value()) / float64(r.total)
}

func (r *RpsCounter) Count() ElementCount {
	r.mu.Lock()
	defer r.mu.Unlock()
	return ElementCount{
		Current: r.counter,
		Total:   r.total,
		Rps:     perSecond(r.counter, r.lastAdd.Sub(r.firstAdd)),
		LastRps: perSecond(r.counter-r.lastCount, r.lastAdd.Sub(r.lastTick)),
	}
}

func (r *RpsCounter) Tick() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.lastCount = r.counter
	r.lastTick = time.Now()
}
