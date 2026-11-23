package pbf

import (
	"context"
	"sync/atomic"
)

// A barrier runs its callback when all workers reach the same parsing phase.
type barrier struct {
	remaining atomic.Int64
	done      chan struct{}
	callback  func()
}

func newBarrier(workers int, callback func()) *barrier {
	b := &barrier{done: make(chan struct{}), callback: callback}
	b.remaining.Store(int64(workers))
	return b
}

func (b *barrier) wait(ctx context.Context) error {
	select {
	case <-b.done:
		return context.Cause(ctx)
	case <-ctx.Done():
		return context.Cause(ctx)
	default:
	}

	if b.remaining.Add(-1) == 0 {
		if ctx.Err() == nil {
			b.callback()
		}
		close(b.done)
	} else {
		select {
		case <-b.done:
		case <-ctx.Done():
		}
	}
	return context.Cause(ctx)
}
