package readerutil

import (
	"context"
	"io"
	"time"
)

// WithContext checks for cancellation before starting each read.
// Use InterruptOnCancel on the original source to interrupt a pending read.
func WithContext(ctx context.Context, r io.Reader) io.Reader {
	return contextReader{ctx: ctx, r: r}
}

type contextReader struct {
	ctx context.Context
	r   io.Reader
}

func (r contextReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.r.Read(p)
}

// InterruptOnCancel interrupts a pending read using a read deadline or
// CloseWithError when the input supports it. The caller must call the
// returned function once to stop the callback and clear any deadline it set.
func InterruptOnCancel(ctx context.Context, r io.Reader) func() {
	var interrupt, clearDeadline func()
	switch r := r.(type) {
	case interface{ SetReadDeadline(time.Time) error }:
		interrupt = func() { r.SetReadDeadline(time.Now()) }
		clearDeadline = func() { r.SetReadDeadline(time.Time{}) }
	case interface{ CloseWithError(error) error }:
		interrupt = func() { r.CloseWithError(context.Cause(ctx)) }
	default:
		return func() {}
	}
	done := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		interrupt()
		close(done)
	})
	return func() {
		if !stop() {
			<-done
			if clearDeadline != nil {
				clearDeadline()
			}
		}
	}
}
