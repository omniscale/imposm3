package readerutil

import (
	"compress/gzip"
	"context"
	"io"
)

// OpenGZIP reads the gzip header under ctx. The caller owns the source
// and installs InterruptOnCancel for the duration of parsing.
func OpenGZIP(ctx context.Context, r io.Reader) (*gzip.Reader, error) {
	gz, err := gzip.NewReader(WithContext(ctx, r))
	if err != nil && ctx.Err() != nil {
		return nil, ctx.Err()
	}
	return gz, err
}
