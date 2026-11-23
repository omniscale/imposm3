package pbf

import (
	"context"
	"errors"
	"fmt"
	"io"
	"runtime"
	"sync"

	"github.com/omniscale/go-osm/v2"
	"github.com/omniscale/go-osm/v2/parser/internal/readerutil"
	"github.com/omniscale/go-osm/v2/parser/pbf/internal/osmpbf"
)

type Config struct {
	// IncludeMetadata indicates whether metadata like timestamps, versions and
	// user names should be parsed. When enabled, an absent metadata message
	// yields nil Metadata, and an omitted timestamp leaves Timestamp at its zero value.
	IncludeMetadata bool

	// Nodes specifies the destination for parsed nodes. See also Coords below.
	// For efficiency, multiple nodes are passed in batches.
	Nodes chan []osm.Node
	// Ways specifies the destination for parsed ways.
	// For efficiency, multiple wats are passed in batches.
	Ways chan []osm.Way
	// Relations specifies the destination for parsed relations.
	// For efficiency, multiple relations are passed in batches.
	Relations chan []osm.Relation

	// Coords specifies the destination for parsed nodes without any tags. This
	// can be used for more efficient storage/proceessing of nodes that are
	// only used as coordinates for ways and relations.
	// For efficiency, multiple nodes are passed in batches.
	//
	// If a Coords channel is specified, then nodes without tags are
	// not sent to the Nodes channel. However, the Coords channel will receive
	// all nodes. Coords and Nodes must be distinct when both are set.
	Coords chan []osm.Node

	// KeepOpen specifies whether the destination channels should be keept open
	// after Parse(). By default, Nodes, Ways, Relations and Coords channels
	// are closed after Parse().
	KeepOpen bool

	// OnFirstWay defines an optional func that gets called when the the first
	// way is parsed. The callback should block until it is safe to fill the
	// Ways channel.
	//
	// This can be used when you require that all nodes are processed before
	// you start processing ways.
	//
	// This only works when the PBF file is ordered by type (nodes before ways
	// before relations).
	OnFirstWay func()

	// OnFirstRelation defines an optional func that gets called when the
	// the first relation is parsed. The callback should block until it is
	// safe to fill the Relations channel.
	//
	// This can be used when you require that all ways are processed before you
	// start processing relations.
	//
	// This only works when the PBF file is ordered by type (nodes before ways
	// before relations).
	OnFirstRelation func()

	// Concurrency specifies how many concurrent parsers are started. Defaults
	// to runtime.NumCPU if <= 0.
	Concurrency int
}

type Parser struct {
	conf      Config
	r         io.Reader
	header    *Header
	waySync   *barrier
	relSync   *barrier
	parseOnce sync.Once
	err       error
}

// New creates a new PBF parser for the provided input. Config specifies the destinations for the parsed elements.
func New(r io.Reader, conf Config) *Parser {
	p := &Parser{
		r:    r,
		conf: conf,
	}

	if conf.Concurrency <= 0 {
		p.conf.Concurrency = runtime.NumCPU()
	}

	if conf.OnFirstWay != nil {
		p.waySync = newBarrier(p.conf.Concurrency, conf.OnFirstWay)
	}
	if conf.OnFirstRelation != nil {
		p.relSync = newBarrier(p.conf.Concurrency, conf.OnFirstRelation)
	}
	return p
}

// Header reads and caches the PBF header. Call it before or after Parse.
// The context applies to the first read. Cancellation interrupts the source
// as described for Parse. Once reading starts, a failure is terminal because
// the stream may have been partially consumed.
func (p *Parser) Header(ctx context.Context) (*Header, error) {
	if p.err != nil {
		return nil, p.err
	}
	if p.header != nil {
		return p.header, nil
	}
	if err := context.Cause(ctx); err != nil {
		return nil, err
	}
	stopInterrupt := readerutil.InterruptOnCancel(ctx, p.r)
	header, err := parseHeader(ctx, readerutil.WithContext(ctx, p.r))
	stopInterrupt()
	if cause := context.Cause(ctx); cause != nil {
		err = cause
	}
	if err != nil {
		p.err = err
		return nil, err
	}
	p.header = header
	return header, nil
}

// Error returns the first error from reading the header or parsing the file.
func (p *Parser) Error() error {
	return p.err
}

// Parse reads the PBF file and sends nodes, ways and relations to the
// configured channels. It skips fileblocks of unknown types.
//
// The first call consumes the input using its context. Concurrent calls
// wait for it to finish. All calls return the same result.
//
// On cancellation or worker failure, Parse interrupts inputs that support
// SetReadDeadline(time.Time) error by setting an immediate read deadline.
// Parse clears that deadline before returning. For inputs such as *io.PipeReader
// that implement CloseWithError(error) error instead, Parse closes the input
// with the cause. For other inputs, Parse waits for any pending Read to return.
// Cancellation releases workers waiting for a phase callback. A callback
// already running must return before Parse finishes.
func (p *Parser) Parse(ctx context.Context) error {
	p.parseOnce.Do(func() {
		if !p.conf.KeepOpen {
			defer p.closeOutputs()
		}
		p.err = p.parse(ctx)
	})
	return p.err
}

func (p *Parser) parse(ctx context.Context) error {
	if p.err != nil {
		return p.err
	}
	if err := context.Cause(ctx); err != nil {
		return err
	}
	if p.conf.Nodes != nil && p.conf.Nodes == p.conf.Coords {
		return errors.New("pbf: Nodes and Coords must be distinct channels")
	}
	if _, err := p.Header(ctx); err != nil {
		return err
	}
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	stopInterrupt := readerutil.InterruptOnCancel(ctx, p.r)
	wg := sync.WaitGroup{}
	blocks := make(chan []byte)

	for i := 0; i < p.conf.Concurrency; i++ {
		wg.Go(func() {
			for block := range blocks {
				if ctx.Err() != nil {
					return
				}
				if err := p.parseBlock(ctx, block); err != nil {
					cancel(err)
					return
				}
			}
			if p.waySync != nil && p.waySync.wait(ctx) != nil {
				return
			}
			if p.relSync != nil {
				p.relSync.wait(ctx)
			}
		})
	}

	err := p.readBlocks(ctx, blocks)
	stopInterrupt()
	if err != nil {
		cancel(err)
	}
	close(blocks)
	wg.Wait()

	return context.Cause(ctx)
}

func (p *Parser) readBlocks(ctx context.Context, blocks chan<- []byte) error {
	r := readerutil.WithContext(ctx, p.r)
	for {
		data, err := nextBlock(ctx, r, "OSMData")
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return fmt.Errorf("parsing next block: %w", err)
		}
		if err := send(ctx, blocks, data); err != nil {
			return err
		}
	}
}

func (p *Parser) closeOutputs() {
	if p.conf.Coords != nil {
		close(p.conf.Coords)
	}
	if p.conf.Nodes != nil && p.conf.Nodes != p.conf.Coords {
		close(p.conf.Nodes)
	}
	if p.conf.Ways != nil {
		close(p.conf.Ways)
	}
	if p.conf.Relations != nil {
		close(p.conf.Relations)
	}
}

type elements struct {
	coords, nodes []osm.Node
	ways          []osm.Way
	relations     []osm.Relation
}

func (p *Parser) decodeGroup(group *osmpbf.PrimitiveGroup, block *osmpbf.PrimitiveBlock, strings stringTable) (e elements, err error) {
	var kind string
	for _, field := range [...]struct {
		name    string
		present bool
	}{
		{"nodes", len(group.GetNodes()) > 0}, {"dense nodes", group.GetDense() != nil},
		{"ways", len(group.GetWays()) > 0}, {"relations", len(group.GetRelations()) > 0},
		{"changesets", len(group.GetChangesets()) > 0},
	} {
		if !field.present {
			continue
		}
		if kind != "" {
			return e, fmt.Errorf("mixed PBF primitive group: %s and %s", kind, field.name)
		}
		kind = field.name
	}
	wantNodes := p.conf.Coords != nil || p.conf.Nodes != nil
	switch {
	case kind == "nodes" && wantNodes:
		e.coords, e.nodes, err = readNodes(group.GetNodes(), block, strings, p.conf.Coords == nil, p.conf.IncludeMetadata)
	case kind == "dense nodes" && wantNodes:
		e.coords, e.nodes, err = readDenseNodes(group.GetDense(), block, strings, p.conf.Coords == nil, p.conf.IncludeMetadata)
	case kind == "ways" && p.conf.Ways != nil:
		e.ways, err = readWays(group.GetWays(), block, strings, p.conf.IncludeMetadata)
	case kind == "relations" && p.conf.Relations != nil:
		e.relations, err = readRelations(group.GetRelations(), block, strings, p.conf.IncludeMetadata)
	}
	return e, err
}

func send[T any](ctx context.Context, ch chan<- []T, elems []T) error {
	if ch == nil || len(elems) == 0 {
		return nil
	}
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	select {
	case ch <- elems:
		return nil
	case <-ctx.Done():
		return context.Cause(ctx)
	}
}

func (p *Parser) parseBlock(ctx context.Context, blob []byte) error {
	block, err := decodePrimitiveBlock(blob)
	if err != nil {
		return err
	}
	if granularity := block.GetGranularity(); granularity <= 0 {
		return fmt.Errorf("invalid PBF coordinate granularity %d", granularity)
	}
	strings, err := newStringTable(block.GetStringtable())
	if err != nil {
		return err
	}
	for _, group := range block.GetPrimitivegroup() {
		e, err := p.decodeGroup(group, block, strings)
		if err != nil {
			return err
		}
		if err := send(ctx, p.conf.Coords, e.coords); err != nil {
			return err
		}
		if err := send(ctx, p.conf.Nodes, e.nodes); err != nil {
			return err
		}
		if p.waySync != nil && (len(e.ways) > 0 || len(e.relations) > 0) {
			if err := p.waySync.wait(ctx); err != nil {
				return err
			}
		}
		if err := send(ctx, p.conf.Ways, e.ways); err != nil {
			return err
		}
		if p.relSync != nil && len(e.relations) > 0 {
			if err := p.relSync.wait(ctx); err != nil {
				return err
			}
		}
		if err := send(ctx, p.conf.Relations, e.relations); err != nil {
			return err
		}
	}
	return nil
}
