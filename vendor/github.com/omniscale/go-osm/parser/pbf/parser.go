package pbf

import (
	"context"
	"errors"
	"fmt"
	"io"
	"runtime"
	"sync"

	"github.com/omniscale/go-osm"
	"github.com/omniscale/go-osm/parser/pbf/internal/osmpbf"
)

type Config struct {
	// IncludeMetadata indicates whether metadata like timestamps, versions and
	// user names should be parsed.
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
	// all nodes.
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
	closeOnce sync.Once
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
		p.waySync = newBarrier(conf.OnFirstWay)
		p.waySync.add(p.conf.Concurrency)
	}
	if conf.OnFirstRelation != nil {
		p.relSync = newBarrier(conf.OnFirstRelation)
		p.relSync.add(p.conf.Concurrency)
	}
	return p
}

// Header returns the header information from the PBF. Can be called before or
// after Parse().
func (p *Parser) Header() (*Header, error) {
	if p.err != nil {
		return nil, p.err
	}
	if p.header == nil {
		if p.err = p.parseHeader(); p.err != nil {
			return nil, p.err
		}
	}
	return p.header, nil
}

// Error returns the first error that occurred during Header/Parse calls.
func (p *Parser) Error() error {
	return p.err
}

// Parse parses the PBF file and sends the parsed nodes, ways and relations
// into the channels provided to the Parsers Config.
// Context can be used to cancel the parsing.
func (p *Parser) Parse(ctx context.Context) (err error) {
	if !p.conf.KeepOpen {
		defer p.closeOnce.Do(p.closeOutputs)
	}
	if p.err != nil {
		return p.err
	}
	defer func() {
		p.err = err
	}()
	if p.header == nil {
		if err := p.parseHeader(); err != nil {
			return err
		}
	}
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	wg := sync.WaitGroup{}
	blocks := make(chan []byte)

	for i := 0; i < p.conf.Concurrency; i++ {
		wg.Add(1)
		go func() {
			for block := range blocks {
				if err := p.parseBlock(ctx, block); err != nil {
					cancel(err)
					break
				}
			}
			if p.waySync != nil {
				p.waySync.doneWait()
			}
			if p.relSync != nil {
				p.relSync.doneWait()
			}
			wg.Done()
		}()
	}

read:
	for ctx.Err() == nil {
		header, data, err := nextBlock(p.r)
		if err == io.EOF {
			break read
		}
		if err != nil {
			cancel(fmt.Errorf("parsing next block: %w", err))
			break
		}
		if header.GetType() != "OSMData" {
			cancel(errors.New("next block not of type OSMData but " + header.GetType()))
			break
		}
		select {
		case <-ctx.Done():
			break read
		case blocks <- data:
		}
	}

	close(blocks)
	wg.Wait()

	return context.Cause(ctx)
}

func (p *Parser) closeOutputs() {
	if p.conf.Coords != nil {
		close(p.conf.Coords)
	}
	if p.conf.Nodes != nil {
		close(p.conf.Nodes)
	}
	if p.conf.Ways != nil {
		close(p.conf.Ways)
	}
	if p.conf.Relations != nil {
		close(p.conf.Relations)
	}
}

func (p *Parser) parseHeader() error {
	if p.header != nil {
		return nil
	}
	var err error
	p.header, err = parseHeader(p.r)
	return err
}

type elements struct {
	coords, nodes []osm.Node
	ways          []osm.Way
	relations     []osm.Relation
}

// The compact arrays and string-table indices come from the file. Convert
// invalid indices to a parse error at the decoding boundary, outside callbacks.
func (p *Parser) decodeGroup(group *osmpbf.PrimitiveGroup, block *osmpbf.PrimitiveBlock, strings stringTable) (e elements, err error) {
	defer func() {
		if v := recover(); v != nil {
			if re, ok := v.(runtime.Error); ok {
				err = fmt.Errorf("invalid primitive group: %w", re)
			} else {
				panic(v)
			}
		}
	}()
	if p.conf.Coords != nil || p.conf.Nodes != nil {
		if dense := group.GetDense(); dense != nil {
			e.coords, e.nodes = readDenseNodes(dense, block, strings, p.conf.Coords == nil, p.conf.IncludeMetadata)
		}
		if len(group.Nodes) > 0 {
			coords, nodes := readNodes(group.Nodes, block, strings, p.conf.Coords == nil, p.conf.IncludeMetadata)
			if group.GetDense() == nil {
				e.coords, e.nodes = coords, nodes
			} else {
				e.coords = append(e.coords, coords...)
				e.nodes = append(e.nodes, nodes...)
			}
		}
	}
	if len(group.Ways) > 0 && p.conf.Ways != nil {
		e.ways = readWays(group.Ways, block, strings, p.conf.IncludeMetadata)
	}
	if len(group.Relations) > 0 && p.conf.Relations != nil {
		e.relations = readRelations(group.Relations, block, strings, p.conf.IncludeMetadata)
	}
	return e, nil
}

func send[T any](ctx context.Context, ch chan []T, elems []T) error {
	if ch == nil || len(elems) == 0 {
		return nil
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
	if block.GetStringtable() == nil {
		return errors.New("missing PBF string table")
	}
	strings := newStringTable(block.GetStringtable())
	for _, group := range block.Primitivegroup {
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
			p.waySync.doneWait()
		}
		if err := send(ctx, p.conf.Ways, e.ways); err != nil {
			return err
		}
		if p.relSync != nil && len(e.relations) > 0 {
			p.relSync.doneWait()
		}
		if err := send(ctx, p.conf.Relations, e.relations); err != nil {
			return err
		}
	}
	return nil
}
