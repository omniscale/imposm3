package diff

import (
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/omniscale/go-osm/v2"
	"github.com/omniscale/go-osm/v2/parser/internal/readerutil"
	"github.com/omniscale/go-osm/v2/parser/internal/xmlutil"
)

// Parser is a stream based parser for OSM diff files (.osc).
type Parser struct {
	source     io.Reader
	compressed bool
	conf       Config
	parseOnce  sync.Once
	err        error
}

var errMissingOutput = errors.New("diff: Diffs output channel is required")

type Config struct {
	// IncludeMetadata parses optional edit metadata. An invalid version, uid,
	// changeset, or timestamp stops parsing before the affected diff is sent.
	IncludeMetadata bool

	// Diffs is the required destination for parsed diffs.
	Diffs chan osm.Diff

	// KeepOpen leaves Diffs open after Parse returns.
	// By default, Parse closes Diffs on both success and failure.
	KeepOpen bool
}

// New creates a new parser for the provided input. Config specifies the destinations for the parsed elements.
func New(r io.Reader, conf Config) *Parser {
	return &Parser{source: r, conf: conf}
}

// NewGZIP creates a parser for gzip-compressed diffs. Parse reads the gzip
// header, streams complete diffs, and verifies the gzip trailer before success.
func NewGZIP(r io.Reader, conf Config) *Parser {
	return &Parser{source: r, compressed: true, conf: conf}
}

// Error returns the first error from Parse. It is safe to call after Parse
// returns or after a receiver observes that the diff channel is closed.
func (p *Parser) Error() error {
	return p.err
}

// Parse streams complete diffs. Invalid IDs, references, coordinates, relation
// member types, or tags missing k or v stop parsing before the affected diff
// is sent. Earlier diffs may already be delivered.
// A node may omit both coordinates. Supplied coordinates must form a pair.
// Parse verifies the end of the document through EOF before returning success.
//
// The first call consumes the input using its context. Concurrent calls
// wait for it to finish. All calls return the same result.
//
// On cancellation, Parse sets an immediate read deadline on inputs that
// support it and clears the deadline before returning. Otherwise it calls
// CloseWithError with the cancellation cause if available. For other inputs,
// Parse waits for a pending read to finish.
func (p *Parser) Parse(ctx context.Context) error {
	p.parseOnce.Do(func() {
		if !p.conf.KeepOpen && p.conf.Diffs != nil {
			defer close(p.conf.Diffs)
		}
		p.err = p.parse(ctx)
	})
	return p.err
}

func (p *Parser) parse(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if p.conf.Diffs == nil {
		return errMissingOutput
	}
	stopInterrupt := readerutil.InterruptOnCancel(ctx, p.source)
	defer stopInterrupt()
	r := p.source
	if p.compressed {
		gz, err := readerutil.OpenGZIP(ctx, r)
		if err != nil {
			return err
		}
		defer gz.Close()
		r = gz
	}
	decoder := xmlutil.NewDocument(ctx, r)
	if err := decoder.SkipProlog(ctx); err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		return fmt.Errorf("reading XML prolog: %w", err)
	}

	var path []string
	var namespace string
	var ignoredDepth int
	tags := make(map[string]string)

	node := &osm.Node{}
	way := &osm.Way{}
	rel := &osm.Relation{}

	for ctx.Err() == nil {
		token, err := decoder.Token()
		if err != nil {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return ctxErr
			}
			return fmt.Errorf("decoding next XML token: %w", err)
		}

		switch tok := token.(type) {
		case xml.StartElement:
			if ignoredDepth > 0 {
				ignoredDepth++
				continue
			}
			name := tok.Name.Local
			if len(path) == 0 {
				if name != "osmChange" {
					return fmt.Errorf("expected <osmChange> root, got <%s>", name)
				}
				namespace = tok.Name.Space
			} else {
				parents, known := diffParents[name]
				if !known || tok.Name.Space != namespace {
					// Ignore the entire extension, including descendants with OSM names.
					ignoredDepth = 1
					continue
				}
				parent := path[len(path)-1]
				if !slices.Contains(parents, parent) {
					return fmt.Errorf("unexpected <%s> inside <%s>", name, parent)
				}
			}
			path = append(path, name)
			tok.Attr = xmlutil.LocalAttrs(tok)
			switch name {
			case "node":
				if err := parseElementAttrs(tok, &node.Element, p.conf.IncludeMetadata); err != nil {
					return err
				}
				if err := parseNodeCoordinates(tok, node); err != nil {
					return err
				}
			case "way":
				if err := parseElementAttrs(tok, &way.Element, p.conf.IncludeMetadata); err != nil {
					return err
				}
			case "relation":
				if err := parseElementAttrs(tok, &rel.Element, p.conf.IncludeMetadata); err != nil {
					return err
				}
			case "nd":
				ref, err := requiredID(tok, "ref")
				if err != nil {
					return err
				}
				way.Refs = append(way.Refs, ref)
			case "member":
				ref, err := requiredID(tok, "ref")
				if err != nil {
					return err
				}
				member := osm.Member{ID: ref}
				var hasType bool
				for _, attr := range tok.Attr {
					switch attr.Name.Local {
					case "type":
						member.Type, hasType = memberTypeValues[attr.Value]
						if !hasType {
							return fmt.Errorf("relation %d member %d: invalid type %q (expected node, way, or relation)", rel.ID, ref, attr.Value)
						}
					case "role":
						member.Role = attr.Value
					}
				}
				if !hasType {
					return fmt.Errorf("relation %d member %d: missing type", rel.ID, ref)
				}
				rel.Members = append(rel.Members, member)
			case "tag":
				k, v, err := xmlutil.ParseTag(tok.Attr)
				if err != nil {
					return err
				}
				tags[k] = v
			}
		case xml.EndElement:
			if ignoredDepth > 0 {
				ignoredDepth--
				continue
			}
			path = path[:len(path)-1]
			var e osm.Diff
			switch tok.Name.Local {
			case "node":
				if len(tags) > 0 {
					node.Tags = tags
				}
				e.Node = node
				node = &osm.Node{}
			case "way":
				if len(tags) > 0 {
					way.Tags = tags
				}
				e.Way = way
				way = &osm.Way{}
			case "relation":
				if len(tags) > 0 {
					rel.Tags = tags
				}
				e.Rel = rel
				rel = &osm.Relation{}
			case "osmChange":
				err := decoder.Finish(ctx)
				if ctxErr := ctx.Err(); ctxErr != nil {
					return ctxErr
				}
				return err
			default:
				continue
			}

			operation := path[len(path)-1]
			e.Create = operation == "create"
			e.Modify = operation == "modify"
			e.Delete = operation == "delete"
			if len(tags) > 0 {
				tags = make(map[string]string)
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case p.conf.Diffs <- e:
			}
		}
	}
	return ctx.Err()
}

func requiredID(start xml.StartElement, name string) (int64, error) {
	var id int64
	found := false
	for _, attr := range start.Attr {
		if attr.Name.Local != name {
			continue
		}
		value, err := strconv.ParseInt(attr.Value, 10, 64)
		if err != nil {
			return 0, fmt.Errorf("<%s> %s=%q: expected a signed 64-bit integer", start.Name.Local, name, attr.Value)
		}
		id, found = value, true
	}
	if !found {
		return 0, fmt.Errorf("<%s> missing required attribute %q", start.Name.Local, name)
	}
	return id, nil
}

func parseNodeCoordinates(start xml.StartElement, node *osm.Node) error {
	var hasLat, hasLon bool
	for _, attr := range start.Attr {
		var coord *float64
		var limit float64
		switch attr.Name.Local {
		case "lat":
			coord, limit, hasLat = &node.Lat, 90, true
		case "lon":
			coord, limit, hasLon = &node.Long, 180, true
		default:
			continue
		}
		value, err := xmlutil.ParseCoordinate(attr.Value, limit)
		if err != nil {
			return fmt.Errorf("<node> %s=%q: %w", attr.Name.Local, attr.Value, err)
		}
		*coord = value
	}
	if hasLat != hasLon {
		return fmt.Errorf("node %d: lat and lon must be supplied together", node.ID)
	}
	return nil
}

func parseElementAttrs(start xml.StartElement, elem *osm.Element, includeMetadata bool) error {
	id, err := requiredID(start, "id")
	if err != nil {
		return err
	}
	elem.ID = id
	if !includeMetadata {
		return nil
	}
	elem.Metadata = &osm.Metadata{}
	for _, attr := range start.Attr {
		switch attr.Name.Local {
		case "version":
			elem.Metadata.Version, err = parseInt32(attr.Value)
		case "uid":
			elem.Metadata.UserID, err = parseInt32(attr.Value)
		case "user":
			elem.Metadata.UserName = attr.Value
		case "changeset":
			elem.Metadata.Changeset, err = strconv.ParseInt(attr.Value, 10, 64)
		case "timestamp":
			elem.Metadata.Timestamp, err = time.Parse(time.RFC3339, attr.Value)
		}
		if err != nil {
			return fmt.Errorf("%s %d attribute %s: %w", start.Name.Local, id, attr.Name.Local, err)
		}
	}
	return nil
}

func parseInt32(s string) (int32, error) {
	v, err := strconv.ParseInt(s, 10, 32)
	return int32(v), err
}

var memberTypeValues = map[string]osm.MemberType{
	"node":     osm.NodeMember,
	"way":      osm.WayMember,
	"relation": osm.RelationMember,
}

// Each recognized element may occur only under one of its listed parents.
var diffParents = map[string][]string{
	"osmChange": nil,
	"create":    {"osmChange"},
	"modify":    {"osmChange"},
	"delete":    {"osmChange"},
	"node":      {"create", "modify", "delete"},
	"way":       {"create", "modify", "delete"},
	"relation":  {"create", "modify", "delete"},
	"tag":       {"node", "way", "relation"},
	"nd":        {"way"},
	"member":    {"relation"},
}
