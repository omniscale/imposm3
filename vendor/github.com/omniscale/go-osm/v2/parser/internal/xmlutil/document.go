package xmlutil

import (
	"bufio"
	"bytes"
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"strings"

	"github.com/omniscale/go-osm/v2/parser/internal/readerutil"
)

// Document shares one byte reader between the XML decoder and the document
// boundary checks.
type Document struct {
	*xml.Decoder
	input *bufio.Reader
	// Bytes consumed directly in the prolog must still count in diagnostics.
	skippedLines, columnLine, columnDelta int
}

func NewDocument(ctx context.Context, r io.Reader) *Document {
	input := bufio.NewReader(readerutil.WithContext(ctx, r))
	return &Document{Decoder: xml.NewDecoder(input), input: input}
}

func (d *Document) InputPos() (int, int) {
	line, col := d.Decoder.InputPos()
	if line == d.columnLine {
		col += d.columnDelta
	}
	return line + d.skippedLines, col
}

func (d *Document) Token() (xml.Token, error) {
	token, err := d.Decoder.Token()
	if err != nil {
		return nil, d.sourceError(err)
	}
	if start, ok := token.(xml.StartElement); ok && len(start.Attr) > 1 {
		if name := duplicateAttribute(start.Attr); name.Local != "" {
			attr := name.Local
			if name.Space != "" {
				attr = "{" + name.Space + "}" + attr
			}
			line, _ := d.InputPos()
			return nil, &xml.SyntaxError{Line: line, Msg: fmt.Sprintf("duplicate attribute %q on <%s>", attr, start.Name.Local)}
		}
	}
	return token, nil
}

// Compare expanded names before LocalAttrs strips namespaces.
func duplicateAttribute(attrs []xml.Attr) xml.Name {
	if len(attrs) <= 8 {
		// Ordinary OSM elements have few attributes. Scan them without a map.
		for i, attr := range attrs {
			for _, prev := range attrs[:i] {
				if prev.Name == attr.Name {
					return attr.Name
				}
			}
		}
	} else {
		seen := make(map[xml.Name]struct{}, len(attrs))
		for _, attr := range attrs {
			if _, ok := seen[attr.Name]; ok {
				return attr.Name
			}
			seen[attr.Name] = struct{}{}
		}
	}
	return xml.Name{}
}

// Skip consumes the current subtree through Token so its attributes are checked too.
func (d *Document) Skip() error {
	for depth := 1; depth > 0; {
		token, err := d.Token()
		if err != nil {
			return err
		}
		switch token.(type) {
		case xml.StartElement:
			depth++
		case xml.EndElement:
			depth--
		}
	}
	return nil
}

func (d *Document) sourceError(err error) error {
	if e, ok := err.(*xml.SyntaxError); ok && d.skippedLines != 0 {
		return &xml.SyntaxError{Msg: e.Msg, Line: e.Line + d.skippedLines}
	}
	return err
}

func (d *Document) peekPrefix(size int) ([]byte, error) {
	prefix, err := d.input.Peek(size)
	if err == io.EOF && len(prefix) > 0 {
		err = io.ErrUnexpectedEOF
	}
	return prefix, err
}

// SkipProlog leaves the root start tag for the decoder. Only literal XML
// whitespace is allowed between markup, even when a reference or CDATA
// section would decode to the same characters.
func (d *Document) SkipProlog(ctx context.Context) error {
	atStart := true
	for ctx.Err() == nil {
		next, err := d.input.Peek(1)
		if err != nil {
			return err
		}
		b := next[0]
		size := 1
		switch b {
		case '<':
			prefix, err := d.peekPrefix(2)
			if err != nil {
				return err
			}
			if prefix[1] != '!' && prefix[1] != '?' {
				return nil // Leave the start tag for the decoder.
			}
			if prefix[1] == '!' {
				prefix, err = d.peekPrefix(3)
				if err != nil {
					return err
				}
				if prefix[2] == '[' {
					return errors.New("unexpected marked section before XML root")
				}
			}
			if _, err := d.Token(); err != nil {
				return err
			}
			atStart = false
			continue
		case ' ', '\t', '\r', '\n':
		case 0xef:
			bom, err := d.peekPrefix(3)
			if err != nil {
				return err
			}
			if !atStart || !bytes.Equal(bom, []byte("\uFEFF")) {
				return errors.New("unexpected text before XML root")
			}
			size = len(bom)
		default:
			return errors.New("unexpected text before XML root")
		}
		d.input.Discard(size) // Peek confirmed that these bytes are buffered.
		line, col := d.Decoder.InputPos()
		if line != d.columnLine {
			d.columnLine, d.columnDelta = line, 0
		}
		if b == '\n' {
			d.skippedLines++
			d.columnDelta = 1 - col
		} else {
			d.columnDelta += size
		}
		atStart = false
	}
	return ctx.Err()
}

// Finish accepts literal XML whitespace, comments and processing instructions.
// Reading through EOF also checks the trailer when the source is gzip.
func (d *Document) Finish(ctx context.Context) error {
	for ctx.Err() == nil {
		next, err := d.input.Peek(1)
		if err == io.EOF {
			break
		}
		if err != nil {
			return err
		}
		switch next[0] {
		case ' ', '\t', '\r', '\n':
			d.input.Discard(1) // Peek confirmed that this byte is buffered.
		case '<':
			token, err := d.Token()
			if err != nil {
				return err
			}
			switch t := token.(type) {
			case xml.Comment:
				continue
			case xml.ProcInst:
				if !strings.EqualFold(t.Target, "xml") {
					continue
				}
			case xml.StartElement:
				return fmt.Errorf("unexpected <%s> after XML root", t.Name.Local)
			}
			return errors.New("unexpected markup after XML root")
		default:
			return errors.New("unexpected text after XML root")
		}
	}
	return ctx.Err()
}
