package pbf

import (
	"bytes"
	"compress/zlib"
	"context"
	structs "encoding/binary"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/omniscale/go-osm/v2/parser/pbf/internal/osmpbf"
	"google.golang.org/protobuf/proto"
)

// Discard unknown fields when decoding blocks to avoid retaining unused wire data.
var unmarshalOptions = proto.UnmarshalOptions{DiscardUnknown: true}

var supportedFeatured = map[string]bool{"OsmSchema-V0.6": true, "DenseNodes": true}

const (
	// PBF requires the uncompressed payload to be smaller than 32 MiB.
	rawBlobSizeLimit = 32 << 20
	// Bound the input allocation while allowing for zlib expansion and protobuf framing.
	maxSerializedBlobSize = 40 << 20
)

// decodeRawBlob decodes Blob PBF messages and returns either the raw bytes or
// the uncompressed zlib_data bytes. The result can contain encoded HeaderBlock
// or PrimitiveBlock PBF messages.
func decodeRawBlob(raw []byte) ([]byte, error) {
	blob := &osmpbf.Blob{}

	err := unmarshalOptions.Unmarshal(raw, blob)
	if err != nil {
		return nil, fmt.Errorf("unmarshaling blob: %w", err)
	}

	var encoding string
	for _, field := range [...]struct {
		name    string
		present bool
	}{
		{"raw", blob.HasRaw()}, {"zlib", blob.HasZlibData()}, {"lzma", blob.HasLzmaData()},
		{"bzip2", blob.HasOBSOLETEBzip2Data()}, {"lz4", blob.HasLz4Data()}, {"zstd", blob.HasZstdData()},
	} {
		if field.present {
			if encoding != "" {
				return nil, fmt.Errorf("conflicting PBF blob payloads: %s and %s", encoding, field.name)
			}
			encoding = field.name
		}
	}
	rawSize := int(blob.GetRawSize())
	switch encoding {
	case "raw":
		rawSize = len(blob.GetRaw())
	case "zlib":
	case "":
		return nil, errors.New("PBF blob has no recognized payload")
	default:
		return nil, fmt.Errorf("unsupported PBF blob compression: %s", encoding)
	}
	if rawSize < 0 || rawSize >= rawBlobSizeLimit {
		return nil, fmt.Errorf("invalid raw blob size %d", rawSize)
	}
	if encoding == "raw" {
		return blob.GetRaw(), nil
	}
	buf := bytes.NewReader(blob.GetZlibData())
	r, err := zlib.NewReader(buf)
	if err != nil {
		return nil, fmt.Errorf("start uncompressing ZLibData: %w", err)
	}
	defer r.Close()
	b := make([]byte, rawSize)
	if _, err := io.ReadFull(r, b); err != nil {
		return nil, fmt.Errorf("uncompressing ZLibData: %w", err)
	}
	var extra [1]byte
	if n, err := r.Read(extra[:]); n != 0 || err != io.EOF {
		if err != nil && err != io.EOF {
			return nil, err
		}
		return nil, errors.New("unexpected uncompressed blob size")
	}
	if buf.Len() != 0 {
		return nil, errors.New("trailing data after PBF zlib payload")
	}
	return b, nil
}

func decodePrimitiveBlock(blob []byte) (*osmpbf.PrimitiveBlock, error) {
	b, err := decodeRawBlob(blob)
	if err != nil {
		return nil, fmt.Errorf("decoding raw blob: %w", err)
	}
	block := &osmpbf.PrimitiveBlock{}
	if err = unmarshalOptions.Unmarshal(b, block); err != nil {
		return nil, fmt.Errorf("unmarshaling PrimitiveBlock: %w", err)
	}
	return block, nil
}

func decodeHeaderBlock(blob []byte) (*Header, error) {
	b, err := decodeRawBlob(blob)
	if err != nil {
		return nil, err
	}

	header := &osmpbf.HeaderBlock{}
	if err := unmarshalOptions.Unmarshal(b, header); err != nil {
		return nil, err
	}

	for _, feature := range header.GetRequiredFeatures() {
		if supportedFeatured[feature] != true {
			return nil, fmt.Errorf("unsupported required PBF feature %q", feature)
		}
	}

	result := &Header{}
	timestamp := header.GetOsmosisReplicationTimestamp()
	if timestamp != 0 {
		// keep result.Time zero if timestamp is 0
		result.Time = time.Unix(timestamp, 0)
	}
	result.Sequence = header.GetOsmosisReplicationSequenceNumber()
	result.RequiredFeatures = header.GetRequiredFeatures()
	result.OptionalFeatures = header.GetOptionalFeatures()
	return result, nil
}

type Header struct {
	Time     time.Time
	Sequence int64

	RequiredFeatures []string
	OptionalFeatures []string
}

func parseHeader(ctx context.Context, r io.Reader) (*Header, error) {
	data, err := nextBlock(ctx, r, "OSMHeader")
	if err != nil {
		return nil, fmt.Errorf("reading header: %w", err)
	}
	return decodeHeaderBlock(data)
}

// nextBlock skips extension blocks and returns the next OSM block of the expected type.
func nextBlock(ctx context.Context, r io.Reader, wantType string) ([]byte, error) {
	for ctx.Err() == nil {
		header, err := nextBlobHeader(r)
		if err == io.EOF {
			return nil, io.EOF
		}
		if err != nil {
			return nil, fmt.Errorf("reading next block header: %w", err)
		}
		size := header.GetDatasize()
		if size <= 0 || size > maxSerializedBlobSize {
			return nil, fmt.Errorf("invalid blob size %d", size)
		}

		switch blockType := header.GetType(); blockType {
		case wantType:
			data := make([]byte, size)
			if _, err := io.ReadFull(r, data); err != nil {
				return nil, fmt.Errorf("reading next block: %w", err)
			}
			return data, nil
		case "OSMHeader", "OSMData", "":
			return nil, fmt.Errorf("invalid block type, expected %s, got %q", wantType, blockType)
		default:
			if _, err := io.CopyN(io.Discard, r, int64(size)); err != nil {
				if err == io.EOF {
					err = io.ErrUnexpectedEOF
				}
				return nil, fmt.Errorf("skipping block %q: %w", blockType, err)
			}
		}
	}
	return nil, context.Cause(ctx)
}

func nextBlobHeader(r io.Reader) (*osmpbf.BlobHeader, error) {
	var size int32
	err := structs.Read(r, structs.BigEndian, &size)
	if err == io.EOF {
		return nil, err
	}
	if err != nil {
		return nil, fmt.Errorf("reading header size: %w", err)
	}

	var blobHeader = &osmpbf.BlobHeader{}

	if size <= 0 || size >= 64<<10 {
		return nil, fmt.Errorf("invalid blob header size %d", size)
	}
	data := make([]byte, size)
	n, err := io.ReadFull(r, data)
	if err != nil {
		return nil, fmt.Errorf("reading blob header: %w", err)
	}
	if n != int(size) {
		return nil, fmt.Errorf("reading blob header, only got %d bytes instead of %d", n, size)
	}

	err = unmarshalOptions.Unmarshal(data, blobHeader)
	if err != nil {
		return nil, fmt.Errorf("unmarshaling header: %w", err)
	}

	return blobHeader, nil
}
