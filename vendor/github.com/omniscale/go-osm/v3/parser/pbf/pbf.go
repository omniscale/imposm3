package pbf

import (
	"errors"
	"fmt"
	"math"
	"math/bits"
	"time"

	"github.com/omniscale/go-osm/v3"
	"github.com/omniscale/go-osm/v3/parser/pbf/internal/osmpbf"
)

func decodeTimestamp(ticks int64, granularity int32) (time.Time, error) {
	scale := int64(granularity)
	if scale <= 0 {
		return time.Time{}, fmt.Errorf("invalid PBF date_granularity %d", scale)
	}

	// Each group of 1000 ticks is exactly scale seconds. Splitting first
	// avoids overflowing milliseconds for dates that still fit in seconds.
	groups := ticks / 1000
	millis := (ticks % 1000) * scale
	seconds := millis / 1000
	millis %= 1000
	if millis < 0 {
		seconds--
		millis += 1000
	}
	// time.Time stores signed seconds relative to year 1.
	maxUnixSeconds := int64(math.MaxInt64) + (time.Time{}).Unix()
	if (groups > 0 && groups > (maxUnixSeconds-seconds)/scale) ||
		(groups < 0 && groups < (math.MinInt64-seconds)/scale) {
		return time.Time{}, fmt.Errorf("PBF timestamp out of range: %d ticks at %d ms", ticks, scale)
	}
	return time.Unix(groups*scale+seconds, millis*int64(time.Millisecond)), nil
}

func readMetadata(info *osmpbf.Info, granularity int32, stringtable stringTable) (*osm.Metadata, error) {
	if info == nil {
		return nil, nil
	}
	md := &osm.Metadata{
		Changeset: info.GetChangeset(),
		UserID:    info.GetUid(),
	}
	if info.HasTimestamp() {
		timestamp, err := decodeTimestamp(info.GetTimestamp(), granularity)
		if err != nil {
			return nil, err
		}
		md.Timestamp = timestamp
	}
	if info.GetUserSid() != 0 {
		name, err := stringtable.lookup(int64(info.GetUserSid()), "user_sid")
		if err != nil {
			return nil, err
		}
		md.UserName = name
	}
	if info.HasVersion() {
		md.Version = info.GetVersion()
	}
	return md, nil
}

// decodeCoordinate checks offset + raw*granularity in nanodegrees. The offset
// can bring a product larger than MaxInt64 back into range.
func decodeCoordinate(raw, offset, granularity int64) (float64, bool) {
	magnitude := uint64(raw)
	room := uint64(math.MaxInt64) - uint64(offset)
	if raw < 0 {
		magnitude = -magnitude
		room = uint64(offset) - (1 << 63) // unsigned distance to MinInt64
	}
	high, low := bits.Mul64(magnitude, uint64(granularity))
	if high != 0 || low > room {
		return 0, false
	}
	// Dividing by the exact 1e9 rounds only once, matching XML/OSC parsing.
	return float64(offset+raw*granularity) / 1e9, true
}

func setNodeCoordinates(node *osm.Node, lat, lon int64, block *osmpbf.PrimitiveBlock) error {
	granularity := int64(block.GetGranularity())
	var ok bool
	if node.Y, ok = decodeCoordinate(lat, block.GetLatOffset(), granularity); !ok {
		return fmt.Errorf("PBF node %d: latitude overflow", node.ID)
	}
	if node.X, ok = decodeCoordinate(lon, block.GetLonOffset(), granularity); !ok {
		return fmt.Errorf("PBF node %d: longitude overflow", node.ID)
	}
	if node.Y < -90 || node.Y > 90 || node.X < -180 || node.X > 180 {
		return fmt.Errorf("PBF node %d: coordinates out of range: lat=%g lon=%g", node.ID, node.Y, node.X)
	}
	return nil
}

func readDenseNodes(
	dense *osmpbf.DenseNodes,
	block *osmpbf.PrimitiveBlock,
	stringtable stringTable,
	allNodes bool,
	includeMD bool) (coords []osm.Node, nodes []osm.Node, err error) {

	ids, lats, lons := dense.GetId(), dense.GetLat(), dense.GetLon()
	count := len(ids)
	if len(lats) != count || len(lons) != count {
		return nil, nil, fmt.Errorf("PBF dense node count mismatch: IDs=%d, latitudes=%d, longitudes=%d", count, len(lats), len(lons))
	}

	info := dense.GetDenseinfo()
	if !includeMD {
		info = nil
	} else if info != nil {
		for _, field := range [...]struct {
			name string
			size int
		}{
			{"version", len(info.GetVersion())},
			{"timestamp", len(info.GetTimestamp())},
			{"changeset", len(info.GetChangeset())},
			{"uid", len(info.GetUid())},
			{"user_sid", len(info.GetUserSid())},
		} {
			if field.size != 0 && field.size != count {
				return nil, nil, fmt.Errorf("PBF dense node metadata %s count mismatch: expected %d, got %d", field.name, count, field.size)
			}
		}
	}

	var lastID int64
	var lastLon, lastLat int64

	var lastTimestamp int64
	var lastChangeset int64
	var lastUID int32
	var lastUserSID int32

	coords = make([]osm.Node, count)
	if allNodes {
		nodes = make([]osm.Node, 0, count)
	} else {
		// most nodes have no tags
		nodes = make([]osm.Node, 0, count/8)
	}
	remainingTags := dense.GetKeysVals()
	hasTags := len(remainingTags) != 0

	for i := range coords {
		if deltaOverflows(lastID, ids[i]) {
			return nil, nil, fmt.Errorf("PBF dense node ID delta overflow at position %d", i+1)
		}
		lastID += ids[i]
		if deltaOverflows(lastLon, lons[i]) || deltaOverflows(lastLat, lats[i]) {
			return nil, nil, fmt.Errorf("PBF dense node %d: coordinate delta overflow", lastID)
		}
		lastLon += lons[i]
		lastLat += lats[i]
		coords[i].ID = lastID
		if err := setNodeCoordinates(&coords[i], lastLat, lastLon, block); err != nil {
			return nil, nil, err
		}

		var metadata *osm.Metadata
		if info != nil {
			metadata = &osm.Metadata{}
			if len(info.GetVersion()) > 0 {
				metadata.Version = info.GetVersion()[i]
			}
			if len(info.GetTimestamp()) > 0 {
				delta := info.GetTimestamp()[i]
				if deltaOverflows(lastTimestamp, delta) {
					return nil, nil, errors.New("PBF dense timestamp delta overflow")
				}
				lastTimestamp += delta
				metadata.Timestamp, err = decodeTimestamp(lastTimestamp, block.GetDateGranularity())
				if err != nil {
					return nil, nil, err
				}
			}
			if len(info.GetChangeset()) > 0 {
				if deltaOverflows(lastChangeset, info.GetChangeset()[i]) {
					return nil, nil, fmt.Errorf("PBF dense node %d: changeset delta overflow", lastID)
				}
				lastChangeset += info.GetChangeset()[i]
				metadata.Changeset = lastChangeset
			}
			if len(info.GetUid()) > 0 {
				if deltaOverflows(lastUID, info.GetUid()[i]) {
					return nil, nil, fmt.Errorf("PBF dense node %d: uid delta overflow", lastID)
				}
				lastUID += info.GetUid()[i]
				metadata.UserID = lastUID
			}
			if len(info.GetUserSid()) > 0 {
				if deltaOverflows(lastUserSID, info.GetUserSid()[i]) {
					return nil, nil, fmt.Errorf("PBF dense node %d: user_sid delta overflow", lastID)
				}
				lastUserSID += info.GetUserSid()[i]
				metadata.UserName, err = stringtable.lookup(int64(lastUserSID), "user_sid")
				if err != nil {
					return nil, nil, fmt.Errorf("PBF dense node %d: %w", lastID, err)
				}
			}
		}
		var tags map[string]string
		addToNodes := allNodes
		if hasTags {
			tags, remainingTags, err = parseDenseNodeTags(stringtable, remainingTags)
			if err != nil {
				return nil, nil, fmt.Errorf("PBF dense node %d: %w", lastID, err)
			}
			if tags != nil {
				if _, ok := tags["created_by"]; len(tags) > 1 || !ok {
					// don't add nodes with only created_by tag to nodes
					addToNodes = true
				}
			}
		}
		if addToNodes {
			nd := coords[i]
			nd.Tags = tags
			nd.Metadata = metadata
			nodes = append(nodes, nd)
		}
	}

	if len(remainingTags) != 0 {
		return nil, nil, fmt.Errorf("PBF dense nodes: %d trailing tag entries", len(remainingTags))
	}
	return coords, nodes, nil
}

func parseDenseNodeTags(stringtable stringTable, keysVals []int32) (map[string]string, []int32, error) {
	var result map[string]string
	for len(keysVals) > 0 {
		key := keysVals[0]
		if key == 0 {
			return result, keysVals[1:], nil
		}
		if len(keysVals) < 2 || keysVals[1] == 0 {
			return nil, nil, errors.New("missing tag value")
		}
		if result == nil {
			result = make(map[string]string)
		}
		if err := stringtable.addTag(result, int64(key), int64(keysVals[1])); err != nil {
			return nil, nil, err
		}
		keysVals = keysVals[2:]
	}
	return nil, nil, errors.New("missing tag list terminator")
}

func parseTags(stringtable stringTable, keys, vals []uint32) (map[string]string, error) {
	if len(keys) != len(vals) {
		return nil, fmt.Errorf("tag count mismatch: keys=%d, values=%d", len(keys), len(vals))
	}
	if len(keys) == 0 {
		return nil, nil
	}
	tags := make(map[string]string, len(keys))
	for i := range keys {
		if err := stringtable.addTag(tags, int64(keys[i]), int64(vals[i])); err != nil {
			return nil, err
		}
	}
	return tags, nil
}

func readNodes(
	nodes []*osmpbf.Node,
	block *osmpbf.PrimitiveBlock,
	stringtable stringTable,
	allNodes bool,
	includeMD bool,
) ([]osm.Node, []osm.Node, error) {

	coords := make([]osm.Node, len(nodes))
	nds := make([]osm.Node, 0, len(nodes)/8)
	for i, node := range nodes {
		id := node.GetId()
		coords[i].ID = id
		if err := setNodeCoordinates(&coords[i], node.GetLat(), node.GetLon(), block); err != nil {
			return nil, nil, err
		}
		var tags map[string]string
		var metadata *osm.Metadata
		var err error
		addToNodes := allNodes
		if includeMD {
			metadata, err = readMetadata(node.GetInfo(), block.GetDateGranularity(), stringtable)
			if err != nil {
				return nil, nil, fmt.Errorf("PBF node %d: %w", id, err)
			}
		}
		tags, err = parseTags(stringtable, node.GetKeys(), node.GetVals())
		if err != nil {
			return nil, nil, fmt.Errorf("PBF node %d: %w", id, err)
		}
		if tags != nil {
			if _, ok := tags["created_by"]; len(tags) > 1 || !ok {
				// don't add nodes with only created_by tag to nodes
				addToNodes = true
			}
		}
		if addToNodes {
			nd := coords[i]
			nd.Tags = tags
			nd.Metadata = metadata
			nds = append(nds, nd)
		}
	}
	return coords, nds, nil
}

func deltaOverflows[T int32 | int64](previous, delta T) bool {
	sum := previous + delta
	return (delta > 0 && sum < previous) || (delta < 0 && sum > previous)
}

func parseDeltaRefs(refs []int64) ([]int64, error) {
	result := make([]int64, len(refs))
	var lastRef int64

	for i, refDelta := range refs {
		if deltaOverflows(lastRef, refDelta) {
			return nil, fmt.Errorf("reference ID overflow at position %d", i+1)
		}
		lastRef += refDelta
		result[i] = lastRef
	}
	return result, nil
}

func readWays(
	ways []*osmpbf.Way,
	block *osmpbf.PrimitiveBlock,
	stringtable stringTable,
	includeMD bool,
) ([]osm.Way, error) {

	result := make([]osm.Way, len(ways))

	for i, way := range ways {
		id := way.GetId()
		result[i].ID = id
		tags, err := parseTags(stringtable, way.GetKeys(), way.GetVals())
		if err != nil {
			return nil, fmt.Errorf("PBF way %d: %w", id, err)
		}
		result[i].Tags = tags
		result[i].Refs, err = parseDeltaRefs(way.GetRefs())
		if err != nil {
			return nil, fmt.Errorf("PBF way %d: %w", id, err)
		}
		if includeMD {
			metadata, err := readMetadata(way.GetInfo(), block.GetDateGranularity(), stringtable)
			if err != nil {
				return nil, fmt.Errorf("PBF way %d: %w", id, err)
			}
			result[i].Metadata = metadata
		}
	}
	return result, nil
}

func parseRelationMembers(rel *osmpbf.Relation, stringtable stringTable) ([]osm.Member, error) {
	count := len(rel.GetMemids())
	if len(rel.GetRolesSid()) != count || len(rel.GetTypes()) != count {
		return nil, fmt.Errorf("PBF relation %d: member count mismatch: IDs=%d, roles=%d, types=%d",
			rel.GetId(), count, len(rel.GetRolesSid()), len(rel.GetTypes()))
	}
	result := make([]osm.Member, count)

	var lastID int64
	for i, delta := range rel.GetMemids() {
		if deltaOverflows(lastID, delta) {
			return nil, fmt.Errorf("PBF relation %d: member ID overflow at position %d", rel.GetId(), i+1)
		}
		lastID += delta
		switch memberType := rel.GetTypes()[i]; memberType {
		case osmpbf.Relation_NODE, osmpbf.Relation_WAY, osmpbf.Relation_RELATION:
			result[i].Type = osm.MemberType(memberType)
		default:
			return nil, fmt.Errorf("PBF relation %d member %d: invalid type %d", rel.GetId(), lastID, memberType)
		}
		result[i].ID = lastID
		role, err := stringtable.lookup(int64(rel.GetRolesSid()[i]), "role")
		if err != nil {
			return nil, fmt.Errorf("PBF relation %d member %d: %w", rel.GetId(), lastID, err)
		}
		result[i].Role = role
	}
	return result, nil
}

func readRelations(
	relations []*osmpbf.Relation,
	block *osmpbf.PrimitiveBlock,
	stringtable stringTable,
	includeMD bool,
) ([]osm.Relation, error) {

	result := make([]osm.Relation, len(relations))

	for i, relation := range relations {
		id := relation.GetId()
		result[i].ID = id
		tags, err := parseTags(stringtable, relation.GetKeys(), relation.GetVals())
		if err != nil {
			return nil, fmt.Errorf("PBF relation %d: %w", id, err)
		}
		result[i].Tags = tags
		result[i].Members, err = parseRelationMembers(relation, stringtable)
		if err != nil {
			return nil, err
		}
		if includeMD {
			metadata, err := readMetadata(relation.GetInfo(), block.GetDateGranularity(), stringtable)
			if err != nil {
				return nil, fmt.Errorf("PBF relation %d: %w", id, err)
			}
			result[i].Metadata = metadata
		}
	}
	return result, nil
}

type stringTable []string

func (s stringTable) lookup(index int64, field string) (string, error) {
	if index < 0 || index >= int64(len(s)) {
		return "", fmt.Errorf("%s string table index %d out of range (size %d)", field, index, len(s))
	}
	return s[index], nil
}

func (s stringTable) addTag(tags map[string]string, key, value int64) error {
	if key <= 0 || key >= int64(len(s)) {
		return fmt.Errorf("invalid tag key string table index %d (size %d)", key, len(s))
	}
	if value <= 0 || value >= int64(len(s)) {
		return fmt.Errorf("invalid tag value string table index %d (size %d)", value, len(s))
	}
	tags[s[key]] = s[value]
	return nil
}

func newStringTable(source *osmpbf.StringTable) (stringTable, error) {
	if source == nil {
		return nil, errors.New("missing PBF string table")
	}
	entries := source.GetS()
	if len(entries) == 0 || len(entries[0]) != 0 {
		return nil, errors.New("PBF string table must have an empty entry at index 0")
	}
	result := make(stringTable, len(entries))
	for i, bytes := range entries {
		result[i] = string(bytes)
	}
	return result, nil
}
