package binary

import (
	"fmt"
	"math"

	osm "github.com/omniscale/go-osm/v3"
)

// Store OSM's seven decimal places with an offset for the unsigned cache fields.
const (
	coordFactor = 1e7
	coordOffset = 180 * coordFactor
)

func CoordToInt(coord float64) uint32 {
	return uint32(math.Round(coord*coordFactor) + coordOffset)
}

func IntToCoord(coord uint32) float64 {
	return (float64(coord) - coordOffset) / coordFactor
}

func MarshalNode(node *osm.Node) ([]byte, error) {
	pbfNode := &Node{}
	pbfNode.fromWgsCoord(node.X, node.Y)
	pbfNode.Tags = tagsAsArray(node.Tags)
	return pbfNode.Marshal()
}

func UnmarshalNode(data []byte) (node *osm.Node, err error) {
	pbfNode := &Node{}
	err = pbfNode.Unmarshal(data)
	if err != nil {
		return nil, err
	}

	node = &osm.Node{}
	node.X, node.Y = pbfNode.wgsCoord()
	node.Tags, err = tagsFromArray(pbfNode.Tags)
	return node, err
}

func deltaPack(refs []int64) []int64 {
	deltas := make([]int64, len(refs))
	var last int64
	for i, ref := range refs {
		deltas[i] = ref - last
		last = ref
	}
	return deltas
}

func deltaUnpack(data []int64) {
	if len(data) < 2 {
		return
	}
	for i := 1; i < len(data); i++ {
		data[i] = data[i] + data[i-1]
	}
}

func MarshalWay(way *osm.Way) ([]byte, error) {
	// TODO reuse Way to avoid make(Tags) for each way in tagsAsArray
	pbfWay := &Way{}
	pbfWay.RefDeltas = deltaPack(way.Refs)
	pbfWay.Tags = tagsAsArray(way.Tags)
	return pbfWay.Marshal()
}

func UnmarshalWay(data []byte) (way *osm.Way, err error) {
	pbfWay := &Way{}
	err = pbfWay.Unmarshal(data)
	if err != nil {
		return nil, err
	}

	way = &osm.Way{}
	way.Refs = pbfWay.RefDeltas
	if way.Refs == nil {
		way.Refs = pbfWay.Refs
	}
	deltaUnpack(way.Refs)
	way.Tags, err = tagsFromArray(pbfWay.Tags)
	return way, err
}

func MarshalRelation(relation *osm.Relation) ([]byte, error) {
	pbfRelation := &Relation{}
	pbfRelation.MemberIds = make([]int64, len(relation.Members))
	pbfRelation.MemberTypes = make([]Relation_MemberType, len(relation.Members))
	pbfRelation.MemberRoles = make([]string, len(relation.Members))
	for i, m := range relation.Members {
		pbfRelation.MemberIds[i] = m.ID
		pbfRelation.MemberTypes[i] = Relation_MemberType(m.Type)
		pbfRelation.MemberRoles[i] = m.Role
	}
	pbfRelation.Tags = tagsAsArray(relation.Tags)
	return pbfRelation.Marshal()
}

func UnmarshalRelation(data []byte) (relation *osm.Relation, err error) {
	pbfRelation := &Relation{}
	err = pbfRelation.Unmarshal(data)
	if err != nil {
		return nil, err
	}

	if len(pbfRelation.MemberIds) != len(pbfRelation.MemberTypes) || len(pbfRelation.MemberIds) != len(pbfRelation.MemberRoles) {
		return nil, fmt.Errorf("inconsistent cached relation member lists")
	}
	relation = &osm.Relation{}
	relation.Members = make([]osm.Member, len(pbfRelation.MemberIds))
	for i := range pbfRelation.MemberIds {
		relation.Members[i].ID = pbfRelation.MemberIds[i]
		relation.Members[i].Type = osm.MemberType(pbfRelation.MemberTypes[i])
		relation.Members[i].Role = pbfRelation.MemberRoles[i]
	}
	//relation.Nodes = pbfRelation.Node
	relation.Tags, err = tagsFromArray(pbfRelation.Tags)
	return relation, err
}
