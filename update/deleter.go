package update

import (
	"math"

	osm "github.com/omniscale/go-osm/v3"
	"github.com/omniscale/imposm3/cache"
	"github.com/omniscale/imposm3/database"
	"github.com/omniscale/imposm3/element"
	"github.com/omniscale/imposm3/expire"
	"github.com/omniscale/imposm3/mapping"
)

type Deleter struct {
	delDb            database.Deleter
	osmCache         *cache.OSMCache
	diffCache        *cache.DiffCache
	tmPoints         mapping.NodeMatcher
	tmLineStrings    mapping.WayMatcher
	tmPolygons       mapping.RelWayMatcher
	tmRelation       mapping.RelationMatcher
	tmRelationMember mapping.RelationMatcher
	expireor         expire.Expireor
	singleIDSpace    bool

	// Cache deleted nodes with lat/long and ways with refs, to be able to
	// calculate expire tiles when nodes/ways are removed before the depending
	// ways/relations.
	deletedNodes map[int64]osm.Coord
	deletedWays  map[int64][]int64

	// Cache deleted elements to avoid processing them multiple times.
	deletedRelations map[int64]struct{}
	deletedMembers   map[int64]struct{}
}

func NewDeleter(db database.Deleter, osmCache *cache.OSMCache, diffCache *cache.DiffCache,
	singleIDSpace bool,
	tmPoints mapping.NodeMatcher,
	tmLineStrings mapping.WayMatcher,
	tmPolygons mapping.RelWayMatcher,
	tmRelation mapping.RelationMatcher,
	tmRelationMember mapping.RelationMatcher,
) *Deleter {
	return &Deleter{
		delDb:            db,
		osmCache:         osmCache,
		diffCache:        diffCache,
		tmPoints:         tmPoints,
		tmLineStrings:    tmLineStrings,
		tmPolygons:       tmPolygons,
		tmRelation:       tmRelation,
		tmRelationMember: tmRelationMember,
		singleIDSpace:    singleIDSpace,
		deletedNodes:     make(map[int64]osm.Coord),
		deletedRelations: make(map[int64]struct{}),
		deletedWays:      make(map[int64][]int64),
		deletedMembers:   make(map[int64]struct{}),
	}
}

func (d *Deleter) SetExpireor(exp expire.Expireor) {
	d.expireor = exp
}

func (d *Deleter) DeletedMemberWays() map[int64]struct{} {
	return d.deletedMembers
}

func (d *Deleter) nodeID(id int64) int64 {
	return id
}

func (d *Deleter) WayID(id int64) int64 {
	if !d.singleIDSpace {
		return id
	}
	return -id
}

func (d *Deleter) RelID(id int64) int64 {
	if !d.singleIDSpace {
		return -id
	}
	return element.RelIDOffset - id
}

func (d *Deleter) deleteRelation(id int64, deleteRefs bool, deleteMembers bool) error {
	d.deletedRelations[id] = struct{}{}

	elem, err := d.osmCache.Relations.GetRelation(id)
	if err != nil {
		if err == cache.ErrNotFound {
			return nil
		}
		return err
	}
	if elem.Tags == nil {
		return nil
	}

	deleted := false
	deletedPolygon := false
	if matches := d.tmPolygons.MatchRelation(elem); len(matches) > 0 {
		if err := d.delDb.Delete(d.RelID(elem.ID), matches); err != nil {
			return err
		}
		deleted = true
		deletedPolygon = true
	}
	if matches := d.tmRelation.MatchRelation(elem); len(matches) > 0 {
		if err := d.delDb.Delete(d.RelID(elem.ID), matches); err != nil {
			return err
		}
		deleted = true
	}
	if matches := d.tmRelationMember.MatchRelation(elem); len(matches) > 0 {
		if err := d.delDb.Delete(d.RelID(elem.ID), matches); err != nil {
			return err
		}
		deleted = true
	}

	if deleteRefs {
		for _, m := range elem.Members {
			if m.Type == osm.WayMember {
				if err := d.diffCache.Ways.DeleteRef(m.ID, id); err != nil {
					return err
				}
			} else if m.Type == osm.NodeMember {
				if err := d.diffCache.CoordsRel.DeleteRef(m.ID, id); err != nil {
					return err
				}
			}
		}
	}

	if deleted && d.expireor != nil {
		err := d.osmCache.Ways.FillMembers(elem.Members)
		if err == cache.ErrNotFound {
			d.fillMembersFromDeleted(elem.Members)
		} else if err != nil {
			return err
		}
		for _, m := range elem.Members {
			if m.Way == nil {
				continue
			}
			err := d.osmCache.Coords.FillWay(m.Way)
			if err == cache.ErrNotFound {
				d.fillWayFromDeleted(m.Way)
			} else if err != nil {
				return err
			}
			expire.ExpireProjectedCoords(d.expireor, m.Way.Coords, 4326, deletedPolygon)
		}
	}
	return nil
}

func (d *Deleter) deleteWay(id int64, deleteRefs bool) error {
	d.deletedWays[id] = nil

	elem, err := d.osmCache.Ways.GetWay(id)
	if err != nil {
		if err == cache.ErrNotFound {
			return nil
		}
		return err
	}

	d.deletedWays[id] = elem.Refs
	if elem.Tags == nil {
		return nil
	}
	deleted := false
	deletedPolygon := false
	if matches := d.tmPolygons.MatchWay(elem); len(matches) > 0 {
		if err := d.delDb.Delete(d.WayID(elem.ID), matches); err != nil {
			return err
		}
		deleted = true
		deletedPolygon = true
	}
	if matches := d.tmLineStrings.MatchWay(elem); len(matches) > 0 {
		if err := d.delDb.Delete(d.WayID(elem.ID), matches); err != nil {
			return err
		}
		deleted = true
	}
	if deleted && deleteRefs {
		for _, n := range elem.Refs {
			if err := d.diffCache.Coords.DeleteRef(n, id); err != nil {
				return err
			}
		}
	}
	if deleted && d.expireor != nil {
		err := d.osmCache.Coords.FillWay(elem)
		if err == cache.ErrNotFound {
			d.fillWayFromDeleted(elem)
		} else if err != nil {
			return err
		}

		expire.ExpireProjectedCoords(d.expireor, elem.Coords, 4326, deletedPolygon)
	}
	return nil
}

func (d *Deleter) deleteNode(id int64) error {
	elem, err := d.osmCache.Nodes.GetNode(id)
	if err != nil {
		if err == cache.ErrNotFound {
			if elem, err := d.osmCache.Coords.GetCoord(id); err == nil {
				// Cache from Coords for fillWayFromDeleted.
				d.deletedNodes[id] = elem.Coord
			} else if err != cache.ErrNotFound {
				return err
			}
			return nil
		}
		return err
	}

	// Cache for fillWayFromDeleted.
	d.deletedNodes[id] = elem.Coord

	if elem.Tags == nil {
		return nil
	}
	deleted := false

	if matches := d.tmPoints.MatchNode(elem); len(matches) > 0 {
		if err := d.delDb.Delete(d.nodeID(elem.ID), matches); err != nil {
			return err
		}
		deleted = true
	}

	if deleted && d.expireor != nil {
		d.expireor.Expire(elem.X, elem.Y)
	}
	return nil
}

// Delete deletes the provided element from all matching tables. Depending
// elements are also removed (e.g. all ways and relations that are affected by
// a node).
func (d *Deleter) Delete(delElem osm.Diff) error {
	if delElem.Rel != nil {
		if err := d.deleteRelation(delElem.Rel.ID, true, true); err != nil {
			return err
		}
	} else if delElem.Way != nil {
		if err := d.deleteWay(delElem.Way.ID, true); err != nil {
			return err
		}

		if delElem.Modify || delElem.Create {
			// Delete depending elements even if the element is new.
			// Overlapping initial and diff imports can result in new elements
			// that are already imported.
			dependers, err := d.diffCache.Ways.GetRefs(delElem.Way.ID)
			if err != nil {
				return err
			}
			for _, rel := range dependers {
				if _, ok := d.deletedRelations[rel]; ok {
					continue
				}
				if err := d.deleteRelation(rel, false, false); err != nil {
					return err
				}
			}
		}
	} else if delElem.Node != nil {
		if err := d.deleteNode(delElem.Node.ID); err != nil {
			return err
		}
		if delElem.Modify || delElem.Create {
			// Delete depending elements even if the element is new.
			// Overlapping initial and diff imports can result in new elements
			// that are already imported.
			dependers, err := d.diffCache.Coords.GetRefs(delElem.Node.ID)
			if err != nil {
				return err
			}
			for _, way := range dependers {
				if _, ok := d.deletedWays[way]; ok {
					continue
				}
				if err := d.deleteWay(way, false); err != nil {
					return err
				}
				dependers, err := d.diffCache.Ways.GetRefs(way)
				if err != nil {
					return err
				}
				if len(dependers) >= 1 {
					// mark member ways from deleted relations for re-insert
					d.deletedMembers[way] = struct{}{}
				}
				for _, rel := range dependers {
					if _, ok := d.deletedRelations[rel]; ok {
						continue
					}
					if err := d.deleteRelation(rel, false, false); err != nil {
						return err
					}
				}
			}
			dependers, err = d.diffCache.CoordsRel.GetRefs(delElem.Node.ID)
			if err != nil {
				return err
			}
			for _, rel := range dependers {
				if _, ok := d.deletedRelations[rel]; ok {
					continue
				}
				if err := d.deleteRelation(rel, false, false); err != nil {
					return err
				}
			}
		}
		if delElem.Delete {
			if err := d.diffCache.Coords.Delete(delElem.Node.ID); err != nil {
				return err
			}
		}
	}
	return nil
}

func (d *Deleter) fillWayFromDeleted(w *osm.Way) {
	for _, id := range w.Refs[len(w.Coords):] {
		coord, ok := d.deletedNodes[id]
		if !ok {
			// Leave a gap for tile expiry. (0, 0) is a valid coordinate.
			coord = osm.Coord{X: math.NaN(), Y: math.NaN()}
		}
		w.Coords = append(w.Coords, coord)
	}
}

func (d *Deleter) fillMembersFromDeleted(members []osm.Member) {
	for i, m := range members {
		if m.Type == osm.WayMember && m.Way == nil {
			if refs, ok := d.deletedWays[m.ID]; ok {
				members[i].Way = &osm.Way{Element: osm.Element{ID: m.ID}, Refs: refs}
			}
		}
	}
}
