package query

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"strconv"
	"strings"

	osm "github.com/omniscale/go-osm/v3"
	"github.com/omniscale/imposm3/cache"
	"github.com/omniscale/imposm3/log"
)

var flags = flag.NewFlagSet("query-cache", flag.ExitOnError)

var (
	nodeIDs     = flags.String("node", "", "node")
	wayIDs      = flags.String("way", "", "way")
	relIDs      = flags.String("rel", "", "relation")
	full        = flags.Bool("full", false, "recurse into relations/ways")
	deps        = flags.Bool("deps", false, "show dependent ways/relations")
	cacheSnappy = flags.Bool("cache-snappy", false, "compress newly written LevelDB cache blocks with Snappy")
	cachedir    = flags.String("cachedir", "/tmp/imposm", "cache directory")
)

type nodes map[string]*node
type ways map[string]*way
type relations map[string]*relation

type node struct {
	osm.Element
	Lat, Long float64
	Ways      ways `json:"ways,omitempty"`
}

type way struct {
	osm.Way
	Nodes     nodes     `json:"nodes,omitempty"`
	Relations relations `json:"relations,omitempty"`
}

type relation struct {
	osm.Relation
	Ways ways `json:"ways,omitempty"`
}

type result struct {
	Nodes     nodes     `json:"nodes,omitempty"`
	Ways      ways      `json:"ways,omitempty"`
	Relations relations `json:"relations,omitempty"`
}

func collectRelations(osmCache *cache.OSMCache, ids []int64, recurse bool) relations {
	rels := make(relations)
	for _, id := range ids {
		sid := strconv.FormatInt(id, 10)
		rel, err := osmCache.Relations.GetRelation(id)
		if err == cache.ErrNotFound {
			rels[sid] = nil
		} else if err != nil {
			log.Fatalf("[error] Reading relation %d: %v", id, err)
		} else {
			rels[sid] = &relation{*rel, nil}
			if recurse {
				memberWayIDs := []int64{}
				for _, m := range rel.Members {
					if m.Type == osm.WayMember {
						memberWayIDs = append(memberWayIDs, m.ID)
					}
				}
				rels[sid].Ways = collectWays(osmCache, nil, memberWayIDs, true, false)

			}
		}
	}
	return rels
}

func collectWays(osmCache *cache.OSMCache, diffCache *cache.DiffCache, ids []int64, recurse, deps bool) ways {
	ws := make(ways)
	for _, id := range ids {
		sid := strconv.FormatInt(id, 10)
		w, err := osmCache.Ways.GetWay(id)
		if err == cache.ErrNotFound {
			ws[sid] = nil
		} else if err != nil {
			log.Fatalf("[error] Reading way %d: %v", id, err)
		} else {
			ws[sid] = &way{*w, nil, nil}
			if recurse {
				ws[sid].Nodes = collectNodes(osmCache, nil, w.Refs, false)
			}
			if deps {
				rels, err := diffCache.Ways.GetRefs(id)
				if err != nil {
					log.Fatalf("[error] Reading relation references for way %d: %v", id, err)
				}
				if len(rels) != 0 {
					ws[sid].Relations = collectRelations(osmCache, rels, false)
				}
			}
		}
	}
	return ws
}

func collectNodes(osmCache *cache.OSMCache, diffCache *cache.DiffCache, ids []int64, deps bool) nodes {
	ns := make(nodes)
	for _, id := range ids {
		sid := strconv.FormatInt(id, 10)
		n, err := osmCache.Nodes.GetNode(id)
		if err != cache.ErrNotFound && err != nil {
			log.Fatalf("[error] Reading node %d: %v", id, err)
		}
		if n == nil {
			n, err = osmCache.Coords.GetCoord(id)
			if err == cache.ErrNotFound {
				ns[sid] = nil
			} else if err != nil {
				log.Fatalf("[error] Reading coordinates for node %d: %v", id, err)
			}
		}
		if n != nil {
			ns[sid] = &node{Element: n.Element, Lat: n.Y, Long: n.X}
			if deps {
				ways, err := diffCache.Coords.GetRefs(id)
				if err != nil {
					log.Fatalf("[error] Reading way references for node %d: %v", id, err)
				}
				if len(ways) != 0 {
					ns[sid].Ways = collectWays(osmCache, diffCache, ways, false, true)
				}
			}
		}
	}
	return ns
}

func Usage() {
	fmt.Fprintf(os.Stderr, "Usage of %s %s:\n\n", os.Args[0], os.Args[1])
	flags.PrintDefaults()
	fmt.Fprintln(os.Stderr, "\nQuery cache for nodes/ways/relations.")
	os.Exit(1)
}

func printJSON(obj any) {
	bytes, err := json.MarshalIndent(obj, "", "  ")
	if err != nil {
		log.Fatalf("[error] Encoding query result: %v", err)
	}
	fmt.Println(string(bytes))
}

func splitIDs(ids string) []int64 {
	result := []int64{}
	for s := range strings.SplitSeq(ids, ",") {
		id, err := strconv.ParseInt(s, 10, 64)
		if err != nil {
			log.Fatalf("[error] Parsing element ID: %v", err)
		}
		result = append(result, id)
	}
	return result
}

func Query(args []string) {
	flags.Usage = Usage

	if len(args) == 0 {
		Usage()
	}

	err := flags.Parse(args)
	if err != nil {
		log.Fatalf("[error] Parsing query-cache options: %v", err)
	}

	osmCache := cache.NewOSMCache(*cachedir)
	osmCache.Snappy = *cacheSnappy
	err = osmCache.Open()
	if err != nil {
		log.Fatalf("[error] Opening OSM cache: %v", err)
	}
	diffCache := cache.NewDiffCache(*cachedir)
	diffCache.Snappy = *cacheSnappy
	err = diffCache.Open()
	if err != nil {
		log.Fatalf("[error] Opening diff cache: %v", err)
	}

	if *full && *deps {
		log.Fatal("[error] Cannot use -full and -deps together")
	}

	result := result{}

	if *relIDs != "" {
		ids := splitIDs(*relIDs)
		result.Relations = collectRelations(osmCache, ids, *full)
	}

	if *wayIDs != "" {
		ids := splitIDs(*wayIDs)
		result.Ways = collectWays(osmCache, diffCache, ids, *full, *deps)
	}

	if *nodeIDs != "" {
		ids := splitIDs(*nodeIDs)
		result.Nodes = collectNodes(osmCache, diffCache, ids, *deps)
	}

	printJSON(result)
}
