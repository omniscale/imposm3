go-osm
======

go-osm is a Go library for parsing OpenStreetMap data and following replication
updates. It is used by Imposm.

[API documentation on pkg.go.dev](https://pkg.go.dev/github.com/omniscale/go-osm/v3)

### License

go-osm is released as open source under the Apache License 2.0. See LICENSE.

### Reading OSM data

The root package, `github.com/omniscale/go-osm/v3`, defines the types shared
by all parsers, including `osm.Node`, `osm.Way`, and `osm.Relation`. Choose a
subpackage under `parser` for your input format. Each parser reads from an
`io.Reader` and accepts a `context.Context` for cancellation.

- **[parser/pbf](parser/pbf)** reads `.osm.pbf` extracts in parallel. Configure
  channels for the element types you need.
- **[parser/diff](parser/diff)** reads `.osc` and `.osc.gz` files. Each
  `osm.Diff` pairs a create, modify, or delete operation with the affected
  node, way, or relation.
- **[parser/changeset](parser/changeset)** reads plain or gzipped changeset XML.
  Use it for information about an editing session, such as its author, bounding
  box, number of edits, tags, and discussion comments.

Both the PBF and diff parsers support `IncludeMetadata` when you need element
versions, timestamps, or changeset IDs.

For example, to count the ways in a PBF extract, supply just the `Ways` channel.
Read the batches while `Parse` runs. By default the parser closes the channel
when it finishes, and `Error` returns the parse result.

```go
func countWays(ctx context.Context, r io.Reader) (int, error) {
	ways := make(chan []osm.Way)
	p := pbf.New(r, pbf.Config{Ways: ways})
	go p.Parse(ctx)

	var count int
	for batch := range ways {
		count += len(batch)
	}
	return count, p.Error()
}
```

### Following replication updates

Use [replication/diff](replication/diff) to keep a local OSM dataset up to date,
or [replication/changeset](replication/changeset) to follow changeset activity.
Both offer `NewDownloader` to fetch files starting at a chosen sequence and
`NewReader` to follow a local directory populated by another downloader.

Both return a [replication.Source](replication). Range over `source.Sequences()`,
check `seq.Error`, then open `seq.Filename` with the corresponding parser.
For diff replication, [state](state) reads and writes `state.txt` files. Save
the last successfully applied sequence and resume at that number plus one.

### Migrating to v3

Use `github.com/omniscale/go-osm/v3` for the root package and its subpackages,
for example `github.com/omniscale/go-osm/v3/parser/pbf`.

- `osm.Node` embeds `osm.Coord`. Use `node.X` for longitude and `node.Y` for
  latitude. In struct literals, write `osm.Node{Coord: osm.Coord{X: lon, Y: lat}}`.
- `Way.Coords []osm.Coord` replaces `Way.Nodes []osm.Node`. The PBF and diff
  parsers populate `way.Refs` and leave `way.Coords` nil. When resolving a way,
  store each referenced node's `Coord` at the matching index in `way.Coords`.

If upgrading from a release before v2, also update the parser calls.

- Use `p.Header(ctx)` to read a PBF header before parsing. After a successful
  header read, `p.Parse(ctx)` can use a separate deadline and reuse the header.
- For gzip-compressed diffs and changesets, use `p := diff.NewGZIP(r, conf)`
  or `p := changeset.NewGZIP(r, conf)`. Handle configuration and gzip header
  errors from `p.Parse(ctx)`. Both constructors leave the input unread.
