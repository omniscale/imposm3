package import_

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	osm "github.com/omniscale/go-osm/v2"
	"github.com/omniscale/imposm3/cache"
	"github.com/omniscale/imposm3/config"
	"github.com/omniscale/imposm3/mapping"
)

func TestOverwriteCacheValidatesPbfHeader(t *testing.T) {
	dir := t.TempDir()
	c := cache.NewOSMCache(dir)
	if err := c.Open(); err != nil {
		t.Fatal(err)
	}
	way := osm.Way{Element: osm.Element{ID: 42}, Refs: []int64{1, 2}}
	if err := c.Ways.PutWay(&way); err != nil {
		t.Fatal(err)
	}
	c.Close()

	m, err := mapping.New([]byte("tables: {}"))
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	opts := config.Import{Base: config.Base{CacheDir: dir}, Overwritecache: true}
	opts.Read = filepath.Join(dir, "replacement.pbf")
	for _, name := range []string{"missing file", "truncated header"} {
		t.Run(name, func(t *testing.T) {
			if name == "truncated header" {
				if err := os.WriteFile(opts.Read, []byte{0, 0, 0, 12, 1}, 0644); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := readPbf(opts, c, m, nil); err == nil || !strings.Contains(err.Error(), opts.Read) {
				t.Fatalf("reading %s: %v", opts.Read, err)
			}
			if err := c.OpenExisting(); err != nil {
				t.Fatal(err)
			}
			defer c.Close()
			if _, err := c.Ways.GetWay(way.ID); err != nil {
				t.Fatalf("reading original way after failed overwrite: %v", err)
			}
		})
	}

	opts.Read = "../vendor/github.com/omniscale/go-osm/v2/parser/pbf/monaco-20150428.osm.pbf"
	counts, err := readPbf(opts, c, m, nil)
	if err != nil {
		t.Fatal(err)
	}
	if counts.Ways.Current == 0 {
		t.Fatal("replacement PBF contained no ways")
	}
	if err := c.OpenExisting(); err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if _, err := c.Ways.GetWay(way.ID); err != cache.ErrNotFound {
		t.Fatalf("old way survived replacement: %v", err)
	}
}
