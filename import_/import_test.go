package import_

import (
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	osm "github.com/omniscale/go-osm/v3"
	"github.com/omniscale/imposm3/cache"
	"github.com/omniscale/imposm3/config"
	"github.com/omniscale/imposm3/database"
	"github.com/omniscale/imposm3/mapping"
)

type finalizationDB struct {
	database.FullDB
	steps          []string
	generalizeTime time.Duration
	generalizeErr  error
}

func (db *finalizationDB) Generalize() error {
	time.Sleep(db.generalizeTime)
	db.steps = append(db.steps, "generalize")
	return db.generalizeErr
}

func (db *finalizationDB) Optimize() error {
	db.steps = append(db.steps, "optimize")
	return nil
}

func (db *finalizationDB) Finish() error {
	db.steps = append(db.steps, "indexes")
	return nil
}

func TestFinishImport(t *testing.T) {
	db := &finalizationDB{}
	if err := finishImport(db, true, nil); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(db.steps, []string{"generalize", "optimize", "indexes"}) {
		t.Fatal(db.steps)
	}
}

func TestFinishImportWaitsForCompaction(t *testing.T) {
	for _, tc := range []struct {
		name   string
		sqlErr error
		want   []string
	}{
		{"indexes built", nil, []string{"generalize", "indexes"}},
		{"SQL failed", errors.New("generalization failed"), []string{"generalize"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				db := &finalizationDB{generalizeTime: time.Second, generalizeErr: tc.sqlErr}
				compactErr := errors.New("compaction failed")
				start := time.Now()
				err := finishImport(db, false, func() error {
					time.Sleep(2 * time.Second)
					return compactErr
				})
				// The virtual clock reads 1s on an early return, 3s for serial
				// execution, and 2s when both phases overlap and are joined.
				if elapsed := time.Since(start); elapsed != 2*time.Second {
					t.Errorf("finalization took %s, want 2s", elapsed)
				}
				if !slices.Equal(db.steps, tc.want) {
					t.Errorf("SQL steps: %v, want %v", db.steps, tc.want)
				}
				if !errors.Is(err, compactErr) || (tc.sqlErr != nil && !errors.Is(err, tc.sqlErr)) {
					t.Fatalf("finalization error: %v", err)
				}
			})
		})
	}
}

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

	opts.Read = "../vendor/github.com/omniscale/go-osm/v3/parser/pbf/monaco-20150428.osm.pbf"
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
