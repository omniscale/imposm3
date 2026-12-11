package reader

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/omniscale/imposm3/cache"
	"github.com/omniscale/imposm3/mapping"
	"github.com/omniscale/imposm3/stats"
)

func TestReadPoolSize(t *testing.T) {
	for _, tt := range []struct{ workers, want int }{{1, 1}, {2, 1}, {5, 3}, {24, 12}} {
		if got := readPoolSize(tt.workers); got != tt.want {
			t.Errorf("readPoolSize(%d) = %d, want %d", tt.workers, got, tt.want)
		}
	}
}

func TestReadPbfReportsCorruptBlock(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "corrupt.pbf")
	// A raw empty OSMHeader followed by a malformed OSMData blob.
	data := append([]byte{0, 0, 0, 13, 10, 9}, "OSMHeader"...)
	data = append(data, 24, 2, 10, 0, 0, 0, 0, 11, 10, 7)
	data = append(data, "OSMData"...)
	data = append(data, 24, 1, 255)
	if err := os.WriteFile(path, data, 0644); err != nil {
		t.Fatal(err)
	}
	c := cache.NewOSMCache(dir)
	if err := c.Open(); err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	m, err := mapping.FromFile("../example-mapping.yml")
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	progress := stats.NewStatsReporter()
	defer progress.Stop()
	err = ReadPbf(path, c, progress, m, nil)
	if err == nil || !strings.Contains(err.Error(), path) || !strings.Contains(err.Error(), "unmarshaling blob") {
		t.Fatalf("reading corrupt PBF: %v", err)
	}
}
