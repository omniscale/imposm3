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

func TestReaderCpus(t *testing.T) {
	p, r, w, n, c := readersForCpus(1)
	if p != 1 && r != 1 && w != 1 && n != 1 && c != 1 {
		t.Fatal(p, r, w, n, c)
	}

	p, r, w, n, c = readersForCpus(2)
	if p != 2 && r != 1 && w != 1 && n != 1 && c != 1 {
		t.Fatal(p, r, w, n, c)
	}

	p, r, w, n, c = readersForCpus(4)
	if p != 3 && r != 1 && w != 1 && n != 1 && c != 1 {
		t.Fatal(p, r, w, n, c)
	}

	p, r, w, n, c = readersForCpus(8)
	if p != 6 && r != 2 && w != 2 && n != 2 && c != 2 {
		t.Fatal(p, r, w, n, c)
	}

	p, r, w, n, c = readersForCpus(12)
	if p != 8 && r != 3 && w != 3 && n != 3 && c != 3 {
		t.Fatal(p, r, w, n, c)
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
