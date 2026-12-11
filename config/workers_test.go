package config

import (
	"runtime"
	"testing"
)

func TestWorkerCounts(t *testing.T) {
	for _, tt := range []struct {
		spec  string
		procs int
		want  WorkerCounts
	}{
		{defaultWorkerSpec, 32, WorkerCounts{24, 24, 16}},
		{"read:32,write:24,finalize:16", 32, WorkerCounts{32, 24, 16}},
		{"write:.75", 5, WorkerCounts{4, 4, 3}},
		{"finalize:.01,read:1,write:1.0", 3, WorkerCounts{1, 3, 1}},
		{"read:0,write:0,finalize:0", 32, WorkerCounts{1, 1, 1}},
		{"read:99999999999999999999999,write:40,finalize:1", 8, WorkerCounts{8, 8, 1}},
		{"finalize:.14", 100, WorkerCounts{75, 75, 14}},
		{defaultWorkerSpec, 1, WorkerCounts{1, 1, 1}},
	} {
		got, err := parseWorkers(tt.spec, tt.procs)
		if got != tt.want || err != nil {
			t.Errorf("parseWorkers(%q, %d) = %v, %v; want %v", tt.spec, tt.procs, got, err, tt.want)
		}
	}
}

func TestInvalidWorkerCounts(t *testing.T) {
	for _, spec := range []string{
		"", "read", "read:", ":1", "other:1", "write:.5,write:1", "read:1,", "read:2:3",
		"read:-3", "read:0.0", "write:-.1", "finalize:1.01", "write:NaN", "write:Inf", "write:1/2",
	} {
		if _, err := parseWorkers(spec, 32); err == nil {
			t.Errorf("expected -workers %q to fail", spec)
		}
	}
}

func TestImportWorkerFlag(t *testing.T) {
	previous := runtime.GOMAXPROCS(5)
	defer runtime.GOMAXPROCS(previous)
	if got := ParseImport([]string{"-mapping", "m.yml"}).Workers; got != (WorkerCounts{4, 4, 3}) {
		t.Errorf("default workers = %v", got)
	}
	if got := ParseImport([]string{"-mapping", "m.yml", "-workers", "finalize:1"}).Workers; got != (WorkerCounts{4, 4, 1}) {
		t.Errorf("workers with override = %v", got)
	}
}
