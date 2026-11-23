package update

import (
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/omniscale/go-osm/v2/replication"
	diffstate "github.com/omniscale/go-osm/v2/state"
)

func TestSequenceFromFiles(t *testing.T) {
	for _, tc := range []struct {
		name       string
		checkpoint int
		input      []int // zero denotes a file without a state file
		force      bool
		want       []int
		wantErr    string
	}{
		{"already imported prefix", 10, []int{9, 10, 11, 12}, false, []int{11, 12}, ""},
		{"first numbered file establishes sequence", 0, []int{0, 30, 31}, false, []int{0, 30, 31}, ""},
		{"unnumbered between diffs", 10, []int{11, 0, 12}, false, []int{11, 0, 12}, ""},
		{"gap after checkpoint", 10, []int{12}, false, nil, "expected diff sequence 11, got 12"},
		{"gap in batch", 10, []int{11, 0, 13}, false, nil, "expected diff sequence 12, got 13"},
		{"gap without checkpoint", 0, []int{30, 32}, false, nil, "expected diff sequence 31, got 32"},
		{"duplicate in batch", 10, []int{11, 11}, false, nil, "expected diff sequence 12, got 11"},
		{"out of order", 10, []int{11, 10}, false, nil, "expected diff sequence 12, got 10"},
		{"force replay", 10, []int{9, 10, 11}, true, []int{9, 10, 11}, ""},
		{"force with gap", 10, []int{12}, true, nil, "expected diff sequence 11, got 12"},
		{"gap in forced replay", 10, []int{8, 10}, true, nil, "expected diff sequence 9, got 10"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			checkpoint := filepath.Join(dir, LastStateFilename)
			writeState := func(path string, seq int) {
				// Consecutive sequence numbers can be published days apart.
				state := diffstate.DiffState{Sequence: seq, Time: time.Date(2024, 1, seq, 0, 0, 0, 0, time.UTC)}
				if err := diffstate.WriteFile(path, &state); err != nil {
					t.Fatal(err)
				}
			}
			if tc.checkpoint != 0 {
				writeState(checkpoint, tc.checkpoint)
			}
			var files []string
			for _, seq := range tc.input {
				base := filepath.Join(dir, fmt.Sprint(seq))
				if seq != 0 {
					writeState(base+".state.txt", seq)
				}
				files = append(files, base+".osc.gz")
			}
			seqs, err := sequenceFromFiles(files, checkpoint, tc.force)
			if tc.wantErr != "" {
				if seqs != nil || err == nil || !strings.Contains(err.Error(), tc.wantErr) ||
					!strings.Contains(err.Error(), files[len(files)-1]) {
					t.Fatalf("expected %q for last file before importing any diffs, got %v", tc.wantErr, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			var got []int
			for seq := range seqs {
				got = append(got, seq.Sequence)
			}
			if !slices.Equal(got, tc.want) {
				t.Errorf("sequences = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestDownloadedSequenceMismatch(t *testing.T) {
	statePath := filepath.Join(t.TempDir(), "011.state.txt")
	if err := diffstate.WriteFile(statePath, &diffstate.DiffState{Sequence: 12, Time: time.Now().UTC()}); err != nil {
		t.Fatal(err)
	}
	seqs := make(chan replication.Sequence, 1)
	seqs <- replication.Sequence{Sequence: 11, Filename: "011.osc.gz", StateFilename: statePath}
	close(seqs)
	err := (&updater{}).importLoop(seqs)
	if err == nil || !strings.Contains(err.Error(), statePath) || !strings.Contains(err.Error(), "expected diff sequence 11, got 12") {
		t.Fatalf("expected sequence mismatch for %s, got %v", statePath, err)
	}
}
