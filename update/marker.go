package update

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

const markerFilename = "diff-in-progress"

func (u *updater) markerPath() string {
	return filepath.Join(u.baseOpts.CacheDir, markerFilename)
}

func (u *updater) batchStart() string {
	if u.firstDiff.Sequence != 0 {
		return fmt.Sprintf("#%d (%q)", u.firstDiff.Sequence, u.firstDiff.Filename)
	}
	return fmt.Sprintf("%q", u.firstDiff.Filename)
}

type interruptedDiff struct {
	path, start string
}

func (m *interruptedDiff) Error() string {
	return fmt.Sprintf("interrupted diff import starting at %s (marker %s). Before resuming, verify that the cache, PostGIS and checkpoint agree or restore them from the same backup point", m.start, m.path)
}

func checkInterruptedDiff(cacheDir string) error {
	path := filepath.Join(cacheDir, markerFilename)
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("reading diff recovery marker: %w", err)
	}
	start := strings.TrimSpace(string(data))
	if start == "" {
		start = "an unknown diff (empty marker)"
	}
	return &interruptedDiff{path: path, start: start}
}

func (u *updater) markInProgress() error {
	if u.marker != nil {
		return nil
	}
	// Publish a complete record before changing any cache. The cache lock
	// also protects the temporary file left by a crash before the rename.
	path := u.markerPath()
	marker := &interruptedDiff{path: path, start: u.batchStart()}
	tmp := path + "~"
	if err := os.WriteFile(tmp, []byte(marker.start+"\n"), 0644); err != nil {
		return err
	}
	if err := syncPath(tmp); err != nil {
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		return err
	}
	u.marker = marker
	return syncPath(filepath.Dir(path))
}

func (u *updater) clearMarker() error {
	path := u.markerPath()
	if err := os.Remove(path); err != nil {
		return err
	}
	return syncPath(filepath.Dir(path))
}

func syncPath(path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	return errors.Join(f.Sync(), f.Close())
}
