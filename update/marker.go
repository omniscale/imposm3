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

func interruptedDiffError(path, start string) error {
	return fmt.Errorf("interrupted diff import starting at %s (marker %s). Before resuming, verify that the cache, PostGIS and checkpoint agree or restore them from the same backup point", start, path)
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
	return interruptedDiffError(path, start)
}

func (u *updater) markInProgress() error {
	if u.markerWritten {
		return nil
	}
	// Publish a complete record before changing any cache. The cache lock
	// also protects the temporary file left by a crash before the rename.
	path := u.markerPath()
	tmp := path + "~"
	if err := os.WriteFile(tmp, []byte(u.batchStart()+"\n"), 0644); err != nil {
		return err
	}
	if err := syncPath(tmp); err != nil {
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		return err
	}
	u.markerWritten = true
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
