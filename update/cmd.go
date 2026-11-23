package update

import (
	"database/sql"
	stderrors "errors"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/omniscale/go-osm/v2/replication"
	"github.com/omniscale/go-osm/v2/replication/diff"
	diffstate "github.com/omniscale/go-osm/v2/state"
	"github.com/omniscale/imposm3/cache"
	"github.com/omniscale/imposm3/config"
	"github.com/omniscale/imposm3/database"
	"github.com/omniscale/imposm3/expire"
	"github.com/omniscale/imposm3/geom/limit"
	"github.com/omniscale/imposm3/log"
	"github.com/omniscale/imposm3/mapping"
	"github.com/pkg/errors"
)

const LastStateFilename = "last.state.txt"

func Diff(baseOpts config.Base, files []string) {
	if baseOpts.Quiet {
		log.SetMinLevel(log.LInfo)
	}

	nextSeq, err := sequenceFromFiles(
		files,
		filepath.Join(baseOpts.DiffDir, LastStateFilename),
		baseOpts.ForceDiffImport,
	)
	if err != nil {
		log.Fatalf("[error] Checking diff files: %v", err)
	}

	if err := diffImportLoop(baseOpts, nextSeq); err != nil {
		log.Fatalf("[error] Importing diffs: %v", err)
	}
}

func Run(baseOpts config.Base) {
	if baseOpts.Quiet {
		log.SetMinLevel(log.LInfo)
	}

	path := filepath.Join(baseOpts.DiffDir, LastStateFilename)
	s, err := diffstate.ParseFile(path)
	if err != nil {
		log.Fatalf("[fatal] reading checkpoint %s: %v", path, err)
	}
	replicationURL := baseOpts.ReplicationURL
	if replicationURL == "" {
		replicationURL = s.URL
	}
	if replicationURL == "" {
		log.Fatal("[fatal] No replicationURL in last.state.txt " +
			"or replication_url in -config")
	}
	log.Printf("[info] Starting replication from %s with %s interval", replicationURL, baseOpts.ReplicationInterval)

	downloader := diff.NewDownloader(
		baseOpts.DiffDir,
		replicationURL,
		s.Sequence+1,
		baseOpts.ReplicationInterval,
	)
	err = diffImportLoop(baseOpts, downloader.Sequences())
	downloader.Stop()
	if err != nil {
		log.Fatalf("[error] Importing diffs: %v", err)
	}
}

func diffImportLoop(baseOpts config.Base, nextSeq <-chan replication.Sequence) (retErr error) {
	var geometryLimiter *limit.Limiter
	if baseOpts.LimitTo != "" {
		var err error
		logReadLimitTo := log.Step("Reading limitto geometries")
		geometryLimiter, err = limit.NewFromGeoJSON(
			baseOpts.LimitTo,
			baseOpts.LimitToCacheBuffer,
			baseOpts.Srid,
		)
		if err != nil {
			return errors.Wrapf(err, "reading limit to geometry")
		}
		defer geometryLimiter.Close()
		logReadLimitTo()
	}

	osmCache := cache.NewOSMCache(baseOpts.CacheDir)
	if err := osmCache.OpenExisting(); err != nil {
		return errors.Wrapf(err, "opening OSM cache")
	}
	defer func() { retErr = stderrors.Join(retErr, osmCache.Close()) }()

	diffCache := cache.NewDiffCache(baseOpts.CacheDir)
	if err := diffCache.OpenExisting(); err != nil {
		return errors.Wrapf(err, "opening diff cache")
	}
	defer func() { retErr = stderrors.Join(retErr, diffCache.Close()) }()

	sigc := make(chan os.Signal, 1)
	defer signal.Stop(sigc)
	signal.Notify(sigc, syscall.SIGTERM, syscall.SIGINT, syscall.SIGHUP)

	var tilelist *expire.TileList
	if baseOpts.ExpireTilesDir != "" {
		tilelist = expire.NewTileList(baseOpts.ExpireTilesZoom, baseOpts.ExpireTilesDir)
	}

	tagmapping, err := mapping.FromFile(baseOpts.MappingFile)
	if err != nil {
		return errors.Wrap(err, "reading tagmapping")
	}
	defer tagmapping.Close()

	dbConf := database.Config{
		ConnectionParams: baseOpts.Connection,
		Srid:             baseOpts.Srid,
		// we apply diff imports on the Production schema
		ImportSchema:     baseOpts.Schemas.Production,
		ProductionSchema: baseOpts.Schemas.Production,
		BackupSchema:     baseOpts.Schemas.Backup,
	}
	db, err := database.Open(dbConf, &tagmapping.Conf)
	if err != nil {
		return errors.Wrap(err, "unable to open database")
	}
	defer func() {
		if err := db.Close(); err != nil {
			retErr = stderrors.Join(retErr, errors.Wrap(err, "closing database"))
		}
	}()

	u := updater{
		baseOpts:       baseOpts,
		commitEachDiff: !baseOpts.CommitLatest,

		db:              db.(database.FullDB),
		osmCache:        osmCache,
		diffCache:       diffCache,
		geometryLimiter: geometryLimiter,
		tagmapping:      tagmapping,
		tilelist:        tilelist,

		sigc: sigc,
	}
	defer func() {
		if err := db.Abort(); err != nil && !stderrors.Is(err, sql.ErrTxDone) {
			retErr = stderrors.Join(retErr, errors.Wrap(err, "rolling back update transaction"))
		}
	}()

	if err := u.importLoop(nextSeq); err != nil {
		return err
	}

	last := u.lastDiff
	if err := u.flush(); err != nil {
		return errors.Wrapf(err, "finishing diff %d (%s)", last.Sequence, last.Filename)
	}
	return nil
}

var StopImport = errors.New("STOP")

type updater struct {
	baseOpts       config.Base
	commitEachDiff bool

	lastDiff          replication.Sequence
	pendingCheckpoint *diffstate.DiffState

	db              database.FullDB
	osmCache        *cache.OSMCache
	diffCache       *cache.DiffCache
	geometryLimiter *limit.Limiter
	tagmapping      *mapping.Mapping
	tilelist        *expire.TileList

	sigc chan os.Signal
}

func (u *updater) flush() error {
	if u.lastDiff.Filename == "" {
		return nil
	}

	defer func() {
		// reset to prevent commit without import
		u.lastDiff = replication.Sequence{}
		u.pendingCheckpoint = nil
	}()

	if u.tilelist != nil {
		err := u.tilelist.Flush()
		if err != nil {
			return errors.Wrap(err, "writing tile expiry list")
		}
	}
	if err := u.db.End(); err != nil {
		return errors.Wrapf(err, "unable to commit transaction")
	}
	if err := u.osmCache.Coords.Flush(); err != nil {
		return errors.Wrapf(err, "flushing coords cache")
	}
	if err := u.diffCache.Flush(); err != nil {
		return errors.Wrap(err, "flushing reverse indexes")
	}

	if u.pendingCheckpoint != nil {
		lastStateFile := filepath.Join(u.baseOpts.DiffDir, LastStateFilename)
		if err := markImported(u.pendingCheckpoint, lastStateFile); err != nil {
			return errors.Wrapf(err, "writing checkpoint %s", lastStateFile)
		}
	}

	return nil
}

func (u *updater) importLoop(nextSeq <-chan replication.Sequence) error {
	for {
		select {
		case <-u.sigc:
			log.Println("[info] Exiting. (SIGTERM/SIGINT/SIGHUP)")
			return StopImport
		case seq := <-nextSeq:
			if seq.Error != nil {
				log.Printf("[error] Get seq #%d: %s", seq.Sequence, seq.Error)
				continue
			}

			if seq.Filename == "" { // seq is zero-value if channel was closed (when all files are imported)
				return nil
			}

			// The downloader can hand us an unreadable replication state with a zero timestamp.
			if seq.StateFilename != "" {
				state, err := diffstate.ParseFile(seq.StateFilename)
				if err != nil {
					return errors.Wrapf(err, "reading state %s for diff #%d", seq.StateFilename, seq.Sequence)
				}
				if state.Sequence != 0 && state.Sequence != seq.Sequence {
					return fmt.Errorf("%s: expected diff sequence %d, got %d", seq.StateFilename, seq.Sequence, state.Sequence)
				}
				seq.Time = state.Time
			}
			if u.lastDiff.Filename == "" {
				if err := u.db.Begin(); err != nil {
					return errors.Wrapf(err, "starting transaction for diff %d (%s)", seq.Sequence, seq.Filename)
				}
			}
			u.lastDiff = seq
			if seq.Sequence != 0 {
				u.pendingCheckpoint = &diffstate.DiffState{Sequence: seq.Sequence, Time: seq.Time}
			}
			if err := u.importDiff(seq); err != nil {
				return err
			}

			if os.Getenv("IMPOSM3_SINGLE_DIFF") != "" {
				return nil
			}
		}
	}
}

func (u *updater) importDiff(seq replication.Sequence) error {
	logName := seq.Filename
	if seq.Sequence != 0 {
		logName = "#" + strconv.FormatInt(int64(seq.Sequence), 10)
	}

	if seq.Sequence != 0 {
		log.Printf("[info] Importing %s including changes till %s (%s behind)",
			logName, seq.Time, time.Since(seq.Time).Truncate(time.Second))
	} else {
		log.Printf("[info] Importing %s", logName)
	}
	defer log.Step(fmt.Sprintf("Importing %s", logName))()

	var exptiles expire.Expireor
	if u.tilelist != nil {
		exptiles = u.tilelist
	}
	if err := importDiffFile(seq.Filename, u.db, u.tagmapping, u.baseOpts.Srid, u.geometryLimiter, exptiles, u.osmCache, u.diffCache); err != nil {
		return errors.Wrapf(err, "importing diff %s (%s)", logName, seq.Filename)
	}
	if seq.Latest || u.commitEachDiff {
		if err := u.flush(); err != nil {
			return errors.Wrapf(err, "finishing diff %s (%s)", logName, seq.Filename)
		}
	}
	return nil
}

func sequenceFromFiles(files []string, lastStateFile string, force bool) (<-chan replication.Sequence, error) {
	lastState, err := diffstate.ParseFile(lastStateFile)
	if err != nil && !os.IsNotExist(err) {
		return nil, errors.Wrapf(err, "reading checkpoint %s", lastStateFile)
	}

	c := make(chan replication.Sequence, len(files))
	var nextSequence int
	for i, oscFile := range files {
		seq := replication.Sequence{Filename: oscFile, Latest: i == len(files)-1}
		if strings.HasSuffix(oscFile, ".osc.gz") {
			stateFile := strings.TrimSuffix(oscFile, ".osc.gz") + ".state.txt"
			state, err := diffstate.ParseFile(stateFile)
			if err != nil && !os.IsNotExist(err) {
				return nil, errors.Wrapf(err, "reading state %s", stateFile)
			}
			if state != nil {
				seq.Sequence = state.Sequence
				seq.Time = state.Time
			}
		}

		if seq.Sequence != 0 {
			if nextSequence == 0 && lastState != nil && lastState.Sequence != 0 {
				if seq.Sequence > lastState.Sequence {
					nextSequence = lastState.Sequence + 1
				} else if !force {
					log.Printf("[info] Skipping %d (%v), already imported", seq.Sequence, seq.Time)
					continue
				}
			}
			if nextSequence != 0 && seq.Sequence != nextSequence {
				return nil, fmt.Errorf("%s: expected diff sequence %d, got %d", oscFile, nextSequence, seq.Sequence)
			}
			nextSequence = seq.Sequence + 1
		}
		c <- seq
	}
	close(c)

	return c, nil
}

func markImported(state *diffstate.DiffState, lastStateFile string) error {
	lastState, err := diffstate.ParseFile(lastStateFile)
	if err == nil {
		state.URL = lastState.URL
	} else if !os.IsNotExist(err) {
		return errors.Wrapf(err, "reading checkpoint %s", lastStateFile)
	}

	err = diffstate.WriteFile(lastStateFile, state)
	if err != nil {
		return errors.Wrapf(err, "unable to write last state")
	}
	return nil
}
