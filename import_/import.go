/*
Package import_ provides the import sub command initial imports.
*/
package import_

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"

	"github.com/omniscale/go-osm/v3/state"
	"github.com/omniscale/imposm3/cache"
	"github.com/omniscale/imposm3/config"
	"github.com/omniscale/imposm3/database"
	_ "github.com/omniscale/imposm3/database/postgis"
	"github.com/omniscale/imposm3/geom/limit"
	"github.com/omniscale/imposm3/log"
	"github.com/omniscale/imposm3/mapping"
	"github.com/omniscale/imposm3/reader"
	"github.com/omniscale/imposm3/stats"
	"github.com/omniscale/imposm3/update"
	"github.com/omniscale/imposm3/writer"
)

func Import(importOpts config.Import) {
	if err := runImport(importOpts); err != nil {
		log.Fatalf("[error] Import failed: %v", err)
	}
}

func runImport(importOpts config.Import) (retErr error) {
	baseOpts := importOpts.Base

	var initialState *state.DiffState
	// Publish the initial checkpoint only once all resources have closed successfully.
	defer func() {
		if retErr != nil || initialState == nil {
			return
		}
		path := filepath.Join(baseOpts.DiffDir, update.LastStateFilename)
		if err := os.MkdirAll(baseOpts.DiffDir, 0755); err != nil {
			retErr = fmt.Errorf("creating checkpoint directory: %w", err)
		} else if err := state.WriteFile(path, initialState); err != nil {
			retErr = fmt.Errorf("writing checkpoint %s: %w", path, err)
		}
	}()

	if (importOpts.Write || importOpts.Read != "") && (importOpts.RevertDeploy || importOpts.RemoveBackup) {
		return errors.New("-revertdeploy and -removebackup not compatible with -read/-write")
	}

	if importOpts.RevertDeploy && (importOpts.RemoveBackup || importOpts.DeployProduction) {
		return errors.New("-revertdeploy not compatible with -deployproduction/-removebackup")
	}

	var geometryLimiter *limit.Limiter
	if (importOpts.Write || importOpts.Read != "") && baseOpts.LimitTo != "" {
		var err error
		step := log.Step("Reading limitto geometries")
		geometryLimiter, err = limit.NewFromGeoJSON(
			baseOpts.LimitTo,
			baseOpts.LimitToCacheBuffer,
			baseOpts.Srid,
		)
		if err != nil {
			return err
		}
		defer geometryLimiter.Close()
		step()
	}

	tagmapping, err := mapping.FromFile(baseOpts.MappingFile)
	if err != nil {
		return fmt.Errorf("reading mapping file: %w", err)
	}
	defer tagmapping.Close()

	var db database.DB

	if importOpts.Write || importOpts.DeployProduction || importOpts.RevertDeploy || importOpts.RemoveBackup || importOpts.Optimize {
		if baseOpts.Connection == "" {
			return errors.New("missing connection option in configuration")
		}
		conf := database.Config{
			ConnectionParams: baseOpts.Connection,
			Srid:             baseOpts.Srid,
			ImportSchema:     baseOpts.Schemas.Import,
			ProductionSchema: baseOpts.Schemas.Production,
			BackupSchema:     baseOpts.Schemas.Backup,
		}
		db, err = database.Open(conf, &tagmapping.Conf)
		if err != nil {
			return fmt.Errorf("opening database: %w", err)
		}
		defer func() {
			if err := db.Close(); err != nil {
				retErr = errors.Join(retErr, fmt.Errorf("closing database: %w", err))
			}
		}()
	}

	osmCache := cache.NewOSMCache(baseOpts.CacheDir)
	osmCache.Snappy = baseOpts.CacheSnappy

	step := log.Step("Imposm")

	var elementCounts *stats.ElementCounts

	if importOpts.Read != "" {
		step := log.Step("Reading OSM data")
		readLimiter := geometryLimiter
		if baseOpts.LimitToCacheBuffer == 0.0 {
			readLimiter = nil
		}

		elementCounts, err = readPbf(importOpts, osmCache, tagmapping, readLimiter)
		if err != nil {
			return err
		}
		step()
		if importOpts.Diff {
			initialState, err = estimateFromPBF(importOpts.Read, baseOpts.DiffStateBefore, baseOpts.ReplicationURL, baseOpts.ReplicationInterval)
			if err != nil {
				return fmt.Errorf("estimating checkpoint for %s: %w", importOpts.Read, err)
			}
		}
	}

	if importOpts.Write {
		importFinished := log.Step("Importing OSM data")
		writeFinished := log.Step("Writing OSM data")
		if err := osmCache.OpenExisting(); err != nil {
			return fmt.Errorf("opening OSM cache: %w", err)
		}
		defer func() { retErr = errors.Join(retErr, osmCache.Close()) }()
		progress := stats.NewStatsReporterWithEstimate(elementCounts)
		defer progress.Stop()

		err = db.Init()
		if err != nil {
			return err
		}

		ctx, fail := context.WithCancelCause(context.Background())
		defer fail(nil)
		if reporter, ok := db.(interface{ SetErrorHandler(func(error)) }); ok {
			reporter.SetErrorHandler(fail)
		}
		bulkDb, ok := db.(database.BulkBeginner)
		if ok {
			err = bulkDb.BeginBulk()
		} else {
			err = db.Begin()
		}
		if err != nil {
			return err
		}

		transactionOpen := true
		defer func() {
			if transactionOpen {
				retErr = errors.Join(retErr, db.Abort())
			}
		}()
		var diffCache *cache.DiffCache
		if importOpts.Diff {
			diffCache = cache.NewDiffCache(baseOpts.CacheDir)
			if err = diffCache.Remove(); err != nil {
				return err
			}
			if err = diffCache.Open(); err != nil {
				return err
			}
		}

		if diffCache != nil {
			defer func() { retErr = errors.Join(retErr, diffCache.Close()) }()
			diffCache.StartLinearImport(fail)
		}
		if err := osmCache.Coords.SetReadOnly(true); err != nil {
			return err
		}

		relations := osmCache.Relations.IterContext(ctx, fail)
		relWriter := writer.NewRelationWriter(osmCache, diffCache,
			tagmapping.Conf.SingleIDSpace,
			relations,
			db, progress,
			tagmapping.PolygonMatcher,
			tagmapping.RelationMatcher,
			tagmapping.RelationMemberMatcher,
			baseOpts.Srid,
		)
		relWriter.SetLimiter(geometryLimiter)
		relWriter.EnableConcurrent()
		relWriter.StartContext(ctx, fail)
		if err := relWriter.Wait(); err != nil {
			return err
		}
		osmCache.Relations.Close()

		ways := osmCache.Ways.IterContext(ctx, fail)
		wayWriter := writer.NewWayWriter(osmCache, diffCache,
			tagmapping.Conf.SingleIDSpace,
			ways, db,
			progress,
			tagmapping.PolygonMatcher,
			tagmapping.LineStringMatcher,
			baseOpts.Srid,
		)
		wayWriter.SetLimiter(geometryLimiter)
		wayWriter.EnableConcurrent()
		wayWriter.StartContext(ctx, fail)
		if err := wayWriter.Wait(); err != nil {
			return err
		}
		osmCache.Ways.Close()

		nodes := osmCache.Nodes.IterContext(ctx, fail)
		nodeWriter := writer.NewNodeWriter(osmCache, nodes, db,
			progress,
			tagmapping.PointMatcher,
			baseOpts.Srid,
		)
		nodeWriter.SetLimiter(geometryLimiter)
		nodeWriter.EnableConcurrent()
		nodeWriter.StartContext(ctx, fail)
		if err := nodeWriter.Wait(); err != nil {
			return err
		}
		if err := osmCache.Close(); err != nil {
			return err
		}
		if diffCache != nil {
			if err := diffCache.Close(); err != nil {
				return err
			}
		}
		err = db.End()
		if err != nil {
			return err
		}

		transactionOpen = false
		progress.Stop()

		writeFinished()

		var compactIndexes func() error
		if diffCache != nil {
			compactIndexes = func() error { return cache.CompactDiffCache(baseOpts.CacheDir) }
		}
		if err := finishImport(db, importOpts.Optimize, compactIndexes); err != nil {
			return err
		}
		importFinished()
	}

	if importOpts.Optimize && !importOpts.Write { // Optimize already called in Write.
		if db, ok := db.(database.Optimizer); ok {
			if err := db.Optimize(); err != nil {
				return err
			}
		} else {
			return errors.New("database not optimizable")
		}
	}

	if importOpts.DeployProduction {
		if db, ok := db.(database.Deployer); ok {
			if err := db.Deploy(); err != nil {
				return err
			}
		} else {
			return errors.New("database not deployable")
		}
	}

	if importOpts.RevertDeploy {
		if db, ok := db.(database.Deployer); ok {
			if err := db.RevertDeploy(); err != nil {
				return err
			}
		} else {
			return errors.New("database not deployable")
		}
	}

	if importOpts.RemoveBackup {
		if db, ok := db.(database.Deployer); ok {
			if err := db.RemoveBackup(); err != nil {
				return err
			}
		} else {
			return errors.New("database not deployable")
		}
	}

	step()
	return nil
}

func finishImport(db database.DB, optimize bool, compactIndexes func() error) (err error) {
	if compactIndexes != nil {
		var worker sync.WaitGroup
		var compactErr error
		worker.Go(func() {
			defer log.Step("Compacting reverse indexes")()
			compactErr = compactIndexes()
		})
		defer func() {
			worker.Wait()
			err = errors.Join(err, compactErr)
		}()
	}

	generalizer, ok := db.(database.Generalizer)
	if !ok {
		return errors.New("database not generalizeable")
	}
	if err := generalizer.Generalize(); err != nil {
		return err
	}

	// Optimize before creating indices.
	if optimize {
		optimizer, ok := db.(database.Optimizer)
		if !ok {
			return errors.New("database not optimizable")
		}
		if err := optimizer.Optimize(); err != nil {
			return err
		}
	}

	finisher, ok := db.(database.Finisher)
	if !ok {
		return errors.New("database not finishable")
	}
	return finisher.Finish()
}

func readPbf(opts config.Import, osmCache *cache.OSMCache, tagmapping *mapping.Mapping, limiter *limit.Limiter) (*stats.ElementCounts, error) {
	exists := osmCache.Exists()
	if exists && !opts.Overwritecache && !opts.Appendcache {
		return nil, fmt.Errorf("cache already exists use -appendcache or -overwritecache")
	}
	openCache := func() (*cache.OSMCache, error) {
		if exists && opts.Overwritecache {
			log.Printf("[info] Removing existing cache %s", opts.Base.CacheDir)
			if err := osmCache.Remove(); err != nil {
				return nil, fmt.Errorf("removing cache: %w", err)
			}
		}
		if err := osmCache.Open(); err != nil {
			return nil, fmt.Errorf("opening cache files: %w", err)
		}
		osmCache.Coords.SetLinearImport(!opts.Appendcache)
		return osmCache, nil
	}
	progress := stats.NewStatsReporter()
	if err := reader.ReadPbfWithCache(opts.Read, openCache, progress, tagmapping, limiter); err != nil {
		progress.Stop()
		return nil, errors.Join(err, osmCache.Close())
	}
	osmCache.Coords.SetLinearImport(false)
	counts := progress.Stop()
	return counts, osmCache.Close()
}
