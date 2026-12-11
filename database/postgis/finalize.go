package postgis

import (
	"cmp"
	"runtime"
	"slices"

	"github.com/omniscale/imposm3/log"
	"github.com/pkg/errors"
)

// FinalizeImport generalizes, optionally clusters, and indexes the imported tables.
func (pg *PostGIS) FinalizeImport(optimize bool) error {
	defer log.Step("Finalizing PostGIS tables")()
	ops := tableOperations{generalize: pg.generalizeTable, indexes: pg.indexJobs}
	var readSizes tableSizeReader
	if optimize {
		ops.cluster = pg.clusterTable
		readSizes = pg.readTableSizes
	}
	return runReadyJobs(pg.Config.FinalizeWorkers, pg.tableJobs(ops), readSizes)
}

func (pg *PostGIS) Optimize() error {
	defer log.Step("Clustering on geometry")()
	jobs := pg.tableJobs(tableOperations{cluster: pg.clusterTable})
	return errors.Wrap(runReadyJobs(pg.Config.FinalizeWorkers, jobs, pg.readTableSizes), "optimizing database")
}

type tableOperations struct {
	generalize func(*GeneralizedTableSpec) error
	cluster    func(name string, srid int, columns []ColumnSpec) error
	indexes    func(name string, columns []ColumnSpec, generalized bool) []func() error
}

type tableJob struct {
	inputTable string
	run        func() error
	pending    int
	dependents []*tableJob
}

func (job *tableJob) after(prerequisite *tableJob) {
	if prerequisite != nil {
		job.pending++
		prerequisite.dependents = append(prerequisite.dependents, job)
	}
}

func (pg *PostGIS) tableJobs(ops tableOperations) []*tableJob {
	var jobs []*tableJob
	add := func(inputTable string, run func() error) *tableJob {
		job := &tableJob{inputTable: inputTable, run: run}
		jobs = append(jobs, job)
		return job
	}
	builds := make(map[*GeneralizedTableSpec]*tableJob)
	if ops.generalize != nil {
		for _, table := range pg.GeneralizedTables {
			builds[table] = add(table.sourceTableName(), func() error {
				return errors.Wrapf(ops.generalize(table), "creating generalized table %s", table.FullName)
			})
		}
		for table, job := range builds {
			job.after(builds[table.SourceGeneralized])
		}
	}

	finish := func(name string, base *TableSpec, gen *GeneralizedTableSpec, children []*GeneralizedTableSpec) {
		ready := builds[gen] // Base tables are already committed.
		if ops.cluster != nil {
			cluster := add(name, func() error { return ops.cluster(name, base.Srid, base.Columns) })
			cluster.after(ready)
			// CLUSTER locks the source exclusively. Let its direct readers finish first.
			for _, child := range children {
				if child.SourceGeneralized == gen {
					cluster.after(builds[child])
				}
			}
			ready = cluster
		}
		if ops.indexes != nil {
			for _, buildIndex := range ops.indexes(name, base.Columns, gen != nil) {
				add(name, buildIndex).after(ready)
			}
		}
	}
	for _, table := range pg.Tables {
		finish(table.FullName, table, nil, table.Generalizations)
	}
	for _, table := range pg.GeneralizedTables {
		finish(table.FullName, table.Source, table, table.Generalizations)
	}
	return jobs
}

func (pg *PostGIS) readTableSizes(names []string, sizes map[string]int64) error {
	rows, err := pg.Db.Query(`
		SELECT c.relname, pg_catalog.pg_table_size(c.oid)
		FROM pg_catalog.pg_class AS c
		JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace
		WHERE n.nspname = $1 AND c.relname = ANY($2::text[])`, pg.Config.ImportSchema, names)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var name string
		var bytes int64
		if err := rows.Scan(&name, &bytes); err != nil {
			return err
		}
		sizes[name] = bytes
	}
	return rows.Err()
}

type tableSizeReader func(names []string, sizes map[string]int64) error

func orderReadyJobs(jobs []*tableJob, sizes map[string]int64, readSizes tableSizeReader) error {
	var names []string
	for _, job := range jobs {
		if _, known := sizes[job.inputTable]; !known {
			names = append(names, job.inputTable)
			sizes[job.inputTable] = 0
		}
	}
	if len(names) > 0 {
		if err := readSizes(names, sizes); err != nil {
			return err
		}
	}
	slices.SortStableFunc(jobs, func(a, b *tableJob) int {
		return cmp.Or(cmp.Compare(sizes[b.inputTable], sizes[a.inputTable]), cmp.Compare(a.inputTable, b.inputTable))
	})
	return nil
}

func runReadyJobs(workers int, jobs []*tableJob, readSizes tableSizeReader) error {
	if workers == 0 {
		workers = runtime.GOMAXPROCS(0)
	}
	var ready []*tableJob
	for _, job := range jobs {
		if job.pending == 0 {
			ready = append(ready, job)
		}
	}
	type result struct {
		job *tableJob
		err error
	}
	finished := make(chan result)
	running := 0
	sizes := make(map[string]int64)
	added := true
	for range jobs {
		if added && readSizes != nil && len(ready) > workers-running {
			if err := orderReadyJobs(ready, sizes, readSizes); err != nil {
				log.Printf("[warn] Unable to read table sizes for scheduling: %v", err)
				readSizes = nil
			}
		}
		added = false
		for running < workers && len(ready) > 0 {
			job := ready[0]
			ready = ready[1:]
			running++
			go func() { finished <- result{job, job.run()} }()
		}
		if running == 0 {
			return errors.New("cyclic PostGIS finalization jobs")
		}
		done := <-finished
		running--
		if done.err != nil {
			// Let in-flight SQL finish before the importer closes the database.
			for range running {
				<-finished
			}
			return done.err
		}
		for _, next := range done.job.dependents {
			next.pending--
			if next.pending == 0 {
				ready = append(ready, next)
				added = true
			}
		}
	}
	return nil
}
