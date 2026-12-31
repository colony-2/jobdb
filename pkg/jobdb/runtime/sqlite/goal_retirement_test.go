package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/celltest"
	"github.com/colony-2/jobdb/pkg/jobdb/provider/goalstate"
	"github.com/colony-2/jobdb/pkg/jobdb/provider/waitstate"
	chapterrows "github.com/colony-2/jobdb/pkg/jobdb/runtime/sqlite/internal/chapterstore/sqlite"
	"github.com/stretchr/testify/require"
)

func retirementBackup(t testing.TB, db *sql.DB) RetirementOptions {
	t.Helper()
	backup := filepath.Join(t.TempDir(), "backup.db")
	_, err := db.Exec("VACUUM INTO ?", backup)
	require.NoError(t, err)
	return RetirementOptions{Backup: backup, WritersStopped: true}
}

func TestRetireGoalsFencedBackupAndRestore(t *testing.T) {
	for _, version := range []int{11, 12, 13, 14, 15} {
		t.Run(fmt.Sprint(version), func(t *testing.T) {
			ctx := celltest.Context(context.Background())
			path := filepath.Join(t.TempDir(), "restored.db")
			db, err := sql.Open(sqliteDriverName, path)
			require.NoError(t, err)
			db.SetMaxIdleConns(0)
			t.Cleanup(func() { require.NoError(t, db.Close()) })
			fixture, err := os.ReadFile("testdata/goal-runtime-11.sql")
			require.NoError(t, err)
			_, err = db.Exec(string(fixture))
			require.NoError(t, err)
			if version >= 13 {
				_, err := MigrateGoals(ctx, path)
				require.NoError(t, err)
				if version < 15 {
					_, err = db.Exec(leaseUpdateSchemaDrop)
					require.NoError(t, err)
				}
				if version == 13 {
					_, err = db.Exec(`DROP TRIGGER jobdb_resource_cleanup; DROP TABLE jobdb_resource_receipts; DROP TABLE jobdb_resource_sequences;
						ALTER TABLE jobdb_jobs DROP COLUMN resource_resume; ALTER TABLE jobdb_jobs DROP COLUMN resource_not_before_ns; ALTER TABLE jobdb_jobs DROP COLUMN crash_budget_remaining`)
					require.NoError(t, err)
				}
			}
			_, err = db.Exec(fmt.Sprintf("PRAGMA user_version=%d", version))
			require.NoError(t, err)
			before := compatibilitySnapshot(t, db)
			preflight, err := CheckGoalRetirement(ctx, path)
			require.NoError(t, err, "%+v", preflight.Issues)
			require.Equal(t, version, preflight.SourceFormat)
			cfg := Config{Projects: celltest.UnrestrictedProjects{}, DBPath: path, BlobDir: filepath.Join(t.TempDir(), "blobs")}
			_, err = NewFromConfig(ctx, cfg)
			require.ErrorIs(t, err, ErrMigrationRequired)
			opts := retirementBackup(t, db)
			report, err := RetireGoals(ctx, path, opts)
			require.NoError(t, err, "%+v", report.Issues)
			require.Equal(t, currentFormat, report.CommittedFormat)
			if version < 15 {
				require.NotNil(t, report.PinnedStage)
				require.Equal(t, "MIGRATED", report.PinnedStage.Verdict)
			} else {
				require.Nil(t, report.PinnedStage)
			}
			runtime, err := NewFromConfig(ctx, cfg)
			require.NoError(t, err)
			require.NoError(t, runtime.Close(ctx))
			converted := compatibilitySnapshot(t, db)
			report, err = RetireGoals(ctx, path, opts)
			require.NoError(t, err)
			require.Equal(t, "CURRENT", report.Verdict)
			require.Equal(t, converted, compatibilitySnapshot(t, db))
			require.NoError(t, db.Close())
			backup, err := os.ReadFile(opts.Backup)
			require.NoError(t, err)
			require.NoError(t, os.WriteFile(path, backup, 0600))
			restored, err := retirementDB(path, false)
			require.NoError(t, err)
			require.Equal(t, before, compatibilitySnapshot(t, restored))
			var restoredVersion int
			require.NoError(t, restored.QueryRow(`PRAGMA user_version`).Scan(&restoredVersion))
			require.Equal(t, version, restoredVersion)
			require.NoError(t, restored.Close())
			probeRestoredRuntime(t, path, version)
		})
	}
}

func TestRetireGoalsRefusesAndRollsBack(t *testing.T) {
	path, db := migrationFixture(t, 12, true, true, false)
	ctx := context.Background()
	_, err := MigrateGoals(ctx, path)
	require.NoError(t, err)
	before := compatibilitySnapshot(t, db)
	opts := retirementBackup(t, db)
	_, err = RetireGoals(ctx, path, RetirementOptions{Backup: opts.Backup})
	require.ErrorContains(t, err, "all writers are stopped")
	_, err = RetireGoals(ctx, path, RetirementOptions{Backup: path, WritersStopped: true})
	require.ErrorContains(t, err, "separate backup")
	_, err = db.Exec(`CREATE TABLE unrelated(value BLOB); INSERT INTO unrelated VALUES(x'00ff')`)
	require.NoError(t, err)
	_, err = RetireGoals(ctx, path, opts)
	require.ErrorContains(t, err, "does not match locked source")
	_, err = db.Exec(`DROP TABLE unrelated`)
	require.NoError(t, err)
	writer, err := db.BeginTx(ctx, nil)
	require.NoError(t, err)
	_, err = writer.Exec(`CREATE TABLE writer_held(value TEXT)`)
	require.NoError(t, err)
	_, err = RetireGoals(ctx, path, opts)
	require.ErrorContains(t, err, "lock SQLite source")
	require.NoError(t, writer.Rollback())
	interrupted := errors.New("test interruption")
	report, err := retireGoals(ctx, path, opts, func(stage string) error {
		if stage == "retirement_marked" {
			return interrupted
		}
		return nil
	})
	require.ErrorIs(t, err, interrupted)
	require.Equal(t, 15, report.CommittedFormat)
	require.Equal(t, before, compatibilitySnapshot(t, db))
}

func TestRetireGoalsStageInterruption(t *testing.T) {
	path, db := migrationFixture(t, 12, true, true, false)
	ctx := context.Background()
	db.SetMaxIdleConns(0)
	before := compatibilitySnapshot(t, db)
	opts := retirementBackup(t, db)
	interrupted := errors.New("test interruption")
	interruptAt := func(name string) func(string) error {
		return func(stage string) error {
			if stage == name {
				return interrupted
			}
			return nil
		}
	}
	report, err := retireGoals(ctx, path, opts, interruptAt("marked"))
	require.ErrorIs(t, err, interrupted)
	require.Equal(t, 12, report.CommittedFormat)
	require.Equal(t, before, compatibilitySnapshot(t, db))
	report, err = retireGoals(ctx, path, opts, interruptAt("format_15_committed"))
	require.ErrorIs(t, err, interrupted)
	require.Equal(t, 15, report.CommittedFormat)
	require.Equal(t, "MIGRATED", report.PinnedStage.Verdict)
	var version int
	require.NoError(t, db.QueryRow(`PRAGMA user_version`).Scan(&version))
	require.Equal(t, retainedGoalFormat, version)
	_, err = RetireGoals(ctx, path, opts)
	require.ErrorContains(t, err, "does not match locked source")
	checkpointBackup := retirementBackup(t, db)
	report, err = RetireGoals(ctx, path, checkpointBackup)
	require.NoError(t, err, "%+v", report.Issues)
	require.Equal(t, currentFormat, report.CommittedFormat)
}

func TestRetireGoalsStagesPreserveSettledExactProducer(t *testing.T) {
	for _, format := range []int{11, 12} {
		t.Run(fmt.Sprint(format), func(t *testing.T) {
			ctx := context.Background()
			path, database := migrationFixture(t, format, true, true, true)
			database.SetMaxIdleConns(0)
			exec := func(query string, args ...any) {
				t.Helper()
				_, err := database.Exec(query, args...)
				require.NoError(t, err)
			}
			preflight, err := CheckGoalRetirement(ctx, path)
			require.ErrorIs(t, err, ErrGoalMigrationBlocked)
			require.True(t, hasMigrationIssue(preflight, "unresolved_goal_wait"))
			require.True(t, hasMigrationIssue(preflight, "unfinished_preparation"))
			exec(`DELETE FROM jobdb_goal_preparations WHERE job_id IN ('never-published','pending-recovery')`)
			producer := jobdb.JobKey{TenantId: "tenant", JobId: "producer"}
			consumer := jobdb.JobKey{TenantId: "tenant", JobId: "consumer"}
			settled := waitstate.Record{JobKey: consumer, WaitID: "submission", State: jobdb.DependencySatisfied, Dependencies: []waitstate.Resolution{{Target: jobdb.DependencyTarget{JobID: producer.JobId}, Condition: jobdb.JobPrereqSuccess, State: jobdb.DependencySatisfied, SatisfiedByJobID: producer.JobId}}}
			require.NoError(t, (goalStore{ctx, database}).SaveWait(settled))
			exec(`UPDATE jobdb_jobs SET dependency_wait_id='' WHERE tenant_id='tenant' AND job_id='consumer'`)
			exec(`UPDATE jobdb_cells SET name='original',repo='example.test/original' WHERE tenant_id='tenant' AND cell_id='cell'; INSERT INTO jobdb_cell_names VALUES('tenant','original','cell')`)
			request := jobdb.SubmitJobRequest{Job: jobdb.SubmitJob{TenantId: producer.TenantId, JobID: producer.JobId, Cell: "original", CellRepo: "example.test/original", JobType: "work", Data: jobdb.NewTaskDataOrPanic("seed", jobdb.NewArtifactFromBytes("a.bin", []byte("retained")))}}
			preparation, err := goalstate.SubmitPreparation(ctx, request, "")
			require.NoError(t, err)
			exec(`INSERT INTO jobdb_goal_preparations SELECT tenant_id,job_id,NULL,goal_id,0,?,cell_name,cell_repo,cell_id,cell_name,cell_repo,'','','null' FROM jobdb_jobs WHERE tenant_id='tenant' AND job_id='producer'`, preparation.Descriptor)
			exec(`INSERT INTO jobdb_lease_events(tenant_id,job_id,event_type,occurred_at_ns,cell_id,cell_name,cell_repo,goal_id,job_type,route_job_type,route_task_type,lease_id,worker_id,lease_expires_at_ns,acquisition_source) SELECT tenant_id,job_id,'lease_acquired',created_at_ns,cell_id,cell_name,cell_repo,goal_id,job_type,job_type,'','old-lease','worker',created_at_ns+1,'poll' FROM jobdb_jobs WHERE tenant_id='tenant' AND job_id='producer'`)
			chapterStore, err := chapterrows.New(database)
			require.NoError(t, err)
			require.NoError(t, chapterStore.Migrate(ctx))
			capture, err := os.ReadFile("testdata/retirement-format-15-restarts.sql")
			require.NoError(t, err)
			copied := 0
			for _, line := range strings.Split(string(capture), "\n") {
				if strings.HasPrefix(line, `INSERT INTO "jobdb_chapter_`) && strings.Contains(line, `VALUES('tenant','a',`) {
					exec(strings.Replace(line, `VALUES('tenant','a',`, `VALUES('tenant','producer',`, 1))
					copied++
				}
			}
			require.Equal(t, 3, copied)
			original := compatibilitySnapshot(t, database)
			identities := storedQuery(t, database, `SELECT rowid,tenant_id,job_id,goal_id FROM jobdb_jobs ORDER BY rowid`)
			allowed, err := CheckGoalRetirement(ctx, path)
			require.NoError(t, err, "%+v", allowed.Issues)
			require.Equal(t, original, compatibilitySnapshot(t, database))
			interrupted := errors.New("observe committed pinned stage")
			report, err := retireGoals(ctx, path, retirementBackup(t, database), func(stage string) error {
				if stage == "format_15_committed" {
					return interrupted
				}
				return nil
			})
			require.ErrorIs(t, err, interrupted)
			require.Equal(t, retainedGoalFormat, report.CommittedFormat)
			require.Len(t, report.PinnedStage.DroppedMemberships, 3)
			require.Equal(t, identities, storedQuery(t, database, `SELECT rowid,tenant_id,job_id,goal_id FROM jobdb_jobs WHERE record_kind='EXECUTION' ORDER BY rowid`))
			pinnedColumns := compatibilityJobColumns(t, database)
			pinned := compatibilitySnapshot(t, database, pinnedColumns...)
			require.NotContains(t, pinned, "jobdb_goal_candidates")
			require.Len(t, storedQuery(t, database, `SELECT job_id FROM jobdb_jobs WHERE record_kind='MIGRATED_GOAL_FAILURE'`), 1)
			for table, values := range original {
				switch table {
				case "jobdb_jobs", "jobdb_goals", "jobdb_goal_candidates":
				default:
					require.Equal(t, values, pinned[table], table)
				}
			}
			tx, err := database.BeginTx(ctx, nil)
			require.NoError(t, err)
			_, err = tx.Exec(`UPDATE jobdb_jobs SET completion_status='success',archived_at_ns=created_at_ns+1 WHERE tenant_id='tenant' AND job_id='secondary'`)
			require.NoError(t, err)
			require.NoError(t, goalEngine(ctx, tx).Complete(jobdb.JobKey{TenantId: "tenant", JobId: "secondary"}))
			primary, err := retainedStore(ctx, tx).Goal(retainedKey("U"))
			require.NoError(t, err)
			require.Equal(t, "secondary", primary.SuccessfulJobID)
			formerSecondary, err := retainedStore(ctx, tx).Goal(retainedKey("G"))
			require.NoError(t, err)
			require.Equal(t, jobdb.GoalOpen, formerSecondary.State)
			require.NoError(t, tx.Rollback())

			report, err = RetireGoals(ctx, path, retirementBackup(t, database))
			require.NoError(t, err, "%+v", report.Issues)
			require.Nil(t, report.PinnedStage)
			require.Equal(t, currentFormat, report.CommittedFormat)
			retired := compatibilitySnapshot(t, database, pinnedColumns...)
			for table, values := range pinned {
				require.Equal(t, values, retired[table], table)
			}
			runtime, err := NewFromConfig(ctx, Config{DBPath: path, BlobDir: filepath.Join(t.TempDir(), "blobs"), Projects: celltest.UnrestrictedProjects{}})
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, runtime.Close(ctx)) })
			projection, err := runtime.GetDependencyWait(ctx, jobdb.DependencyWaitKey{JobKey: consumer, WaitID: settled.WaitID})
			require.NoError(t, err)
			require.Equal(t, jobdb.DependencySatisfied, projection.State)
			require.Len(t, projection.Dependencies, 1)
			require.Equal(t, producer.JobId, projection.Dependencies[0].SatisfiedByJobID)
			handle, err := runtime.SubmitJob(celltest.Context(ctx), request)
			require.NoError(t, err)
			require.Equal(t, producer, handle.JobKey)
		})
	}
}

const leaseUpdateSchemaDrop = `ALTER TABLE jobdb_jobs DROP COLUMN last_lease_updated_at_ns`

func TestRetireGoalsPendingExactWorkerLifecycle(t *testing.T) {
	ctx := celltest.Context(context.Background())
	path := filepath.Join(t.TempDir(), "worker.db")
	database, err := sql.Open(sqliteDriverName, path)
	require.NoError(t, err)
	database.SetMaxIdleConns(0)
	t.Cleanup(func() { _ = database.Close() })
	fixture, err := os.ReadFile("testdata/retirement-format-15-restarts.sql")
	require.NoError(t, err)
	_, err = database.Exec(string(fixture))
	require.NoError(t, err)
	producer := jobdb.JobKey{TenantId: "tenant", JobId: "b"}
	consumer := jobdb.JobKey{TenantId: "tenant", JobId: "c"}
	target := jobdb.DependencyTarget{JobID: producer.JobId}
	wait := waitstate.Record{
		JobKey: consumer, WaitID: "pending-exact", State: jobdb.DependencyPending,
		Dependencies: []waitstate.Resolution{{Target: target, Condition: jobdb.JobPrereqSuccess, State: jobdb.DependencyPending}},
	}
	require.NoError(t, retainedQueryStore(ctx, database).SaveWait(wait))
	_, err = database.Exec(`UPDATE jobdb_jobs SET dependency_wait_id=? WHERE tenant_id=? AND job_id=?`, wait.WaitID, consumer.TenantId, consumer.JobId)
	require.NoError(t, err)
	readRaw := func() []string {
		return storedQuery(t, database, `SELECT hex(payload) FROM jobdb_dependency_waits WHERE tenant_id='tenant' AND job_id='c'`)
	}
	before := readRaw()
	require.Len(t, before, 1)
	backup := retirementBackup(t, database)
	report, err := RetireGoals(ctx, path, backup)
	require.NoError(t, err, "%+v", report.Issues)
	require.Equal(t, before, readRaw())

	config := Config{Projects: celltest.UnrestrictedProjects{}, DBPath: path}
	runtime, err := NewFromConfig(ctx, config)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, runtime.Close(ctx)) })
	var createdAt int64
	require.NoError(t, database.QueryRow(`SELECT max(created_at_ns) FROM jobdb_jobs`).Scan(&createdAt))
	now := time.Unix(0, createdAt).UTC().Add(2 * time.Hour)
	runtime.clock = func() time.Time { return now }
	route := jobdb.Route{JobType: "work"}
	claim := func(key jobdb.JobKey, worker string) jobdb.ExecutionLease {
		t.Helper()
		lease, err := runtime.GetJobLease(ctx, jobdb.GetJobLeaseRequest{JobKey: key, WorkerID: worker, Routes: []jobdb.Route{route}, LeaseDuration: time.Minute})
		require.NoError(t, err)
		return lease
	}
	readPending := func() jobdb.ListDependencyWaitsResponse {
		t.Helper()
		page, err := runtime.ListDependencyWaits(ctx, jobdb.ListDependencyWaitsRequest{TenantId: producer.TenantId, Target: &target})
		require.NoError(t, err)
		return page
	}
	require.Len(t, readPending().Waits, 1)
	require.Nil(t, claim(consumer, "not-yet"))
	leased := claim(producer, "leased")
	require.NotNil(t, leased)
	now = now.Add(30 * time.Second)
	renewed, err := runtime.RenewExecutionLeaseByID(ctx, producer, leased.LeaseID(), "leased", time.Minute)
	require.NoError(t, err)
	require.Equal(t, leased.LeaseID(), renewed.LeaseID())
	now = now.Add(40 * time.Second)
	require.Nil(t, claim(producer, "not-expired"))

	require.NoError(t, runtime.Close(ctx))
	runtime, err = NewFromConfig(ctx, config)
	require.NoError(t, err)
	runtime.clock = func() time.Time { return now }
	now = now.Add(30 * time.Second)
	recovered := claim(producer, "recovered")
	require.NotNil(t, recovered)
	require.NotEqual(t, renewed.LeaseID(), recovered.LeaseID())
	complete := func(lease jobdb.ExecutionLease) {
		t.Helper()
		final := jobdb.Chapter{Ordinal: 1, TaskType: route.JobType, CreatedAt: now,
			Body: jobdb.JobAttemptOutcomeChapter{Outcome: jobdb.ApplicationOutputOutcome{Output: jobdb.ApplicationOutputBytes{Data: []byte(`"done"`)}}}}
		require.NoError(t, lease.Complete(ctx, jobdb.CompleteExecutionRequest{Status: "success", Chapter: &final}))
	}
	complete(recovered)
	require.Empty(t, readPending().Waits)
	settled, err := runtime.GetDependencyWait(ctx, jobdb.DependencyWaitKey{JobKey: consumer, WaitID: wait.WaitID})
	require.NoError(t, err)
	require.Equal(t, jobdb.DependencySatisfied, settled.State)
	require.Equal(t, producer.JobId, settled.Dependencies[0].SatisfiedByJobID)
	waiter := claim(consumer, "waiter")
	require.NotNil(t, waiter)
	until := now.Add(time.Minute)
	require.NoError(t, waiter.Reschedule(ctx, jobdb.RescheduleExecutionRequest{NextRoute: route, WaitUntil: &until}))
	require.Nil(t, claim(consumer, "early"))
	now = until.Add(time.Millisecond)
	resumed := claim(consumer, "resumed")
	require.NotNil(t, resumed)
	complete(resumed)
	require.Nil(t, claim(consumer, "already-completed"))
}

func committedRestartFixture(t *testing.T) (string, *sql.DB) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "chain.db")
	db, err := sql.Open(sqliteDriverName, path)
	require.NoError(t, err)
	db.SetMaxIdleConns(0)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	fixture, err := os.ReadFile("testdata/retirement-format-15-restarts.sql")
	require.NoError(t, err)
	_, err = db.Exec(string(fixture))
	require.NoError(t, err)
	return path, db
}

func TestRetireGoalsRejectsContradictoryRestartSource(t *testing.T) {
	ctx := context.Background()
	const rewritePreparation = `UPDATE jobdb_goal_preparations SET prior_job_id='parent',
		descriptor=json_set(descriptor,'$.Job.PriorJobKey.jobId','parent') WHERE tenant_id='tenant' AND job_id='b'`
	conflicts := []struct {
		name, sql, code string
	}{
		{"chapter_base_disagrees", rewritePreparation, "restart_source_chapter_base_mismatch"},
		{"descriptor_disagrees", `UPDATE jobdb_goal_preparations
			SET descriptor=json_set(descriptor,'$.Job.PriorJobKey.jobId','parent') WHERE tenant_id='tenant' AND job_id='b'`, "restart_source_descriptor_mismatch"},
		{"chapter_base_cleared", rewritePreparation + `; UPDATE jobdb_chapter_stories
			SET base_anthology_id=NULL, base_story_id=NULL, base_fork_ordinal=NULL WHERE anthology_id='tenant' AND story_id='b'`, "restart_source_chapter_base_mismatch"},
		{"chapter_fork_disagrees", `UPDATE jobdb_chapter_stories SET base_fork_ordinal=1
			WHERE anthology_id='tenant' AND story_id='b'`, "restart_source_chapter_base_mismatch"},
	}
	assertBlocked := func(test *testing.T, report GoalMigrationReport, err error, code string) {
		test.Helper()
		require.ErrorIs(test, err, ErrGoalMigrationBlocked)
		require.True(test, hasMigrationIssue(report, code), "%+v", report.Issues)
	}
	assertUnchanged := func(test *testing.T, db *sql.DB, format int, rows map[string][]string, schema []string) {
		test.Helper()
		require.Equal(test, rows, compatibilitySnapshot(test, db))
		require.Equal(test, schema, schemaSnapshot(test, db))
		var persistedFormat int
		require.NoError(test, db.QueryRow(`PRAGMA user_version`).Scan(&persistedFormat))
		require.Equal(test, format, persistedFormat)
	}
	for _, format := range []int{14, 15} {
		for _, conflict := range conflicts {
			t.Run(fmt.Sprintf("%d/%s", format, conflict.name), func(test *testing.T) {
				path, db := committedRestartFixture(test)
				if format == 14 {
					_, err := db.Exec(leaseUpdateSchemaDrop + `; PRAGMA user_version=14`)
					require.NoError(test, err)
				}
				_, err := db.Exec(conflict.sql)
				require.NoError(test, err)
				backup := retirementBackup(test, db)
				before, schema := compatibilitySnapshot(test, db), schemaSnapshot(test, db)
				preflight, err := CheckGoalRetirement(ctx, path)
				assertBlocked(test, preflight, err, conflict.code)
				require.Equal(test, format, preflight.SourceFormat)
				assertUnchanged(test, db, format, before, schema)
				report, err := RetireGoals(ctx, path, backup)
				assertBlocked(test, report.GoalMigrationReport, err, conflict.code)
				require.Nil(test, report.PinnedStage)
				require.Zero(test, report.CommittedFormat)
				assertUnchanged(test, db, format, before, schema)
			})
		}
	}
	for _, conflict := range conflicts {
		t.Run("introduced_after_preflight/"+conflict.name, func(test *testing.T) {
			path, db := committedRestartFixture(test)
			backup := retirementBackup(test, db)
			var changed map[string][]string
			schema := schemaSnapshot(test, db)
			report, err := retireGoals(ctx, path, backup, func(stage string) error {
				if stage == "retirement_before_lock" {
					_, err := db.Exec(conflict.sql)
					require.NoError(test, err)
					changed = compatibilitySnapshot(test, db)
				}
				return nil
			})
			assertBlocked(test, report.GoalMigrationReport, err, conflict.code)
			require.Nil(test, report.PinnedStage)
			require.Zero(test, report.CommittedFormat)
			assertUnchanged(test, db, 15, changed, schema)
		})
	}
}

func TestRetireGoalsCommittedRestartChainAndRetries(t *testing.T) {
	t.Run("missing_commit_witness", func(test *testing.T) {
		ctx := celltest.Context(context.Background())
		path, db := committedRestartFixture(test)
		_, err := db.Exec(`DELETE FROM jobdb_goal_preparations WHERE tenant_id='tenant' AND job_id='b'`)
		require.NoError(test, err)
		report, err := RetireGoals(ctx, path, retirementBackup(test, db))
		require.NoError(test, err, "%+v", report.Issues)
		runtime, err := NewFromConfig(ctx, Config{DBPath: path, Projects: celltest.UnrestrictedProjects{}})
		require.NoError(test, err)
		defer runtime.Close(ctx)
		readCtx := jobdb.WithJobReadAuthorizer(ctx, func(context.Context, jobdb.JobKey) error { return nil })
		info, err := runtime.GetJob(readCtx, jobdb.JobKey{TenantId: "tenant", JobId: "b"})
		require.NoError(test, err)
		require.Nil(test, info.RestartSource)
	})
	ctx := celltest.Context(context.Background())
	path, db := committedRestartFixture(t)
	var parent string
	require.NoError(t, db.QueryRow(`SELECT parent_job_id FROM jobdb_jobs WHERE tenant_id='tenant' AND job_id='b'`).Scan(&parent))
	require.Equal(t, "parent", parent)
	opts := retirementBackup(t, db)
	report, err := RetireGoals(ctx, path, opts)
	require.NoError(t, err, "%+v", report.Issues)
	key := func(id string) jobdb.JobKey { return jobdb.JobKey{TenantId: "tenant", JobId: id} }
	readCtx := jobdb.WithJobReadAuthorizer(ctx, func(context.Context, jobdb.JobKey) error { return nil })
	cfg := Config{DBPath: path, Projects: celltest.UnrestrictedProjects{}}
	for attempt := 0; attempt < 2; attempt++ {
		runtime, err := NewFromConfig(ctx, cfg)
		require.NoError(t, err)
		original, err := runtime.GetJob(readCtx, key("a"))
		require.NoError(t, err)
		require.Nil(t, original.RestartSource)
		for _, pair := range [][2]string{{"b", "a"}, {"c", "b"}} {
			info, err := runtime.GetJob(readCtx, key(pair[0]))
			require.NoError(t, err)
			require.NotNil(t, info.RestartSource)
			require.Equal(t, key(pair[1]), *info.RestartSource)
		}
		denyB := jobdb.WithJobReadAuthorizer(ctx, func(_ context.Context, target jobdb.JobKey) error {
			if target == key("b") {
				return jobdb.ErrCellForbidden
			}
			return nil
		})
		for _, id := range []string{"b", "c"} {
			info, err := runtime.GetJob(denyB, key(id))
			require.NoError(t, err)
			require.Nil(t, info.RestartSource)
		}
		ordinary := jobdb.SubmitJobRequest{Job: jobdb.SubmitJob{Cell: "test", CellRepo: "example.test/test", TenantId: "tenant", JobID: "a", JobType: "work", Data: jobdb.NewTaskDataOrPanic("seed", jobdb.NewArtifactFromBytes("a.bin", []byte("retained")))}}
		handle, err := runtime.SubmitJob(ctx, ordinary)
		require.NoError(t, err)
		require.Equal(t, key("a"), handle.JobKey)
		for _, id := range []string{"c", ""} {
			handle, err := runtime.SubmitRestartJob(ctx, jobdb.SubmitRestartJobRequest{RequestID: "restart-c", Job: jobdb.SubmitRestartJob{Cell: "test", JobID: id, PriorJobKey: key("b")}})
			require.NoError(t, err)
			require.Equal(t, key("c"), handle.JobKey)
		}
		require.NoError(t, runtime.Close(ctx))
		report, err = RetireGoals(ctx, path, opts)
		require.NoError(t, err, "%+v", report.Issues)
		require.Equal(t, "CURRENT", report.Verdict)
	}
	_, err = db.Exec(`UPDATE jobdb_jobs SET hidden_at_ns=? WHERE tenant_id='tenant' AND job_id='b'`, time.Now().UnixNano())
	require.NoError(t, err)
	runtime, err := NewFromConfig(ctx, cfg)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, runtime.Close(ctx)) })
	info, err := runtime.GetJob(readCtx, key("c"))
	require.NoError(t, err)
	require.Nil(t, info.RestartSource)
}
