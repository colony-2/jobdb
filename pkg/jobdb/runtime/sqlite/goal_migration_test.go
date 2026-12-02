package sqlite

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/colony-2/jobdb/pkg/jobdb/celltest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/internal/goalstate"
	"github.com/stretchr/testify/require"
)

func storedQuery(t *testing.T, db *sql.DB, q string) []string {
	t.Helper()
	rows, err := db.Query(q)
	require.NoError(t, err)
	defer rows.Close()
	cols, err := rows.Columns()
	require.NoError(t, err)
	out := []string{}
	for rows.Next() {
		values := make([]any, len(cols))
		p := make([]any, len(cols))
		for i := range values {
			p[i] = &values[i]
		}
		require.NoError(t, rows.Scan(p...))
		out = append(out, fmt.Sprintf("%#v", values))
	}
	require.NoError(t, rows.Err())
	return out
}
func schemaSnapshot(t *testing.T, db *sql.DB) []string {
	return storedQuery(t, db, `SELECT type,name,tbl_name,sql FROM sqlite_master ORDER BY name`)
}

func TestGoalMigrationConvertsPreservingRetainedState(t *testing.T) {
	for _, test := range []struct {
		version          int
		events, receipts bool
	}{{11, false, true}, {11, true, true}, {12, true, true}} {
		t.Run(fmt.Sprintf("%d/%t/%t", test.version, test.events, test.receipts), func(t *testing.T) {
			path, db := migrationFixture(t, test.version, test.events, test.receipts, true)
			_, err := db.Exec(`CREATE TABLE conversion_saved(value BLOB);INSERT INTO conversion_saved VALUES(x'0001ff'); CREATE INDEX application_jobs_idx ON jobdb_jobs(job_type); CREATE TRIGGER application_jobs_trigger AFTER UPDATE OF payload ON jobdb_jobs BEGIN INSERT INTO conversion_saved VALUES(NEW.payload); END`)
			require.NoError(t, err)
			before := compatibilitySnapshot(t, db)
			var columns []string
			rows, err := db.Query(`SELECT name FROM pragma_table_info('jobdb_jobs') ORDER BY cid`)
			require.NoError(t, err)
			for rows.Next() {
				var col string
				require.NoError(t, rows.Scan(&col))
				columns = append(columns, `"`+col+`"`)
			}
			require.NoError(t, rows.Close())
			legacyJobs := storedQuery(t, db, `SELECT rowid,`+strings.Join(columns, ",")+` FROM jobdb_jobs ORDER BY tenant_id,job_id`)
			report, err := MigrateGoals(context.Background(), path)
			require.NoError(t, err, "%+v", report.Issues)
			require.Equal(t, "MIGRATED", report.Verdict)
			var version, n int
			require.NoError(t, db.QueryRow("PRAGMA user_version").Scan(&version))
			require.Equal(t, 15, version)
			require.NoError(t, db.QueryRow(`SELECT count(*) FROM sqlite_master WHERE name IN ('jobdb_goals','jobdb_goal_candidates')`).Scan(&n))
			require.Zero(t, n)
			require.Equal(t, legacyJobs, storedQuery(t, db, `SELECT rowid,`+strings.Join(columns, ",")+` FROM jobdb_jobs WHERE record_kind='EXECUTION' ORDER BY tenant_id,job_id`))
			after := compatibilitySnapshot(t, db)
			for table, values := range before {
				if table != "jobdb_jobs" && table != "jobdb_goals" && table != "jobdb_goal_candidates" {
					require.Equal(t, values, after[table], table)
				}
			}
			for _, name := range []string{"application_jobs_idx", "application_jobs_trigger"} {
				require.NoError(t, db.QueryRow(`SELECT count(*) FROM sqlite_master WHERE name=?`, name).Scan(&n))
				require.Equal(t, 1, n)
			}
			store := retainedQueryStore(context.Background(), db)
			cross, err := store.Goal(retainedKey("C"))
			require.NoError(t, err)
			require.Equal(t, "producer", cross.SuccessfulJobID)
			producer, err := store.Job(retainedJob("producer"))
			require.NoError(t, err)
			require.Equal(t, "H", producer.GoalID)
			failed, err := store.Goal(retainedKey("F"))
			require.NoError(t, err)
			require.Equal(t, "  saved\n保存  ", failed.Failure.Message)
			require.Equal(t, []string{"failed-origin", "producer"}, failed.Failure.TerminalJobIDs)
			marker := retainedJob(failed.FailureJobID)
			require.Regexp(t, `^C2[0-9A-Za-z]{27}$`, marker.JobId)
			job, err := store.Job(marker)
			require.NoError(t, err)
			require.Equal(t, jobdb.JobRecordMigratedGoalFailure, job.RecordKind)
			for _, p := range report.Goals {
				if p.GoalKey == failed.GoalKey {
					require.Equal(t, marker.JobId, p.ClosureJobID)
				}
			}
			// Serving this result now requires the separate retirement stage.
			u := url.URL{Scheme: "file", Path: path}
			_, err = NewFromConfig(context.Background(), Config{Projects: celltest.UnrestrictedProjects{}, DSN: u.String(), BlobDir: filepath.Join(t.TempDir(), "blobs")})
			require.ErrorIs(t, err, ErrMigrationRequired)
			require.ErrorIs(t, store.CheckAdmission(retainedKey("G")), jobdb.ErrGoalConflict)
			// Frozen settled bindings and original pending target identities survive.
			settled, err := store.Wait(jobdb.DependencyWaitKey{JobKey: retainedJob("settled"), WaitID: "saved"})
			require.NoError(t, err)
			require.Equal(t, "producer", settled.Dependencies[0].SatisfiedByJobID)
			stable := compatibilitySnapshot(t, db)
			require.NoError(t, db.Close())
			again, err := MigrateGoals(context.Background(), path)
			require.NoError(t, err)
			require.Equal(t, "CURRENT", again.Verdict)
			reopened, err := sql.Open(sqliteDriverName, u.String())
			require.NoError(t, err)
			defer reopened.Close()
			require.Equal(t, stable, compatibilitySnapshot(t, reopened))

		})
	}
}

func TestGoalMigrationRollsBackEveryBoundary(t *testing.T) {
	for _, stage := range []string{"locked", "inspected", "copied", "closures", "verified", "marked"} {
		t.Run(stage, func(t *testing.T) {
			path, db := migrationFixture(t, 12, true, true, true)
			before, schema := compatibilitySnapshot(t, db), schemaSnapshot(t, db)
			injected := errors.New("conversion interrupted")
			_, err := migrateGoals(context.Background(), path, func(at string) error {
				if at == stage {
					return injected
				}
				return nil
			})
			require.ErrorIs(t, err, injected)
			require.Equal(t, before, compatibilitySnapshot(t, db))
			require.Equal(t, schema, schemaSnapshot(t, db))
			var version int
			require.NoError(t, db.QueryRow("PRAGMA user_version").Scan(&version))
			require.Equal(t, 12, version)
			report, err := MigrateGoals(context.Background(), path)
			require.NoError(t, err)
			require.Equal(t, "MIGRATED", report.Verdict)
		})
	}
}

func TestGoalMigrationRechecksLockedInputsAndExcludesWriters(t *testing.T) {
	t.Run("stale-preflight", func(t *testing.T) {
		path, db := migrationFixture(t, 11, false, true, true)
		_, err := CheckGoalMigration(context.Background(), path)
		require.NoError(t, err)
		_, err = db.Exec(`UPDATE jobdb_goals SET cell_repo='example.test/incompatible' WHERE tenant_id='tenant' AND goal_id='G'`)
		require.NoError(t, err)
		before := compatibilitySnapshot(t, db)
		report, err := MigrateGoals(context.Background(), path)
		require.ErrorIs(t, err, ErrGoalMigrationBlocked)
		require.True(t, hasMigrationIssue(report, "missing_compatible_origin"))
		require.Equal(t, before, compatibilitySnapshot(t, db))
	})
	t.Run("writer-held", func(t *testing.T) {
		path, db := migrationFixture(t, 12, true, true, true)
		_, err := db.Exec(`PRAGMA journal_mode=WAL`)
		require.NoError(t, err)
		tx, err := db.Begin()
		require.NoError(t, err)
		defer tx.Rollback()
		_, err = tx.Exec(`UPDATE jobdb_jobs SET job_id=job_id WHERE 0`)
		require.NoError(t, err)
		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		defer cancel()
		_, err = MigrateGoals(ctx, path)
		require.Error(t, err)
		require.NoError(t, tx.Rollback())
		var version int
		require.NoError(t, db.QueryRow("PRAGMA user_version").Scan(&version))
		require.Equal(t, 12, version)
	})
	t.Run("conversion-held", func(t *testing.T) {
		path, db := migrationFixture(t, 12, true, true, true)
		_, err := db.Exec(`PRAGMA journal_mode=WAL`)
		require.NoError(t, err)
		locked, release := make(chan struct{}), make(chan struct{})
		done := make(chan error, 1)
		go func() {
			_, e := migrateGoals(context.Background(), path, func(stage string) error {
				if stage == "locked" {
					close(locked)
					<-release
				}
				return nil
			})
			done <- e
		}()
		select {
		case <-locked:
		case <-time.After(10 * time.Second):
			t.Fatal("conversion did not acquire exclusive lock")
		}
		_, err = db.Exec(`PRAGMA busy_timeout=1`)
		require.NoError(t, err)
		_, err = db.Exec(`UPDATE jobdb_jobs SET updated_at_ns=updated_at_ns+1 WHERE job_id='active'`)
		require.Error(t, err)
		close(release)
		require.NoError(t, <-done)
	})
}

// Keep the shared transition import exercised by conversion inspection as well
// as public runtime tests: migrated primary-only candidates are never attached.
var _ goalstate.Store = retainedGoalStore{}

func TestGoalMigrationRealLegacyRuntimePreservesReaders(t *testing.T) {
	for _, format := range []int{11, 12} {
		t.Run(fmt.Sprint(format), func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "real-legacy.db")
			db, err := sql.Open(sqliteDriverName, path)
			require.NoError(t, err)
			db.SetMaxIdleConns(0)
			t.Cleanup(func() { _ = db.Close() })
			fixture, err := os.ReadFile(filepath.Join("testdata", "goal-runtime-11.sql"))
			require.NoError(t, err)
			_, err = db.Exec(string(fixture))
			require.NoError(t, err)
			_, err = db.Exec(fmt.Sprintf("PRAGMA user_version=%d", format))
			require.NoError(t, err)
			before := compatibilitySnapshot(t, db)
			var goalID string
			require.NoError(t, db.QueryRow(`SELECT goal_id FROM jobdb_jobs WHERE tenant_id='tenant' AND job_id='source'`).Scan(&goalID))
			backup := retirementBackup(t, db)
			stageStop := errors.New("inspect the committed format-15 checkpoint")
			report, err := retireGoals(context.Background(), path, backup, func(stage string) error {
				if stage == "format_15_committed" {
					return stageStop
				}
				return nil
			})
			require.ErrorIs(t, err, stageStop, "%+v", report.Issues)
			require.Equal(t, retainedGoalFormat, report.CommittedFormat)
			require.NotNil(t, report.PinnedStage)
			require.Equal(t, "MIGRATED", report.PinnedStage.Verdict)
			columns := compatibilityJobColumns(t, db)
			staged := compatibilitySnapshot(t, db, columns...)
			report, err = RetireGoals(context.Background(), path, retirementBackup(t, db))
			require.NoError(t, err, "%+v", report.Issues)
			require.Equal(t, currentFormat, report.CommittedFormat)
			require.Nil(t, report.PinnedStage)
			converted := compatibilitySnapshot(t, db, columns...)
			for table, values := range staged {
				require.Equal(t, values, converted[table], table)
			}
			ctx := celltest.Context(context.Background())
			r, err := NewFromConfig(ctx, Config{Projects: celltest.UnrestrictedProjects{}, DBPath: path})
			require.NoError(t, err)
			defer r.Close(ctx)
			after := compatibilitySnapshot(t, r.db)
			for table, values := range before {
				if table != "jobdb_jobs" && table != "jobdb_goals" && table != "jobdb_goal_candidates" {
					require.Equal(t, values, after[table], table)
				}
			}
			source := jobdb.JobKey{TenantId: "tenant", JobId: "source"}
			chapter, err := r.GetChapter(ctx, jobdb.ChapterRef{JobKey: source, Ordinal: 1})
			require.NoError(t, err)
			require.Equal(t, int64(1), chapter.Ordinal)
			assertStartArtifact(t, ctx, r, source, "saved.bin", []byte("legacy artifact\x00"))
			info, err := r.GetJob(ctx, source)
			require.NoError(t, err)
			require.Equal(t, "failed_app", info.CompletionStatus)
			_, err = info.Data.GetData()
			require.Error(t, err)
			unchanged := compatibilitySnapshot(t, r.db)
			_, err = r.SubmitJob(ctx, jobdb.SubmitJobRequest{Job: jobdb.SubmitJob{TenantId: "tenant", JobID: "selected", GoalID: goalID, Cell: "work", CellRepo: "example.test/work", JobType: "work", Data: jobdb.NewTaskDataOrPanic(nil)}})
			require.ErrorIs(t, err, jobdb.ErrPrimaryGoalSelectionUnsupported)
			require.Equal(t, unchanged, compatibilitySnapshot(t, r.db))
			goal, err := retainedQueryStore(ctx, r.db).Goal(jobdb.GoalKey{TenantId: "tenant", GoalID: goalID})
			require.NoError(t, err)
			require.NotEmpty(t, goal.FailureJobID)
			marker, err := r.GetJob(ctx, jobdb.JobKey{TenantId: "tenant", JobId: goal.FailureJobID})
			require.NoError(t, err)
			require.Equal(t, jobdb.JobRecordMigratedGoalFailure, marker.RecordKind)
			wait, err := r.GetDependencyWait(ctx, jobdb.DependencyWaitKey{JobKey: jobdb.JobKey{TenantId: "tenant", JobId: "consumer"}, WaitID: "submission"})
			require.NoError(t, err)
			require.Equal(t, jobdb.DependencyFailed, wait.State)
			require.Empty(t, wait.Dependencies)
			configuration, err := r.GetTenantConfiguration(ctx, "tenant")
			require.NoError(t, err)
			require.Equal(t, json.RawMessage(`{"exact":9007199254740993}`), configuration.Values["retained"])
		})
	}
}

func TestGoalMigrationConvertedCellRetirement(t *testing.T) {
	path, db := migrationFixture(t, 12, true, true, true)
	ctx := celltest.Context(context.Background())
	_, err := db.Exec(`DELETE FROM jobdb_goal_preparations WHERE job_id IN ('never-published','pending-recovery');
		DELETE FROM jobdb_dependency_targets WHERE job_id='consumer';
		DELETE FROM jobdb_dependency_waits WHERE job_id='consumer';
		UPDATE jobdb_jobs SET dependency_wait_id='' WHERE job_id='consumer'`)
	require.NoError(t, err)
	report, err := RetireGoals(ctx, path, retirementBackup(t, db))
	require.NoError(t, err)
	require.Equal(t, "RETIRED", report.Verdict)
	require.NoError(t, db.Close())
	u := url.URL{Scheme: "file", Path: path}
	r, err := NewFromConfig(ctx, Config{Projects: celltest.UnrestrictedProjects{}, DSN: u.String(), BlobDir: filepath.Join(t.TempDir(), "blobs")})
	require.NoError(t, err)
	defer r.Close(ctx)
	cell, err := r.GetCell(ctx, jobdb.CellKey{TenantID: "tenant", CellID: "cell"})
	require.NoError(t, err)
	req := jobdb.RetireCellRequest{CellKey: jobdb.CellKey{TenantID: "tenant", CellID: "cell"}, IfMatch: fmt.Sprintf("%q", cell.Revision)}
	retired, err := r.RetireCell(ctx, req)
	require.NoError(t, err)
	require.Equal(t, jobdb.CellRetired, retired.State)
	_, err = r.SubmitJob(ctx, jobdb.SubmitJobRequest{Job: jobdb.SubmitJob{TenantId: "tenant", JobID: "fresh", Cell: cell.Name, CellRepo: cell.Repo, JobType: "work", Data: jobdb.NewTaskDataOrPanic(nil)}})
	require.ErrorIs(t, err, jobdb.ErrCellRetired)
	leases, err := r.PollWork(ctx, jobdb.PollWorkRequest{TenantId: "tenant", WorkerID: "worker", CellNames: []string{cell.Name}, Routes: []jobdb.Route{{JobType: "work"}}})
	require.NoError(t, err)
	require.NotEmpty(t, leases)
	for _, id := range []string{"active", "hidden-active", "secondary", "consumer", "settled"} {
		require.NoError(t, r.CancelJob(ctx, jobdb.CancelJobRequest{JobKey: jobdb.JobKey{TenantId: "tenant", JobId: id}}))
	}
	// Retirement is independent of retained open goals in either tenant.
	gap, err := retainedGoalFixture(r, ctx, jobdb.GoalKey{TenantId: "tenant", GoalID: "G"})
	require.NoError(t, err)
	require.Equal(t, jobdb.GoalOpen, gap.State)
	other, err := retainedGoalFixture(r, ctx, jobdb.GoalKey{TenantId: "other", GoalID: "G"})
	require.NoError(t, err)
	require.Equal(t, jobdb.GoalOpen, other.State)
}
