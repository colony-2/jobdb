package sqlite

import (
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"testing"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/celltest"
	"github.com/stretchr/testify/require"
)

func TestSQLiteHiddenHistoricalTerminalFailureReopen(t *testing.T) {
	ctx := celltest.Context(context.Background())
	cfg := Config{Projects: celltest.UnrestrictedProjects{}, DBPath: filepath.Join(t.TempDir(), "historical.db")}
	db, err := sql.Open(sqliteDriverName, cfg.DBPath)
	require.NoError(t, err)
	fixture, err := os.ReadFile("testdata/goal-runtime-11.sql")
	require.NoError(t, err)
	_, err = db.Exec(string(fixture))
	require.NoError(t, err)
	backup := retirementBackup(t, db)
	require.NoError(t, db.Close())
	report, err := RetireGoals(ctx, cfg.DBPath, backup)
	require.NoError(t, err, "%+v", report.Issues)
	runtime, err := NewFromConfig(ctx, cfg)
	require.NoError(t, err)
	var failureID string
	require.NoError(t, runtime.db.QueryRow(`SELECT job_id FROM jobdb_jobs WHERE tenant_id='tenant' AND record_kind='MIGRATED_GOAL_FAILURE'`).Scan(&failureID))
	key := jobdb.JobKey{TenantId: "tenant", JobId: failureID}
	waitKey := jobdb.DependencyWaitKey{JobKey: jobdb.JobKey{TenantId: "tenant", JobId: "consumer"}, WaitID: "submission"}
	terminal, err := runtime.GetJob(ctx, key)
	require.NoError(t, err)
	require.Equal(t, jobdb.JobRecordMigratedGoalFailure, terminal.RecordKind)
	require.NotNil(t, terminal.TerminalFailure)
	wait, err := runtime.GetDependencyWait(ctx, waitKey)
	require.NoError(t, err)
	require.Equal(t, jobdb.DependencyFailed, wait.State)
	_, err = runtime.DeleteJobs(ctx, jobdb.DeleteJobsRequest{TenantID: "tenant", JobIDs: []string{"source", failureID}})
	require.NoError(t, err)
	committed := compatibilitySnapshot(t, runtime.db)
	require.NoError(t, runtime.Close(ctx))
	runtime, err = NewFromConfig(ctx, cfg)
	require.NoError(t, err)
	defer runtime.Close(ctx)
	for _, includeHidden := range []bool{false, true} {
		listed, err := runtime.ListJobs(ctx, jobdb.ListJobsRequest{TenantIds: []string{"tenant"}, JobKeys: []jobdb.JobKey{{TenantId: "tenant", JobId: "source"}, key}, IncludeHidden: includeHidden})
		require.NoError(t, err)
		if includeHidden {
			require.Len(t, listed.Jobs, 2)
		} else {
			require.Empty(t, listed.Jobs)
		}
	}
	reopened, err := runtime.GetJob(ctx, key)
	require.NoError(t, err)
	require.Equal(t, terminal.RecordKind, reopened.RecordKind)
	require.Equal(t, terminal.TerminalFailure, reopened.TerminalFailure)
	replayedWait, err := runtime.GetDependencyWait(ctx, waitKey)
	require.NoError(t, err)
	require.Equal(t, wait, replayedWait)
	require.Equal(t, committed, compatibilitySnapshot(t, runtime.db))
}

func TestSQLiteExactDependencyFailureRollbackAndReopen(t *testing.T) {
	ctx := celltest.Context(context.Background())
	cfg := Config{Projects: celltest.UnrestrictedProjects{}, DBPath: filepath.Join(t.TempDir(), "rollback.db")}
	r, err := NewFromConfig(ctx, cfg)
	require.NoError(t, err)
	defer r.Close(ctx)
	origin, err := celltest.Submit(r, ctx, jobdb.SubmitJobRequest{Job: jobdb.SubmitJob{
		TenantId: "tenant", JobID: "origin", Cell: "work", CellRepo: "example.test/work",
		JobType: "work", Data: jobdb.NewTaskDataOrPanic(nil),
	}})
	require.NoError(t, err)
	consumer, err := celltest.Submit(r, ctx, jobdb.SubmitJobRequest{Job: jobdb.SubmitJob{
		TenantId: "tenant", JobID: "consumer", Cell: "work", CellRepo: "example.test/work",
		JobType: "work", Data: jobdb.NewTaskDataOrPanic(nil),
		Dependencies: []jobdb.Dependency{{Target: jobdb.DependencyTarget{JobID: origin.JobKey.JobId}, Condition: jobdb.JobPrereqSuccess}},
	}})
	require.NoError(t, err)
	_, err = r.db.Exec(`CREATE TRIGGER reject_failure_settlement BEFORE UPDATE ON jobdb_dependency_waits
 WHEN NEW.state='FAILED' BEGIN SELECT RAISE(ABORT,'injected public waiter failure'); END`)
	require.NoError(t, err)
	before, definitions := compatibilitySnapshot(t, r.db), schemaSnapshot(t, r.db)
	req := jobdb.CancelJobRequest{JobKey: origin.JobKey}
	err = r.CancelJob(ctx, req)
	require.ErrorContains(t, err, "injected public waiter failure")
	require.NoError(t, r.Close(ctx))
	r, err = NewFromConfig(ctx, cfg)
	require.NoError(t, err)
	defer r.Close(ctx)
	require.Equal(t, before, compatibilitySnapshot(t, r.db), "job, closure and every wait change must roll back")
	require.Equal(t, definitions, schemaSnapshot(t, r.db))
	waitKey := jobdb.DependencyWaitKey{JobKey: consumer.JobKey, WaitID: "submission"}
	wait, err := r.GetDependencyWait(ctx, waitKey)
	require.NoError(t, err)
	require.Equal(t, jobdb.DependencyPending, wait.State)
	_, err = r.db.Exec(`DROP TRIGGER reject_failure_settlement`)
	require.NoError(t, err)
	require.NoError(t, r.CancelJob(ctx, req))
	committed := compatibilitySnapshot(t, r.db)
	require.NoError(t, r.Close(ctx))
	r, err = NewFromConfig(ctx, cfg)
	require.NoError(t, err)
	defer r.Close(ctx)
	wait, err = r.GetDependencyWait(ctx, waitKey)
	require.NoError(t, err)
	require.Equal(t, jobdb.DependencyFailed, wait.State)
	var failure *jobdb.DependencyFailedError
	require.ErrorAs(t, wait.Err(), &failure)
	require.True(t, failure.NonRetryable())
	require.Equal(t, origin.JobKey.JobId, failure.Failure.JobID)
	visible, err := r.ListJobs(ctx, jobdb.ListJobsRequest{TenantIds: []string{"tenant"}, JobTypes: []string{jobdb.GoalFailureJobType}})
	require.NoError(t, err)
	require.Empty(t, visible.Jobs, "exact failure must not publish a legacy failure record")
	all, err := r.ListJobs(ctx, jobdb.ListJobsRequest{TenantIds: []string{"tenant"}, JobTypes: []string{jobdb.GoalFailureJobType}, IncludeHidden: true})
	require.NoError(t, err)
	require.Empty(t, all.Jobs)
	require.Equal(t, committed, compatibilitySnapshot(t, r.db))
}
