package sqlite

import (
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"testing"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/celltest"
	runtimecore "github.com/colony-2/jobdb/pkg/jobdb/runtime/core"
	"github.com/stretchr/testify/require"
)

func TestObsoleteSubmissionCannotRecoverConvertedReceipt(t *testing.T) {
	ctx := celltest.Context(context.Background())
	config := Config{Projects: celltest.UnrestrictedProjects{}, DBPath: filepath.Join(t.TempDir(), "receipts.db")}
	database, err := sql.Open(sqliteDriverName, config.DBPath)
	require.NoError(t, err)
	t.Cleanup(func() { _ = database.Close() })
	database.SetMaxIdleConns(0)
	fixture, err := os.ReadFile(filepath.Join("testdata", "goal-runtime-11.sql"))
	require.NoError(t, err)
	_, err = database.Exec(string(fixture))
	require.NoError(t, err)
	var goalID string
	require.NoError(t, database.QueryRow(`SELECT goal_id FROM jobdb_submission_receipts WHERE tenant_id='tenant' AND job_id='selected'`).Scan(&goalID))
	report, err := RetireGoals(ctx, config.DBPath, retirementBackup(t, database))
	require.NoError(t, err, "%+v", report.Issues)
	for _, phase := range []string{"converted", "reopened", "reclaimed"} {
		t.Run(phase, func(t *testing.T) {
			storage, err := NewFromConfig(ctx, config)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, storage.Close(ctx)) })
			if phase == "reclaimed" {
				_, err = storage.db.Exec(`DELETE FROM jobdb_dependency_targets WHERE tenant_id='tenant' AND job_id='selected'; DELETE FROM jobdb_dependency_waits WHERE tenant_id='tenant' AND job_id='selected'; DELETE FROM jobdb_jobs WHERE tenant_id='tenant' AND job_id='selected'; DELETE FROM jobdb_goal_preparations WHERE tenant_id='tenant' AND job_id='selected'`)
				require.NoError(t, err)
			}
			var receipts int
			require.NoError(t, storage.db.QueryRow(`SELECT count(*) FROM jobdb_submission_receipts WHERE tenant_id='tenant' AND job_id='selected'`).Scan(&receipts))
			require.Equal(t, 1, receipts)
			scheduler := &coreEventScheduler{r: storage, CellRuntime: storage, DependencyWaitReader: storage, JobPreparationStore: storage}
			shared, err := runtimecore.NewRuntime(runtimecore.Config{Projects: config.Projects, Scheduler: scheduler, Chapters: coreEventChapters{r: storage}, Schemas: sqliteSchemaStore{runtime: storage}, Configurations: storage.Service.Store})
			require.NoError(t, err)
			before := compatibilitySnapshot(t, storage.db)
			for _, submit := range []func(context.Context, jobdb.SubmitJobRequest) (jobdb.JobHandle, error){storage.SubmitJob, shared.SubmitJob} {
				request := jobdb.SubmitJobRequest{Job: jobdb.SubmitJob{TenantId: "tenant", JobID: "selected", GoalID: goalID, Cell: "work", CellRepo: "example.test/work", JobType: "work", Data: jobdb.NewTaskDataOrPanic("fresh")}}
				handle, err := submit(ctx, request)
				require.ErrorIs(t, err, jobdb.ErrPrimaryGoalSelectionUnsupported)
				require.Empty(t, handle)
				request.Job.GoalID = ""
				handle, err = submit(ctx, request)
				require.True(t, jobdb.IsExistingJobMismatch(err), "%v", err)
				require.Empty(t, handle)
				request.Job.JobID = "no-receipt"
				request.Job.GoalID = goalID
				handle, err = submit(ctx, request)
				require.ErrorIs(t, err, jobdb.ErrPrimaryGoalSelectionUnsupported)
				require.Empty(t, handle)
			}
			require.Equal(t, before, compatibilitySnapshot(t, storage.db))
		})
	}
}

func TestExactSubmissionReceiptIndependentWriters(t *testing.T) {
	ctx := celltest.Context(context.Background())
	config := Config{Projects: celltest.UnrestrictedProjects{}, DBPath: filepath.Join(t.TempDir(), "writers.db")}
	first, err := NewFromConfig(ctx, config)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, first.Close(ctx)) })
	cell, err := first.CreateCell(ctx, jobdb.CreateCellRequest{TenantID: "tenant", Name: "work", Repo: "example.test/work"})
	require.NoError(t, err)
	second, err := NewFromConfig(ctx, config)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, second.Close(ctx)) })
	request := jobdb.SubmitJobRequest{Job: jobdb.SubmitJob{TenantId: "tenant", JobID: "dest", Cell: "work", CellRepo: "example.test/work", JobType: "work", Data: jobdb.NewTaskDataOrPanic("fresh")}}
	start := make(chan struct{})
	type result struct {
		handle jobdb.JobHandle
		err    error
	}
	results := make(chan result, 2)
	for _, writer := range []*Runtime{first, second} {
		go func() {
			<-start
			handle, err := writer.SubmitJob(ctx, request)
			results <- result{handle, err}
		}()
	}
	close(start)
	firstResult, secondResult := <-results, <-results
	require.NoError(t, firstResult.err)
	require.NoError(t, secondResult.err)
	require.Equal(t, firstResult.handle, secondResult.handle)
	require.Equal(t, cell.ID, firstResult.handle.CellID)
	var count int
	require.NoError(t, first.db.QueryRow(`SELECT count(*) FROM jobdb_jobs WHERE tenant_id='tenant' AND job_id='dest' AND creation_enabled=1 AND length(creation_hash)>0 AND length(creation_facts)>0`).Scan(&count))
	require.Equal(t, 1, count)
	require.NoError(t, first.db.QueryRow(`SELECT count(*) FROM jobdb_chapter_chapters WHERE story_id='dest'`).Scan(&count))
	require.Equal(t, 1, count)
	require.NoError(t, second.db.QueryRow(`SELECT count(*) FROM jobdb_job_preparations WHERE tenant_id='tenant' AND job_id='dest'`).Scan(&count))
	require.Zero(t, count)
}
