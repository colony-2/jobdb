package sqlite

import (
	"context"
	"database/sql"
	"path/filepath"
	"testing"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/celltest"
	"github.com/colony-2/jobdb/pkg/jobdb/internal/goalstate"
	"github.com/stretchr/testify/require"
)

func TestPreCellFormatRejected(t *testing.T) {
	db, err := sql.Open("sqlite", ":memory:")
	require.NoError(t, err)
	defer db.Close()
	db.SetMaxOpenConns(1)
	_, err = db.Exec("CREATE TABLE jobdb_jobs(job_id TEXT); INSERT INTO jobdb_jobs VALUES('old'); PRAGMA user_version=9;")
	require.NoError(t, err)
	require.ErrorContains(t, migrate(context.Background(), db), "unsupported")
	var id string
	require.NoError(t, db.QueryRow("SELECT job_id FROM jobdb_jobs").Scan(&id))
	require.Equal(t, "old", id)
}
func TestExactCompletionDurabilityAndIndependentWriters(t *testing.T) {
	ctx := celltest.Context(context.Background())
	cfg := Config{Projects: celltest.UnrestrictedProjects{}, DBPath: filepath.Join(t.TempDir(), "jobs.db")}
	r1, err := NewFromConfig(ctx, cfg)
	require.NoError(t, err)
	defer r1.Close(ctx)
	r2, err := NewFromConfig(ctx, cfg)
	require.NoError(t, err)
	defer r2.Close(ctx)
	submit := func(id string) jobdb.JobHandle {
		h, err := celltest.Submit(r1, ctx, jobdb.SubmitJobRequest{Job: jobdb.SubmitJob{Cell: "test", CellRepo: "example.test/test", TenantId: "tenant", JobID: id, JobType: "work", Data: jobdb.NewTaskDataOrPanic(nil)}})
		require.NoError(t, err)
		return h
	}
	producers := []jobdb.JobHandle{submit("a"), submit("b")}
	consumer, err := celltest.Submit(r1, ctx, jobdb.SubmitJobRequest{Job: jobdb.SubmitJob{Cell: "test", CellRepo: "example.test/test", TenantId: "tenant", JobID: "consumer", JobType: "join", Data: jobdb.NewTaskDataOrPanic(nil), Dependencies: []jobdb.Dependency{
		{Target: jobdb.DependencyTarget{JobID: producers[0].JobKey.JobId}, Condition: jobdb.JobPrereqSuccess},
		{Target: jobdb.DependencyTarget{JobID: producers[1].JobKey.JobId}, Condition: jobdb.JobPrereqSuccess},
	}}})
	require.NoError(t, err)
	start := make(chan struct{})
	errs := make(chan error, 2)
	for index, writer := range []*Runtime{r1, r2} {
		key := producers[index].JobKey
		lease, err := writer.GetJobLease(ctx, jobdb.GetJobLeaseRequest{JobKey: key, WorkerID: key.JobId, Routes: []jobdb.Route{{JobType: "work"}}, LeaseDuration: time.Hour})
		require.NoError(t, err)
		require.NotNil(t, lease)
		go func() {
			<-start
			final := jobdb.Chapter{Ordinal: 1, TaskType: "work", CreatedAt: time.Now().UTC(), Body: jobdb.JobAttemptOutcomeChapter{Outcome: jobdb.ApplicationOutputOutcome{Output: jobdb.ApplicationOutputBytes{Data: []byte(`"done"`)}}}}
			errs <- lease.Complete(ctx, jobdb.CompleteExecutionRequest{Status: "success", Chapter: &final})
		}()
	}
	close(start)
	require.NoError(t, <-errs)
	require.NoError(t, <-errs)
	filter := jobdb.ListDependencyWaitsRequest{TenantId: consumer.JobKey.TenantId, ConsumerJobID: consumer.JobKey.JobId}
	settled, err := r1.ListDependencyWaits(ctx, filter)
	require.NoError(t, err)
	require.Len(t, settled.Waits, 1)
	require.Equal(t, jobdb.DependencySatisfied, settled.Waits[0].State)
	require.Len(t, settled.Waits[0].Dependencies, len(producers))
	for index, entry := range settled.Waits[0].Dependencies {
		require.Equal(t, producers[index].JobKey.JobId, entry.SatisfiedByJobID)
	}
	require.NoError(t, r1.Close(ctx))
	require.NoError(t, r2.Close(ctx))
	r3, err := NewFromConfig(ctx, cfg)
	require.NoError(t, err)
	defer r3.Close(ctx)
	durable, err := r3.ListDependencyWaits(ctx, filter)
	require.NoError(t, err)
	require.Equal(t, settled, durable)
	var links int
	require.NoError(t, r3.db.QueryRow("SELECT count(*) FROM sqlite_master WHERE name IN ('jobdb_goal_candidates','jobdb_goals')").Scan(&links))
	require.Zero(t, links)
}
func TestExactReservationSurvivesReopenBeforePublication(t *testing.T) {
	ctx := celltest.Context(context.Background())
	cfg := Config{Projects: celltest.UnrestrictedProjects{}, DBPath: filepath.Join(t.TempDir(), "jobs.db")}
	r, err := NewFromConfig(ctx, cfg)
	require.NoError(t, err)
	req := jobdb.SubmitJobRequest{Job: jobdb.SubmitJob{Cell: "test", CellRepo: "example.test/test", TenantId: "tenant", JobID: "new", JobType: "work", Data: jobdb.NewTaskDataOrPanic(nil)}}
	prep, err := goalstate.SubmitPreparation(ctx, req, "")
	require.NoError(t, err)
	_, err = r.CreateCell(ctx, jobdb.CreateCellRequest{TenantID: "tenant", Name: "test", Repo: "example.test/test"})
	require.NoError(t, err)
	first, err := r.PrepareJob(ctx, prep)
	require.NoError(t, err)
	require.False(t, first.Published)
	require.NotContains(t, prep.Descriptor, `"GoalID"`)
	_, err = r.GetJob(ctx, first.Key)
	require.ErrorIs(t, err, jobdb.ErrJobNotFound)
	require.NoError(t, r.Close(ctx))
	r, err = NewFromConfig(ctx, cfg)
	require.NoError(t, err)
	defer r.Close(ctx)
	h, err := celltest.Submit(r, ctx, req)
	require.NoError(t, err)
	require.Equal(t, first.Key, h.JobKey)
	retry, err := celltest.Submit(r, ctx, req)
	require.NoError(t, err)
	require.Equal(t, h, retry)
}
