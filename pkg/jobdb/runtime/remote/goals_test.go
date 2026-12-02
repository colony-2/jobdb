package remote

import (
	"context"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/celltest"

	sqliteruntime "github.com/colony-2/jobdb/pkg/jobdb/runtime/sqlite"

	"net/http/httptest"
	"testing"
	"time"

	toyruntime "github.com/colony-2/jobdb/pkg/jobdb/runtime/toy"
	"github.com/stretchr/testify/require"
)

func goalRuntimes(t *testing.T, run func(*testing.T, jobdb.WorkflowRuntime)) {
	for _, backend := range []string{"toy", "sqlite"} {
		for _, transport := range []string{"local", "http"} {
			t.Run(backend+"/"+transport, func(t *testing.T) {
				var runtime jobdb.WorkflowRuntime
				if backend == "toy" {
					runtime = toyruntime.New(toyruntime.WithProjects(celltest.UnrestrictedProjects{}))
				} else {
					embedded, err := sqliteruntime.StartEmbeddedRuntime(celltest.Context(context.Background()), sqliteruntime.WithProjects(celltest.UnrestrictedProjects{}))
					require.NoError(t, err)
					t.Cleanup(embedded.Shutdown)
					runtime = embedded.Runtime
				}
				if transport == "http" {
					server := httptest.NewServer(celltest.Handler(NewServer(runtime)))
					t.Cleanup(server.Close)
					remote, err := New(server.URL, server.Client())
					require.NoError(t, err)
					runtime = remote
				}
				run(t, runtime)
			})
		}
	}
}
func goalSubmit(t *testing.T, r jobdb.WorkflowRuntime, id string, deps ...jobdb.Dependency) jobdb.JobHandle {
	t.Helper()
	handle, err := celltest.Submit(r, celltest.Context(context.Background()), jobdb.SubmitJobRequest{Job: jobdb.SubmitJob{Cell: "test", CellRepo: "example.test/test", TenantId: "tenant", JobID: id, JobType: "work", Data: jobdb.NewTaskDataOrPanic("input"), Dependencies: deps}})
	require.NoError(t, err)
	return handle
}
func goalLease(t *testing.T, r jobdb.WorkflowRuntime, h jobdb.JobHandle) jobdb.ExecutionLease {
	t.Helper()
	lease, err := r.GetJobLease(celltest.Context(context.Background()), jobdb.GetJobLeaseRequest{JobKey: h.JobKey, WorkerID: "worker", Routes: []jobdb.Route{{JobType: "work"}}, LeaseDuration: time.Minute})
	require.NoError(t, err)
	return lease
}
func goalComplete(t *testing.T, r jobdb.WorkflowRuntime, h jobdb.JobHandle, success bool) {
	t.Helper()
	lease := goalLease(t, r, h)
	require.NotNil(t, lease)
	require.Equal(t, h.JobKey, lease.Job().JobKey)
	var outcome jobdb.ChapterOutcome = jobdb.ApplicationOutputOutcome{Output: jobdb.ApplicationOutputBytes{Data: []byte(`"done"`)}}
	status := "success"
	if !success {
		status = "failed_app"
		outcome = jobdb.AppErrorOutcome{Error: jobdb.AppErrorPayload{Message: "try again"}}
	}
	chapter := jobdb.Chapter{Ordinal: 1, TaskType: "work", CreatedAt: time.Now().UTC(), Body: jobdb.JobAttemptOutcomeChapter{Outcome: outcome}}
	require.NoError(t, lease.Complete(celltest.Context(context.Background()), jobdb.CompleteExecutionRequest{Status: status, Chapter: &chapter}))
}
func TestDependencyTimeoutCancellationAndValidation(t *testing.T) {
	goalRuntimes(t, func(t *testing.T, r jobdb.WorkflowRuntime) {
		ctx := celltest.Context(context.Background())
		a := goalSubmit(t, r, "a")
		consumer := goalSubmit(t, r, "consumer")
		lease := goalLease(t, r, consumer)
		past := time.Now().Add(-time.Second).UTC()
		wait := jobdb.DependencyWait{WaitID: "deadline", Deadline: &past, Dependencies: []jobdb.Dependency{{Target: jobdb.DependencyTarget{JobID: a.JobKey.JobId}, Condition: jobdb.JobPrereqSuccess}}}
		require.NoError(t, lease.Reschedule(ctx, jobdb.RescheduleExecutionRequest{NextRoute: jobdb.Route{JobType: "work"}, DependencyWait: &wait}))
		w, err := r.GetDependencyWait(ctx, jobdb.DependencyWaitKey{JobKey: consumer.JobKey, WaitID: "deadline"})
		require.NoError(t, err)
		require.Equal(t, jobdb.DependencyTimedOut, w.State)
		goalComplete(t, r, a, true)
		after, err := r.GetDependencyWait(ctx, jobdb.DependencyWaitKey{JobKey: consumer.JobKey, WaitID: "deadline"})
		require.NoError(t, err)
		require.Equal(t, w, after)
		b := goalSubmit(t, r, "b")
		exact := goalSubmit(t, r, "exact", jobdb.Dependency{Target: jobdb.DependencyTarget{JobID: b.JobKey.JobId}, Condition: jobdb.JobPrereqComplete})
		success := goalSubmit(t, r, "success", jobdb.Dependency{Target: jobdb.DependencyTarget{JobID: b.JobKey.JobId}, Condition: jobdb.JobPrereqSuccess})
		require.Nil(t, goalLease(t, r, exact))
		require.NoError(t, r.CancelJob(ctx, jobdb.CancelJobRequest{JobKey: b.JobKey}))
		for _, h := range []jobdb.JobHandle{exact, success} {
			outcome, err := r.GetDependencyWait(ctx, jobdb.DependencyWaitKey{JobKey: h.JobKey, WaitID: "submission"})
			require.NoError(t, err)
			if h == exact {
				require.Equal(t, jobdb.DependencySatisfied, outcome.State)
			} else {
				require.Equal(t, jobdb.DependencyFailed, outcome.State)
				require.Error(t, outcome.Err())
			}
			require.NotNil(t, goalLease(t, r, h))
		}
		_, err = r.GetDependencyWait(ctx, jobdb.DependencyWaitKey{JobKey: jobdb.JobKey{TenantId: "another", JobId: consumer.JobKey.JobId}, WaitID: "deadline"})
		require.ErrorIs(t, err, jobdb.ErrJobNotFound)
		obsolete, err := r.SubmitRestartJob(ctx, jobdb.SubmitRestartJobRequest{Job: jobdb.SubmitRestartJob{Cell: "test", JobID: "closed-restart", PriorJobKey: a.JobKey, ShareGoal: true}})
		require.ErrorIs(t, err, jobdb.ErrJobGoalSemanticsUnsupported)
		require.Empty(t, obsolete)
		invalid := jobdb.SubmitJobRequest{Job: jobdb.SubmitJob{Cell: "test", CellRepo: "example.test/test", TenantId: "tenant", JobID: "invalid", JobType: "work", Data: jobdb.NewTaskDataOrPanic(nil), Dependencies: []jobdb.Dependency{{Target: jobdb.DependencyTarget{JobID: "a", GoalID: "retired"}, Condition: jobdb.JobPrereqSuccess}}}}
		_, err = celltest.Submit(r, ctx, invalid)
		require.ErrorIs(t, err, jobdb.ErrInvalidDependency)
	})
}
