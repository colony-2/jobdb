package remote

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/celltest"
	"github.com/stretchr/testify/require"
)

func consumerSubmission(id string) jobdb.SubmitJobRequest {
	return jobdb.SubmitJobRequest{Job: jobdb.SubmitJob{
		TenantId: "tenant", JobID: id, Cell: "work", CellRepo: "example.test/work", JobType: "work",
		Data: jobdb.NewTaskDataOrPanic("valid"),
	}}
}

func runConsumerExactFailureIsolation(t *testing.T, runtime jobdb.ConsumerRuntime) {
	t.Helper()
	ctx := celltest.Context(context.Background())
	failed, err := celltest.Submit(runtime, ctx, consumerSubmission("failed"))
	require.NoError(t, err)
	unrelated, err := runtime.SubmitJob(ctx, consumerSubmission("unrelated"))
	require.NoError(t, err)
	waitFor := func(consumerID string, producer jobdb.JobKey, condition jobdb.JobPrereqCondition) jobdb.DependencyWaitKey {
		req := consumerSubmission(consumerID)
		req.Job.Dependencies = []jobdb.Dependency{{Target: jobdb.DependencyTarget{JobID: producer.JobId}, Condition: condition}}
		handle, err := runtime.SubmitJob(ctx, req)
		require.NoError(t, err)
		return jobdb.DependencyWaitKey{JobKey: handle.JobKey, WaitID: "submission"}
	}
	successOnly := waitFor("success-only", failed.JobKey, jobdb.JobPrereqSuccess)
	completion := waitFor("completion", failed.JobKey, jobdb.JobPrereqComplete)
	independent := waitFor("independent", unrelated.JobKey, jobdb.JobPrereqSuccess)
	require.NoError(t, runtime.CancelJob(ctx, jobdb.CancelJobRequest{JobKey: failed.JobKey}))
	checkFailure := func() {
		wait, err := runtime.GetDependencyWait(ctx, successOnly)
		require.NoError(t, err)
		require.Equal(t, jobdb.DependencyFailed, wait.State)
		var typed *jobdb.DependencyFailedError
		require.ErrorAs(t, wait.Err(), &typed)
		require.True(t, typed.NonRetryable())
		require.Equal(t, failed.JobKey.JobId, typed.Failure.JobID)
	}
	checkFailure()
	wait, err := runtime.GetDependencyWait(ctx, completion)
	require.NoError(t, err)
	require.Equal(t, jobdb.DependencySatisfied, wait.State)
	require.Equal(t, failed.JobKey.JobId, wait.Dependencies[0].SatisfiedByJobID)
	wait, err = runtime.GetDependencyWait(ctx, independent)
	require.NoError(t, err)
	require.Equal(t, jobdb.DependencyPending, wait.State)
	lease, err := runtime.GetJobLease(ctx, jobdb.GetJobLeaseRequest{JobKey: unrelated.JobKey, WorkerID: "worker", Routes: []jobdb.Route{{JobType: "work"}}, LeaseDuration: time.Minute})
	require.NoError(t, err)
	require.NotNil(t, lease)
	chapter := jobdb.Chapter{Ordinal: 1, TaskType: "work", CreatedAt: time.Now().UTC(), Body: jobdb.JobAttemptOutcomeChapter{Outcome: jobdb.ApplicationOutputOutcome{Output: jobdb.ApplicationOutputBytes{Data: json.RawMessage(`"done"`)}}}}
	require.NoError(t, lease.Complete(ctx, jobdb.CompleteExecutionRequest{Status: "success", Chapter: &chapter}))
	wait, err = runtime.GetDependencyWait(ctx, independent)
	require.NoError(t, err)
	require.Equal(t, jobdb.DependencySatisfied, wait.State)
	require.Equal(t, unrelated.JobKey.JobId, wait.Dependencies[0].SatisfiedByJobID)
	checkFailure()
}
