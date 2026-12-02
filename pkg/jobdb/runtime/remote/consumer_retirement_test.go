package remote

import (
	"context"
	"encoding/json"
	"strings"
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

func runConsumerRejectionRace(t *testing.T, runtime *Runtime) {
	t.Helper()
	ctx := celltest.Context(context.Background())
	valid := consumerSubmission("destination")
	_, err := celltest.Submit(runtime, ctx, consumerSubmission("source"))
	require.NoError(t, err)
	obsolete := valid
	obsolete.Job.GoalID = "unreadable-goal"
	obsolete.Job.Data = jobdb.NewTaskDataOrPanic("must not be published")
	type result struct {
		handle jobdb.JobHandle
		body   []byte
		err    error
	}
	started := make(chan struct{})
	accepted, rejected := make(chan result, 1), make(chan result, 1)
	go func() {
		<-started
		handle, err := runtime.SubmitJob(ctx, valid)
		accepted <- result{handle: handle, err: err}
	}()
	go func() {
		<-started
		body := strings.NewReader(`{"job":{"goalId":"unreadable-goal","cell":"work","jobType":"work"}}`)
		response, err := runtime.client.PutJobWithBodyWithResponse(ctx, valid.Job.TenantId, valid.Job.JobID, "application/json", body)
		if err != nil {
			rejected <- result{err: err}
			return
		}
		rejected <- result{body: response.Body, err: explicitJobCreateError("put obsolete job", response.StatusCode(), response.Body, response.JSON409)}
	}()
	close(started)
	good, bad := <-accepted, <-rejected
	require.NoError(t, good.err)
	require.ErrorIs(t, bad.err, jobdb.ErrPrimaryGoalSelectionUnsupported)
	require.NotContains(t, string(bad.body), "jobKey")
	require.NotContains(t, string(bad.body), "unreadable-goal")
	before, err := runtime.GetJob(ctx, good.handle.JobKey)
	require.NoError(t, err)
	bad.handle, bad.err = runtime.SubmitJob(ctx, obsolete)
	require.ErrorIs(t, bad.err, jobdb.ErrPrimaryGoalSelectionUnsupported)
	require.Empty(t, bad.handle)
	handle, err := runtime.SubmitJob(ctx, valid)
	require.NoError(t, err)
	require.Equal(t, good.handle, handle)
	after, err := runtime.GetJob(ctx, handle.JobKey)
	require.NoError(t, err)
	require.Equal(t, before, after)
	chapter, err := runtime.GetChapter(ctx, jobdb.ChapterRef{JobKey: handle.JobKey, Ordinal: 0})
	require.NoError(t, err)
	start, ok := chapter.Body.(jobdb.JobStartChapter)
	require.True(t, ok, "expected start chapter, got %T", chapter.Body)
	require.JSONEq(t, `"valid"`, string(start.Input.Data))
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
