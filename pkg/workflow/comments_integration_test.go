package workflow_test

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/celltest"
	"github.com/colony-2/jobdb/pkg/jobdb/runtime/remote"
	wf "github.com/colony-2/jobdb/pkg/workflow"
	"github.com/stretchr/testify/require"
)

func TestCommentsV2SDKWholeJobRetry(t *testing.T) {
	for _, backend := range []string{"toy", "sqlite", "remote"} {
		t.Run(backend, func(t *testing.T) {
			runtime := alternateRuntime(t, backend)
			comments := runtime.(jobdb.CommentsV2)
			ctx, cancel := context.WithTimeout(celltest.Context(context.Background()), 10*time.Second)
			defer cancel()
			var attempts atomic.Int32
			worker := wf.ExecutionWorker{JobType: "comments-retry", Execute: func(exec wf.ExecutionContext, input jobdb.JobData) (jobdb.JobData, error) {
				if attempts.Add(1) == 1 {
					return exec.DoScope(`pretend/task:"echo"#1/attempt:1`, wf.ScopeOptions{}, func(wf.ExecutionContext) (jobdb.JobData, error) {
						return nil, errors.New("failure before any task")
					})
				}
				return exec.DoTask(invocation(`first/attempt:"one"`), func(context.Context) (jobdb.TaskData, error) { return input, nil })
			}}
			handle, err := celltest.Submit(runtime, ctx, jobdb.SubmitJobRequest{Job: jobdb.SubmitJob{Cell: "test", CellRepo: "example.test/test", TenantId: "tenant", JobType: worker.Name(), Data: jobdb.NewTaskDataOrPanic(1), RunPolicy: jobdb.RunPolicy{Retry: jobdb.RetryPolicy{MaximumAttempts: 2, BackoffCoefficient: 1}}}})
			require.NoError(t, err)
			post, err := comments.PostCommentV2(ctx, jobdb.PostCommentV2Request{JobKey: handle.JobKey, RetryKey: "chapter-zero", Audience: jobdb.CommentInformTask})
			require.NoError(t, err)
			batches := make(chan *wf.TaskCommentSubscriptionV2, 1)
			task := executionTestTask{"echo", func(tc wf.TaskContext, in jobdb.TaskData) (jobdb.TaskData, error) {
				batch, err := tc.StartCommentsV2(ctx)
				if err == nil {
					batches <- batch
				}
				return in, err
			}}
			run, err := wf.GetJobForRun(ctx, runtime, wf.GetJobForRunRequest{JobKey: handle.JobKey, JobWorker: worker, TaskWorkers: []wf.TaskWorker{task}, WorkerID: "retry-worker", LeaseDuration: time.Minute})
			require.NoError(t, err)
			outcome, err := run.Run(nil)
			require.NoError(t, err)
			require.Equal(t, wf.JobRunCompleted, outcome.Status, "%v", outcome.JobError)
			require.EqualValues(t, 2, attempts.Load())
			select {
			case batch := <-batches:
				require.Nil(t, batch.Snapshot.LastResultOrdinal)
				require.Equal(t, []jobdb.CommentV2{post}, batch.Startup)
			default:
				t.Fatal("no opted-in task ran")
			}
		})
	}
}

func TestCommentsV2SDKDelegationEndsWhenTaskReturns(t *testing.T) {
	runtime := alternateRuntime(t, "remote").(*remote.Runtime)
	ctx, cancel := context.WithTimeout(celltest.Context(context.Background()), 12*time.Second)
	defer cancel()
	returned, finish, leaveTask := make(chan struct{}), make(chan struct{}), make(chan struct{})
	worker := wf.ExecutionWorker{JobType: "comments-invocation", Execute: func(exec wf.ExecutionContext, input jobdb.JobData) (jobdb.JobData, error) {
		out, err := exec.DoTask(invocation("delegate"), func(context.Context) (jobdb.TaskData, error) { return input, nil })
		close(returned)
		select {
		case <-finish:
			return out, err
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}}
	key := submitExecutionTest(t, runtime, worker)
	post, err := runtime.PostCommentV2(ctx, jobdb.PostCommentV2Request{JobKey: key, RetryKey: "visible", Audience: jobdb.CommentInformTask})
	require.NoError(t, err)
	grant := make(chan jobdb.RenewableExecutionLease, 1)
	task := executionTestTask{"echo", func(tc wf.TaskContext, input jobdb.TaskData) (jobdb.TaskData, error) {
		child, err := tc.CreateDelegation(ctx, jobdb.CreateDelegationRequest{Permissions: jobdb.DelegationPermissions{ReadComments: true, Read: &jobdb.DelegationChapters{Ordinals: []int64{0}}}})
		if err != nil {
			return nil, err
		}
		grant <- child
		select {
		case <-leaveTask:
			return input, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}}
	run, err := wf.GetJobForRun(ctx, runtime, wf.GetJobForRunRequest{JobKey: key, JobWorker: worker, TaskWorkers: []wf.TaskWorker{task}, WorkerID: "comments-worker", LeaseDuration: time.Minute})
	require.NoError(t, err)
	done := make(chan error, 1)
	go func() {
		outcome, err := run.Run(nil)
		if err == nil && outcome.Status != wf.JobRunCompleted {
			err = fmt.Errorf("job status %s: %v", outcome.Status, outcome.JobError)
		}
		done <- err
	}()
	var child jobdb.RenewableExecutionLease
	select {
	case child = <-grant:
	case <-returned:
		t.Fatal("task returned without issuing a grant")
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	access := jobdb.CommentTaskAccess{JobKey: key, LeaseID: child.LeaseID(), LeaseToken: child.(interface{ LeaseToken() string }).LeaseToken()}
	get := jobdb.GetCommentV2Request{CommentReadV2: jobdb.CommentReadV2{JobKey: key, Task: &access}, ID: post.ID}
	got, err := runtime.GetCommentV2(ctx, get)
	require.NoError(t, err)
	require.Equal(t, post, got)
	close(leaveTask)
	select {
	case <-returned:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	_, err = runtime.GetCommentV2(ctx, get)
	require.ErrorIs(t, err, jobdb.ErrLeasePermissionDenied)
	_, err = runtime.GetChapter(ctx, jobdb.ChapterRef{JobKey: key, LeaseID: access.LeaseID, LeaseToken: access.LeaseToken, Ordinal: 0})
	require.NoError(t, err, "the same grant still authorizes a numbered read against the live parent")
	close(finish)
	require.NoError(t, <-done)
	get.Task = nil
	got, err = runtime.GetCommentV2(ctx, get)
	require.NoError(t, err)
	require.Equal(t, post, got)
}

func TestCommentsV2SDKStartupAndLive(t *testing.T) {
	for _, backend := range []string{"toy", "sqlite", "remote"} {
		t.Run(backend, func(t *testing.T) {
			runtime := alternateRuntime(t, backend)
			comments := runtime.(jobdb.CommentsV2)
			ctx, cancel := context.WithTimeout(celltest.Context(context.Background()), 8*time.Second)
			defer cancel()
			worker := wf.ExecutionWorker{JobType: "comments", Execute: func(exec wf.ExecutionContext, input jobdb.JobData) (jobdb.JobData, error) {
				return exec.DoTask(invocation("opt-in"), func(context.Context) (jobdb.TaskData, error) { return input, nil })
			}}
			key := submitExecutionTest(t, runtime, worker)
			startup, err := comments.PostCommentV2(ctx, jobdb.PostCommentV2Request{JobKey: key, RetryKey: "startup", Audience: jobdb.CommentInformTask})
			require.NoError(t, err)
			_, err = comments.PostCommentV2(ctx, jobdb.PostCommentV2Request{JobKey: key, RetryKey: "startup-private"})
			require.NoError(t, err)
			started := make(chan []jobdb.CommentV2, 1)
			allowListen := make(chan struct{})
			live := make(chan jobdb.CommentV2, 1)
			savedContext := make(chan wf.TaskContext, 1)
			var runs atomic.Int32
			task := executionTestTask{"echo", func(task wf.TaskContext, input jobdb.TaskData) (jobdb.TaskData, error) {
				runs.Add(1)
				savedContext <- task
				subscription, err := task.StartCommentsV2(ctx)
				if err != nil {
					return nil, err
				}
				started <- subscription.Startup
				select {
				case <-allowListen:
				case <-task.Context().Done():
					return nil, task.Context().Err()
				}
				handled := make(chan struct{})
				stop, err := subscription.Listen(ctx, func(_ context.Context, comment jobdb.CommentV2) error {
					live <- comment
					close(handled)
					return context.Canceled
				})
				if err != nil {
					return nil, err
				}
				defer stop()
				select {
				case <-handled:
					return input, nil
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			}}
			run, err := wf.GetJobForRun(ctx, runtime, wf.GetJobForRunRequest{JobKey: key, JobWorker: worker, TaskWorkers: []wf.TaskWorker{task}, WorkerID: "comment-task", LeaseDuration: 5 * time.Second})
			require.NoError(t, err)
			done := make(chan error, 1)
			go func() {
				outcome, err := run.Run(nil)
				if err == nil && outcome.Status != wf.JobRunCompleted {
					err = fmt.Errorf("job status %s: %v", outcome.Status, outcome.JobError)
				}
				done <- err
			}()
			select {
			case batch := <-started:
				require.Equal(t, []jobdb.CommentV2{startup}, batch)
			case err := <-done:
				t.Fatalf("task ended before startup: %v", err)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			chapters, err := runtime.ListChapters(ctx, jobdb.ListChaptersRequest{JobKey: key})
			require.NoError(t, err)
			anchor := chapters[len(chapters)-1].Ordinal
			_, err = comments.PostCommentV2(ctx, jobdb.PostCommentV2Request{JobKey: key, Anchor: anchor, RetryKey: "live-private"})
			require.NoError(t, err)
			post, err := comments.PostCommentV2(ctx, jobdb.PostCommentV2Request{JobKey: key, Anchor: anchor, RetryKey: "live", Audience: jobdb.CommentInformTask})
			require.NoError(t, err)
			close(allowListen)
			select {
			case got := <-live:
				require.Equal(t, post, got)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			select {
			case err := <-done:
				require.NoError(t, err)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			_, err = (<-savedContext).GetCommentV2(context.Background(), startup.ID)
			require.ErrorIs(t, err, context.Canceled)
			before, err := runtime.ListChapters(ctx, jobdb.ListChaptersRequest{JobKey: key})
			require.NoError(t, err)
			_, err = replayExecutionTest(t, runtime, key, worker, task)
			require.NoError(t, err)
			final, err := runtime.ListChapters(ctx, jobdb.ListChaptersRequest{JobKey: key})
			require.NoError(t, err)
			require.Equal(t, before, final)
			require.EqualValues(t, 1, runs.Load())
		})
	}
}
