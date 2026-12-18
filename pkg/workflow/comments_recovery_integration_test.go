package workflow_test

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/colony-2/jobdb/pkg/internal/commentinvocation"
	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/celltest"
	"github.com/colony-2/jobdb/pkg/jobdb/runtime/remote"
	wf "github.com/colony-2/jobdb/pkg/workflow"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCommentsV2SDKDrainsLostInitialRegistrationReceipt(test *testing.T) {
	ctx, cancel := context.WithTimeout(celltest.Context(context.Background()), 20*time.Second)
	defer cancel()
	backend := alternateRuntime(test, "sqlite")
	handler := celltest.Handler(remote.NewServer(backend))
	type registration struct {
		request *http.Request
		id      string
		status  int
	}
	committed := make(chan registration, 1)
	dropReceipt := make(chan struct{})
	owner := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if request.Method == http.MethodPost && strings.HasSuffix(request.URL.Path, "/comments/invocation") {
			reply := httptest.NewRecorder()
			handler.ServeHTTP(reply, request)
			committed <- registration{request.Clone(ctx), reply.Header().Get("X-JobDB-Comment-Invocation"), reply.Code}
			select {
			case <-dropReceipt:
				panic(http.ErrAbortHandler)
			case <-ctx.Done():
				return
			}
		}
		handler.ServeHTTP(writer, request)
	}))
	test.Cleanup(owner.Close)
	runtime, err := remote.New(owner.URL, owner.Client())
	require.NoError(test, err)
	returned, finish := make(chan struct{}), make(chan struct{})
	worker := wf.ExecutionWorker{JobType: "comments-lost-initial-receipt", Execute: func(exec wf.ExecutionContext, input jobdb.JobData) (jobdb.JobData, error) {
		out, err := exec.DoTask(invocation("lost-initial-receipt"), func(context.Context) (jobdb.TaskData, error) { return input, nil })
		close(returned)
		select {
		case <-finish:
			return out, err
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}}
	key := submitExecutionTest(test, runtime, worker)
	post, err := runtime.PostCommentV2(ctx, jobdb.PostCommentV2Request{JobKey: key, RetryKey: "visible", Audience: jobdb.CommentInformTask})
	require.NoError(test, err)
	openError := make(chan error, 1)
	task := executionTestTask{"echo", func(taskCtx wf.TaskContext, input jobdb.TaskData) (jobdb.TaskData, error) {
		_, err := taskCtx.GetCommentV2(ctx, post.ID)
		openError <- err
		return input, nil
	}}
	run, err := wf.GetJobForRun(ctx, runtime, wf.GetJobForRunRequest{JobKey: key, JobWorker: worker, TaskWorkers: []wf.TaskWorker{task}, WorkerID: "worker", LeaseDuration: time.Minute})
	require.NoError(test, err)
	done := make(chan error, 1)
	go func() {
		outcome, err := run.Run(nil)
		if err == nil && outcome.Status != wf.JobRunCompleted {
			err = fmt.Errorf("job status %s: %v", outcome.Status, outcome.JobError)
		}
		done <- err
	}()
	var receipt registration
	select {
	case receipt = <-committed:
	case <-ctx.Done():
		test.Fatal(ctx.Err())
	}
	require.Equal(test, http.StatusOK, receipt.status)
	require.NotEmpty(test, receipt.id)
	segments := strings.Split(receipt.request.URL.Path, "/")
	access := jobdb.CommentTaskAccess{JobKey: key, LeaseID: segments[len(segments)-3], LeaseToken: receipt.request.Header.Get("X-JobDB-Lease-Token")}
	lookup := jobdb.GetCommentV2Request{CommentReadV2: jobdb.CommentReadV2{JobKey: key, Task: &access}, ID: post.ID}
	bound := commentinvocation.Bind(ctx, receipt.id)
	got, err := runtime.GetCommentV2(bound, lookup)
	require.NoError(test, err, "the first registration committed before its receipt was lost")
	require.Equal(test, post, got)
	close(dropReceipt)
	select {
	case <-returned:
	case <-ctx.Done():
		test.Fatal(ctx.Err())
	}
	require.Error(test, <-openError, "the worker did not receive the registration receipt")
	_, err = runtime.GetCommentV2(bound, lookup)
	require.ErrorIs(test, err, jobdb.ErrLeasePermissionDenied, "the task returned while its unacknowledged binding was still usable")
	delayed := httptest.NewRecorder()
	handler.ServeHTTP(delayed, receipt.request)
	require.Equal(test, http.StatusForbidden, delayed.Code, "the original send timestamp cannot authorize a delayed registration after return")
	_, err = runtime.GetChapter(ctx, jobdb.ChapterRef{JobKey: key, LeaseID: access.LeaseID, LeaseToken: access.LeaseToken, Ordinal: 0})
	require.NoError(test, err, "the parent lease must remain live")
	close(finish)
	select {
	case err := <-done:
		require.NoError(test, err)
	case <-ctx.Done():
		test.Fatal(ctx.Err())
	}
	got, err = runtime.GetCommentV2(ctx, jobdb.GetCommentV2Request{CommentReadV2: jobdb.CommentReadV2{JobKey: key}, ID: post.ID})
	require.NoError(test, err, "history stays readable after completion")
	require.Equal(test, post, got)
}

func TestCommentsV2SDKRecoversAfterRenewalOutage(test *testing.T) {
	ctx, cancel := context.WithTimeout(celltest.Context(context.Background()), 25*time.Second)
	defer cancel()
	backend := alternateRuntime(test, "sqlite")
	handler := celltest.Handler(remote.NewServer(backend))
	var outage atomic.Bool
	var dropped atomic.Int64
	owner := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if request.Method == http.MethodPatch && strings.HasSuffix(request.URL.Path, "/comments/invocation") && outage.Load() {
			dropped.Add(1)
			writer.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		handler.ServeHTTP(writer, request)
	}))
	defer owner.Close()
	runtime, err := remote.New(owner.URL, owner.Client())
	require.NoError(test, err)
	leave, returned, finish := make(chan struct{}), make(chan struct{}), make(chan struct{})
	worker := wf.ExecutionWorker{JobType: "comments-recovery", Execute: func(exec wf.ExecutionContext, input jobdb.JobData) (jobdb.JobData, error) {
		out, err := exec.DoTask(invocation("renewal-outage"), func(context.Context) (jobdb.TaskData, error) { return input, nil })
		close(returned)
		select {
		case <-finish:
			return out, err
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}}
	key := submitExecutionTest(test, runtime, worker)
	startup, err := runtime.PostCommentV2(ctx, jobdb.PostCommentV2Request{JobKey: key, RetryKey: "startup", Audience: jobdb.CommentInformTask})
	require.NoError(test, err)
	started := make(chan wf.TaskContext, 1)
	batch := make(chan *wf.TaskCommentSubscriptionV2, 1)
	live := make(chan jobdb.CommentV2, 2)
	task := executionTestTask{"echo", func(taskCtx wf.TaskContext, input jobdb.TaskData) (jobdb.TaskData, error) {
		subscription, err := taskCtx.StartCommentsV2(ctx)
		if err != nil {
			return nil, err
		}
		stop, err := subscription.Listen(ctx, func(_ context.Context, comment jobdb.CommentV2) error {
			select {
			case live <- comment:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		})
		if err != nil {
			return nil, err
		}
		defer stop()
		batch <- subscription
		started <- taskCtx
		select {
		case <-leave:
			return input, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}}
	run, err := wf.GetJobForRun(ctx, runtime, wf.GetJobForRunRequest{JobKey: key, JobWorker: worker, TaskWorkers: []wf.TaskWorker{task}, WorkerID: "worker", LeaseDuration: time.Minute})
	require.NoError(test, err)
	done := make(chan error, 1)
	go func() {
		outcome, err := run.Run(nil)
		if err == nil && outcome.Status != wf.JobRunCompleted {
			err = fmt.Errorf("job status %s: %v", outcome.Status, outcome.JobError)
		}
		done <- err
	}()
	var taskCtx wf.TaskContext
	select {
	case taskCtx = <-started:
	case <-returned:
		test.Fatal("task returned before opting in")
	case <-ctx.Done():
		test.Fatal(ctx.Err())
	}
	subscription := <-batch
	require.Equal(test, []jobdb.CommentV2{startup}, subscription.Startup)
	grantRequest := jobdb.CreateDelegationRequest{Permissions: jobdb.DelegationPermissions{ReadComments: true, Read: &jobdb.DelegationChapters{Ordinals: []int64{0}}}}
	oldGrant, err := taskCtx.CreateDelegation(ctx, grantRequest)
	require.NoError(test, err)
	delegatedRead := func(grant jobdb.RenewableExecutionLease) jobdb.GetCommentV2Request {
		access := jobdb.CommentTaskAccess{JobKey: key, LeaseID: grant.LeaseID(), LeaseToken: grant.(interface{ LeaseToken() string }).LeaseToken()}
		return jobdb.GetCommentV2Request{CommentReadV2: jobdb.CommentReadV2{JobKey: key, Task: &access}, ID: startup.ID}
	}
	oldLookup := delegatedRead(oldGrant)
	got, err := runtime.GetCommentV2(ctx, oldLookup)
	require.NoError(test, err)
	require.Equal(test, startup, got)
	outage.Store(true)
	require.EventuallyWithT(test, func(check *assert.CollectT) {
		_, err := taskCtx.GetCommentV2(ctx, startup.ID)
		require.ErrorIs(check, err, jobdb.ErrLeasePermissionDenied)
	}, 8*time.Second, 50*time.Millisecond, "the task must remain live past binding expiry")
	require.Positive(test, dropped.Load())
	chapters, err := runtime.ListChapters(ctx, jobdb.ListChaptersRequest{JobKey: key})
	require.NoError(test, err)
	post, err := runtime.PostCommentV2(ctx, jobdb.PostCommentV2Request{JobKey: key, Anchor: chapters[len(chapters)-1].Ordinal, RetryKey: "live", Audience: jobdb.CommentInformTask})
	require.NoError(test, err)
	outage.Store(false)
	require.EventuallyWithT(test, func(check *assert.CollectT) {
		got, err := taskCtx.GetCommentV2(ctx, startup.ID)
		require.NoError(check, err)
		require.Equal(check, startup, got)
	}, 4*time.Second, 50*time.Millisecond, "the same task must regain exact lookup after the transport recovers")
	_, err = runtime.GetCommentV2(ctx, oldLookup)
	require.ErrorIs(test, err, jobdb.ErrLeasePermissionDenied)
	select {
	case got := <-live:
		require.Equal(test, post, got, "live delivery resumes after the original startup frontier")
	case <-ctx.Done():
		test.Fatal(ctx.Err())
	}
	newGrant, err := taskCtx.CreateDelegation(ctx, grantRequest)
	require.NoError(test, err)
	newLookup := delegatedRead(newGrant)
	got, err = runtime.GetCommentV2(ctx, newLookup)
	require.NoError(test, err)
	require.Equal(test, startup, got)
	close(leave)
	select {
	case <-returned:
	case <-ctx.Done():
		test.Fatal(ctx.Err())
	}
	_, err = runtime.GetCommentV2(ctx, newLookup)
	require.ErrorIs(test, err, jobdb.ErrLeasePermissionDenied, "return must revoke the replacement while the parent lease is live")
	access := newLookup.Task
	_, err = runtime.GetChapter(ctx, jobdb.ChapterRef{JobKey: key, LeaseID: access.LeaseID, LeaseToken: access.LeaseToken, Ordinal: 0})
	require.NoError(test, err)
	close(finish)
	select {
	case err := <-done:
		require.NoError(test, err)
	case <-ctx.Done():
		test.Fatal(ctx.Err())
	}
}
