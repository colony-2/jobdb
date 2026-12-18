package workflow_test

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/celltest"
	"github.com/colony-2/jobdb/pkg/jobdb/runtime/remote"
	wf "github.com/colony-2/jobdb/pkg/workflow"
	"github.com/stretchr/testify/require"
)

type commentPageTransport struct {
	http.RoundTripper
	secondPage chan struct{}
	proceed    chan struct{}
}

func (transport commentPageTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	if strings.HasSuffix(request.URL.Path, "/comments/startup/comments") && request.URL.Query().Get("after") == "100" {
		if request.URL.Query().Get("through") != "101" {
			return nil, fmt.Errorf("second startup page did not retain its frontier")
		}
		select {
		case transport.secondPage <- struct{}{}:
		case <-request.Context().Done():
			return nil, request.Context().Err()
		}
		select {
		case <-transport.proceed:
		case <-request.Context().Done():
			return nil, request.Context().Err()
		}
	}
	return transport.RoundTripper.RoundTrip(request)
}

func TestCommentsV2SDKPostBetweenHTTPStartupPages(t *testing.T) {
	backend := alternateRuntime(t, "sqlite")
	server := httptest.NewServer(celltest.Handler(remote.NewServer(backend)))
	t.Cleanup(server.Close)
	client := *server.Client()
	transport := commentPageTransport{RoundTripper: client.Transport, secondPage: make(chan struct{}), proceed: make(chan struct{})}
	client.Transport = transport
	runtime, err := remote.New(server.URL, &client)
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(celltest.Context(context.Background()), 15*time.Second)
	defer cancel()
	worker := wf.ExecutionWorker{JobType: "comment-pages", Execute: func(exec wf.ExecutionContext, input jobdb.JobData) (jobdb.JobData, error) {
		return exec.DoTask(invocation("paginated"), func(context.Context) (jobdb.TaskData, error) { return input, nil })
	}}
	key := submitExecutionTest(t, runtime, worker)
	var expected []jobdb.CommentV2
	for index := 0; index < 101; index++ {
		post, err := runtime.PostCommentV2(ctx, jobdb.PostCommentV2Request{JobKey: key, RetryKey: fmt.Sprint(index), Audience: jobdb.CommentInformTask})
		require.NoError(t, err)
		expected = append(expected, post)
	}
	startup := make(chan *wf.TaskCommentSubscriptionV2, 1)
	live := make(chan jobdb.CommentV2, 1)
	task := executionTestTask{"echo", func(tc wf.TaskContext, input jobdb.TaskData) (jobdb.TaskData, error) {
		subscription, err := tc.StartCommentsV2(ctx)
		if err != nil {
			return nil, err
		}
		startup <- subscription
		got := make(chan struct{})
		stop, err := subscription.Listen(ctx, func(_ context.Context, comment jobdb.CommentV2) error {
			live <- comment
			close(got)
			return context.Canceled
		})
		if err != nil {
			return nil, err
		}
		defer stop()
		select {
		case <-got:
			return input, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}}
	run, err := wf.GetJobForRun(ctx, runtime, wf.GetJobForRunRequest{JobKey: key, JobWorker: worker, TaskWorkers: []wf.TaskWorker{task}, WorkerID: "paging-worker", LeaseDuration: time.Minute})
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
	case <-transport.secondPage:
	case err := <-done:
		t.Fatalf("job ended before page boundary: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	chapters, err := runtime.ListChapters(ctx, jobdb.ListChaptersRequest{JobKey: key})
	require.NoError(t, err)
	post, err := runtime.PostCommentV2(ctx, jobdb.PostCommentV2Request{JobKey: key, Anchor: chapters[len(chapters)-1].Ordinal, RetryKey: "between-pages", Audience: jobdb.CommentInformTask})
	require.NoError(t, err)
	close(transport.proceed)
	select {
	case snapshot := <-startup:
		require.EqualValues(t, 101, snapshot.Snapshot.Through)
		require.Equal(t, expected, snapshot.Startup)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	select {
	case delivered := <-live:
		require.Equal(t, post, delivered)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	require.NoError(t, <-done)
}
