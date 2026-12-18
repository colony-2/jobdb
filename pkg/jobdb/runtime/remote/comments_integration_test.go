package remote

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/celltest"
	"github.com/colony-2/jobdb/pkg/jobdb/runtime/sqlite"
	"github.com/colony-2/jobdb/pkg/jobdb/runtime/toy"
	"github.com/stretchr/testify/require"
)

func TestCommentsV2RuntimeContract(t *testing.T) {
	for _, backend := range []string{"toy", "sqlite", "http"} {
		t.Run(backend, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(celltest.Context(context.Background()), 10*time.Second)
			defer cancel()
			var runtime jobdb.WorkflowRuntime
			if backend == "toy" {
				runtime = toy.New(toy.WithProjects(celltest.UnrestrictedProjects{}))
			} else {
				store, err := sqlite.NewFromConfig(ctx, sqlite.Config{DBPath: filepath.Join(t.TempDir(), "comments.sqlite"), Projects: celltest.UnrestrictedProjects{}})
				require.NoError(t, err)
				t.Cleanup(func() { require.NoError(t, store.Close(context.Background())) })
				runtime = store
			}
			if backend == "http" {
				server := httptest.NewServer(celltest.Handler(NewServer(runtime)))
				t.Cleanup(server.Close)
				client, err := New(server.URL, server.Client())
				require.NoError(t, err)
				runtime = client
			}
			comments := runtime.(jobdb.CommentsV2)
			key := submitCommentJob(t, ctx, runtime)
			initial, err := runtime.ListChapters(ctx, jobdb.ListChaptersRequest{JobKey: key})
			require.NoError(t, err)
			require.Len(t, initial, 1)
			privateRequest := jobdb.PostCommentV2Request{JobKey: key, RetryKey: "private", Payload: []byte("history only"), ArtifactUploads: []jobdb.ArtifactUpload{commentTestFile("same.txt", "private bytes")}}
			private, err := comments.PostCommentV2(ctx, privateRequest)
			require.NoError(t, err)
			require.Equal(t, jobdb.CommentHumanOnly, private.Audience)
			olderRequest := jobdb.PostCommentV2Request{JobKey: key, RetryKey: "old", Audience: jobdb.CommentInformTask, Payload: []byte{0, 255}, ArtifactUploads: []jobdb.ArtifactUpload{commentTestFile("same.txt", "task bytes"), commentTestFile("nested/empty.txt", "")}}
			older, err := comments.PostCommentV2(ctx, olderRequest)
			require.NoError(t, err)
			require.Equal(t, private.Sequence+1, older.Sequence)
			legacy, err := runtime.ListChapters(ctx, jobdb.ListChaptersRequest{JobKey: key})
			require.NoError(t, err)
			require.Equal(t, initial, legacy)
			lease, err := runtime.GetJobLease(ctx, jobdb.GetJobLeaseRequest{JobKey: key, WorkerID: "worker", Routes: []jobdb.Route{{JobType: "comment-job"}}, LeaseDuration: time.Minute})
			require.NoError(t, err)
			require.NotNil(t, lease)
			access := jobdb.CommentTaskAccess{JobKey: key, LeaseID: lease.LeaseID(), WorkerID: "worker", LeaseToken: leaseTransportToken(lease)}
			if client, ok := runtime.(*Runtime); ok {
				bound, closeBinding, err := client.OpenCommentInvocationV2(ctx, access, nil)
				require.NoError(t, err)
				defer closeBinding()
				ctx = bound
			}
			read := jobdb.CommentReadV2{JobKey: key, Task: &access}
			_, err = comments.GetCommentV2(ctx, jobdb.GetCommentV2Request{CommentReadV2: read, ID: private.ID})
			require.ErrorIs(t, err, jobdb.ErrCommentNotFound)
			_, err = comments.OpenCommentArtifactV2(ctx, jobdb.OpenCommentArtifactV2Request{GetCommentV2Request: jobdb.GetCommentV2Request{CommentReadV2: read, ID: private.ID}, Name: "same.txt"})
			require.ErrorIs(t, err, jobdb.ErrCommentNotFound)
			require.Equal(t, "task bytes", commentTestRead(t, ctx, comments, read, older.ID, "same.txt"))
			require.Empty(t, commentTestRead(t, ctx, comments, read, older.ID, "nested/empty.txt"))
			beforeResult, err := comments.CommentStartupV2(ctx, access)
			require.NoError(t, err)
			require.Nil(t, beforeResult.LastResultOrdinal)
			require.Equal(t, older.Sequence, beforeResult.Through)
			mixed, err := comments.ListMixedChaptersV2(ctx, jobdb.ListMixedChaptersV2Request{JobKey: key, Limit: 1})
			require.NoError(t, err)
			require.NotNil(t, mixed.Items[0].Chapter)
			require.NotNil(t, mixed.Next)
			putCommentTestChapter(t, ctx, runtime, lease, 1, jobdb.TaskAttemptOutcomeChapter{Outcome: jobdb.ApplicationOutputOutcome{Output: jobdb.ApplicationOutputBytes{Data: []byte(`1`)}}})
			stale := jobdb.PostCommentV2Request{JobKey: key, RetryKey: "retry-stale", Audience: jobdb.CommentInformTask, ArtifactUploads: []jobdb.ArtifactUpload{commentTestFile("same.txt", "new bytes")}}
			_, err = comments.PostCommentV2(ctx, stale)
			require.ErrorIs(t, err, jobdb.ErrCommentStaleAnchor)
			stale.Anchor = 1
			afterResult, err := comments.PostCommentV2(ctx, stale)
			require.NoError(t, err)
			require.Equal(t, older.Sequence+1, afterResult.Sequence)
			pinned, err := comments.ListStartupCommentsV2(ctx, access, beforeResult, 0, 1)
			require.NoError(t, err)
			require.Equal(t, []jobdb.CommentV2{older}, pinned.Comments)
			mixedContinuation, err := comments.ListMixedChaptersV2(ctx, jobdb.ListMixedChaptersV2Request{JobKey: key, Snapshot: &mixed.Snapshot, After: mixed.Next})
			require.NoError(t, err)
			require.Len(t, mixedContinuation.Items, 2)
			require.Equal(t, private.ID, mixedContinuation.Items[0].Interlude.ID)
			require.Equal(t, older.ID, mixedContinuation.Items[1].Interlude.ID)
			startup, err := comments.CommentStartupV2(ctx, access)
			require.NoError(t, err)
			require.EqualValues(t, 1, *startup.LastResultOrdinal)
			page, err := comments.ListStartupCommentsV2(ctx, access, startup, 0, 1)
			require.NoError(t, err)
			require.Equal(t, []jobdb.CommentV2{afterResult}, page.Comments)
			// A recorded failure and a parallel result qualify by commit order;
			// the start/attempt without a result does not move the boundary.
			retryable := true
			putCommentExecutionRecord(t, ctx, runtime, lease, 2, jobdb.ExecutionRecord{Kind: "result", ID: `/branch:"b"#1/task:"echo"#1/attempt:1`, ErrorKind: "AppError", Error: json.RawMessage(`{"message":"retry"}`), Retryable: &retryable})
			postFailure, err := comments.PostCommentV2(ctx, jobdb.PostCommentV2Request{JobKey: key, Anchor: 2, RetryKey: "post-failure", Audience: jobdb.CommentInformTask})
			require.NoError(t, err)
			putCommentExecutionRecord(t, ctx, runtime, lease, 3, jobdb.ExecutionRecord{Kind: "attempt", ID: "branch-b/attempt:2", Attempt: 2})
			failureSnapshot, err := comments.CommentStartupV2(ctx, access)
			require.NoError(t, err)
			require.EqualValues(t, 2, *failureSnapshot.LastResultOrdinal)
			page, err = comments.ListStartupCommentsV2(ctx, access, failureSnapshot, 0, 1)
			require.NoError(t, err)
			require.Equal(t, []jobdb.CommentV2{postFailure}, page.Comments)
			putCommentExecutionRecord(t, ctx, runtime, lease, 4, jobdb.ExecutionRecord{Kind: "result", ID: `/branch:"a"#1/task:"echo"#1/attempt:1`, Output: &jobdb.ExecutionSnapshot{Data: json.RawMessage(`null`)}})
			newSnapshot, err := comments.CommentStartupV2(ctx, access)
			require.NoError(t, err)
			require.EqualValues(t, 4, *newSnapshot.LastResultOrdinal)
			page, err = comments.ListStartupCommentsV2(ctx, access, newSnapshot, 0, 1)
			require.NoError(t, err)
			require.Empty(t, page.Comments)
			page, err = comments.ListCommentsV2(ctx, jobdb.ListCommentsV2Request{CommentReadV2: read, After: beforeResult.Through})
			require.NoError(t, err)
			require.Equal(t, []jobdb.CommentV2{afterResult, postFailure}, page.Comments)
			manual, err := comments.GetCommentV2(ctx, jobdb.GetCommentV2Request{CommentReadV2: read, ID: older.ID})
			require.NoError(t, err)
			require.Equal(t, older, manual)
			require.NoError(t, lease.Reschedule(ctx, jobdb.RescheduleExecutionRequest{NextRoute: jobdb.Route{JobType: "comment-job"}, WaitUntil: timePointer(time.Now().Add(time.Hour))}))
			_, err = comments.CommentStartupV2(ctx, access)
			require.ErrorIs(t, err, jobdb.ErrExecutionLeaseLost)
			waitingRequest := jobdb.PostCommentV2Request{JobKey: key, Anchor: 4, RetryKey: "waiting"}
			waiting, err := comments.PostCommentV2(ctx, waitingRequest)
			require.NoError(t, err)
			require.NoError(t, runtime.CancelJob(ctx, jobdb.CancelJobRequest{JobKey: key, Reason: "stop without new chapter"}))
			_, err = comments.PostCommentV2(ctx, jobdb.PostCommentV2Request{JobKey: key, Anchor: 4, RetryKey: "terminal", ArtifactUploads: []jobdb.ArtifactUpload{commentTestFile("same.txt", "must not persist")}})
			require.ErrorIs(t, err, jobdb.ErrCommentJobTerminal)
			prior, err := comments.PostCommentV2(ctx, olderRequest)
			require.NoError(t, err)
			require.Equal(t, older, prior)
			olderRequest.Audience = jobdb.CommentHumanOnly
			_, err = comments.PostCommentV2(ctx, olderRequest)
			require.ErrorIs(t, err, jobdb.ErrCommentRetryConflict)
			history := jobdb.CommentReadV2{JobKey: key}
			require.Equal(t, "private bytes", commentTestRead(t, ctx, comments, history, private.ID, "same.txt"))
			require.Equal(t, "task bytes", commentTestRead(t, ctx, comments, history, older.ID, "same.txt"))
			page, err = comments.ListCommentsV2(ctx, jobdb.ListCommentsV2Request{CommentReadV2: history})
			require.NoError(t, err)
			require.Equal(t, waiting.Sequence, page.Through)
			require.Len(t, page.Comments, 5)
			legacy, err = runtime.ListChapters(ctx, jobdb.ListChaptersRequest{JobKey: key})
			require.NoError(t, err)
			require.Len(t, legacy, 5)
		})
	}
}

func timePointer(value time.Time) *time.Time { return &value }

func submitCommentJob(t *testing.T, ctx context.Context, runtime jobdb.WorkflowRuntime) jobdb.JobKey {
	t.Helper()
	handle, err := celltest.Submit(runtime, ctx, jobdb.SubmitJobRequest{Job: jobdb.SubmitJob{Cell: "test", CellRepo: "example.test/test", TenantId: "comment-tenant", JobType: "comment-job", Data: jobdb.NewTaskDataOrPanic(1)}})
	require.NoError(t, err)
	return handle.JobKey
}

func leaseTransportToken(lease jobdb.ExecutionLease) string {
	if signed, ok := lease.(interface{ LeaseToken() string }); ok {
		return signed.LeaseToken()
	}
	return ""
}

func putCommentExecutionRecord(t *testing.T, ctx context.Context, runtime jobdb.WorkflowRuntime, lease jobdb.ExecutionLease, ordinal int64, record jobdb.ExecutionRecord) {
	t.Helper()
	record.Version = jobdb.ExecutionPatternVersion
	raw, err := json.Marshal(record)
	require.NoError(t, err)
	putCommentTestChapter(t, ctx, runtime, lease, ordinal, jobdb.ExecutionChapter{Record: raw})
}

func putCommentTestChapter(t *testing.T, ctx context.Context, runtime jobdb.WorkflowRuntime, lease jobdb.ExecutionLease, ordinal int64, body jobdb.ChapterBody) {
	t.Helper()
	taskType := "task"
	if _, ok := body.(jobdb.ExecutionChapter); ok {
		taskType = "__execution__"
	}
	require.NoError(t, runtime.PutChapter(ctx, jobdb.PutChapterRequest{LeaseID: lease.LeaseID(), LeaseToken: leaseTransportToken(lease), Ref: jobdb.ChapterRef{JobKey: lease.Job().JobKey, Ordinal: ordinal}, Chapter: jobdb.Chapter{Ordinal: ordinal, TaskType: taskType, CreatedAt: time.Now().UTC(), Body: body}}))
}

func commentTestFile(name, content string) jobdb.ArtifactUpload {
	return jobdb.ArtifactUpload{Name: name, Size: int64(len(content)), Open: func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewBufferString(content)), nil }}
}

func commentTestRead(t *testing.T, ctx context.Context, comments jobdb.CommentsV2, read jobdb.CommentReadV2, id, name string) string {
	t.Helper()
	artifact, err := comments.OpenCommentArtifactV2(ctx, jobdb.OpenCommentArtifactV2Request{GetCommentV2Request: jobdb.GetCommentV2Request{CommentReadV2: read, ID: id}, Name: name})
	require.NoError(t, err)
	reader, err := artifact.Open()
	require.NoError(t, err)
	defer reader.Close()
	raw, err := io.ReadAll(reader)
	require.NoError(t, err)
	return string(raw)
}

func TestCommentsV2HTTPAuthority(t *testing.T) {
	ctx := celltest.Context(context.Background())
	backend := toy.New(toy.WithProjects(celltest.UnrestrictedProjects{}))
	key := submitCommentJob(t, ctx, backend)
	opts := ServerOptions{LeaseTokenSigningKey: bytes.Repeat([]byte("a"), 32)}
	handler, err := NewServerWithOptions(backend, opts)
	require.NoError(t, err)
	isolatedHandler, err := NewDelegationServerWithOptions(backend, opts)
	require.NoError(t, err)
	isolated := httptest.NewServer(celltest.Handler(isolatedHandler))
	defer isolated.Close()
	server := httptest.NewServer(celltest.Handler(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		if request.Header.Get("X-Test-Policy") == "deny" {
			ctx := jobdb.WithJobReadAuthorizer(request.Context(), func(context.Context, jobdb.JobKey) error { return jobdb.ErrCellForbidden })
			ctx = jobdb.WithCommentWriteAuthorizer(ctx, func(context.Context, jobdb.JobKey) (string, error) { return "", jobdb.ErrCellForbidden })
			request = request.WithContext(ctx)
		}
		handler.ServeHTTP(w, request)
	})))
	defer server.Close()
	client, err := New(server.URL, server.Client())
	require.NoError(t, err)
	post, err := client.PostCommentV2(ctx, jobdb.PostCommentV2Request{JobKey: key, RetryKey: "visible", Audience: jobdb.CommentInformTask, ArtifactUploads: []jobdb.ArtifactUpload{commentTestFile("file", "contents")}})
	require.NoError(t, err)
	lease, err := client.GetJobLease(ctx, jobdb.GetJobLeaseRequest{JobKey: key, WorkerID: "worker", Routes: []jobdb.Route{{JobType: "comment-job"}}, LeaseDuration: time.Minute})
	require.NoError(t, err)
	_, err = client.CreateDelegation(ctx, lease, jobdb.CreateDelegationRequest{Permissions: jobdb.DelegationPermissions{ReadComments: true}})
	require.ErrorIs(t, err, jobdb.ErrLeasePermissionDenied)
	access := jobdb.CommentTaskAccess{JobKey: key, LeaseID: lease.LeaseID(), LeaseToken: leaseTransportToken(lease)}
	bound, closeBinding, err := client.OpenCommentInvocationV2(ctx, access, nil)
	require.NoError(t, err)
	defer closeBinding()
	allowed, err := client.CreateDelegation(bound, lease, jobdb.CreateDelegationRequest{Permissions: jobdb.DelegationPermissions{ReadComments: true}})
	require.NoError(t, err)
	denied, err := client.CreateDelegation(ctx, lease, jobdb.CreateDelegationRequest{})
	require.NoError(t, err)
	_, err = client.CreateDelegation(ctx, denied, jobdb.CreateDelegationRequest{Permissions: jobdb.DelegationPermissions{ReadComments: true}})
	require.Error(t, err)
	read := jobdb.CommentReadV2{JobKey: key}
	request := func(method, path, token, policy string, status int) {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, method, server.URL+path, bytes.NewBufferString(`{"anchor":0,"retryKey":"visible","audience":"inform-task"}`))
		require.NoError(t, err)
		if token != "" {
			req.Header.Set("X-JobDB-Lease-Token", token)
		}
		req.Header.Set("X-Test-Policy", policy)
		response, err := server.Client().Do(req)
		require.NoError(t, err)
		defer response.Body.Close()
		body, err := io.ReadAll(response.Body)
		require.NoError(t, err)
		require.Equal(t, status, response.StatusCode, "%s", body)
	}
	request(http.MethodGet, commentPath(read)+"/"+post.ID, "", "deny", 403)
	request(http.MethodPost, commentPath(read), "", "deny", 403)
	request(http.MethodGet, commentPath(read), leaseTransportToken(allowed), "", 403)
	request(http.MethodGet, commentPath(read), leaseTransportToken(lease), "", 403)
	read.Task = &access
	request(http.MethodGet, commentPath(read), "", "", 403)
	request(http.MethodGet, commentPath(read), leaseTransportToken(denied), "", 403)
	request(http.MethodGet, commentPath(read), leaseTransportToken(allowed), "", 200)
	request(http.MethodGet, commentPath(read), leaseTransportToken(lease), "", 403)
	isolatedClient, err := New(isolated.URL, isolated.Client())
	require.NoError(t, err)
	delegated := access
	delegated.LeaseToken = leaseTransportToken(allowed)
	snapshot, err := isolatedClient.CommentStartupV2(ctx, delegated)
	require.NoError(t, err)
	delegatedRead := jobdb.CommentReadV2{JobKey: key, Task: &delegated}
	require.Equal(t, "contents", commentTestRead(t, ctx, isolatedClient, delegatedRead, post.ID, "file"))
	require.NoError(t, closeBinding())
	_, err = isolatedClient.CommentStartupV2(ctx, delegated)
	require.ErrorIs(t, err, jobdb.ErrLeasePermissionDenied)
	_, err = isolatedClient.ListStartupCommentsV2(ctx, delegated, snapshot, 0, 1)
	require.ErrorIs(t, err, jobdb.ErrLeasePermissionDenied)
	_, err = isolatedClient.ListCommentsV2(ctx, jobdb.ListCommentsV2Request{CommentReadV2: delegatedRead})
	require.ErrorIs(t, err, jobdb.ErrLeasePermissionDenied)
	get := jobdb.GetCommentV2Request{CommentReadV2: delegatedRead, ID: post.ID}
	_, err = isolatedClient.GetCommentV2(ctx, get)
	require.ErrorIs(t, err, jobdb.ErrLeasePermissionDenied)
	_, err = isolatedClient.OpenCommentArtifactV2(ctx, jobdb.OpenCommentArtifactV2Request{GetCommentV2Request: get, Name: "file"})
	require.ErrorIs(t, err, jobdb.ErrLeasePermissionDenied)
	_, err = client.CommentStartupV2(bound, access)
	require.ErrorIs(t, err, jobdb.ErrLeasePermissionDenied)
	require.Equal(t, "contents", commentTestRead(t, ctx, client, jobdb.CommentReadV2{JobKey: key}, post.ID, "file"))
	invocationCtx, cancelInvocation := context.WithCancel(ctx)
	defer cancelInvocation()
	next, closeNext, err := client.OpenCommentInvocationV2(invocationCtx, access, nil)
	require.NoError(t, err)
	defer closeNext()
	secondGrant, err := client.CreateDelegation(next, lease, jobdb.CreateDelegationRequest{Permissions: jobdb.DelegationPermissions{ReadComments: true}})
	require.NoError(t, err)
	_, err = isolatedClient.CommentStartupV2(ctx, delegated)
	require.ErrorIs(t, err, jobdb.ErrLeasePermissionDenied)
	delegated.LeaseToken = leaseTransportToken(secondGrant)
	_, err = isolatedClient.CommentStartupV2(ctx, delegated)
	require.NoError(t, err)
	cancelInvocation()
	require.Eventually(t, func() bool {
		_, err := isolatedClient.CommentStartupV2(ctx, delegated)
		return errors.Is(err, jobdb.ErrLeasePermissionDenied)
	}, time.Second, 10*time.Millisecond, "client invocation cancellation must attempt revocation")
	read.JobKey.JobId = "wrong-job"
	request(http.MethodGet, commentPath(read), leaseTransportToken(lease), "", 409)
}
