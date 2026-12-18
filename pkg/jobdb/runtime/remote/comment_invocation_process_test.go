package remote

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/colony-2/jobdb/pkg/internal/commentinvocation"
	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/celltest"
	"github.com/colony-2/jobdb/pkg/jobdb/runtime/sqlite"
	"github.com/stretchr/testify/require"
)

const commentProcessDB = "JOBDB_TEST_COMMENTS_PROCESS_DB"
const commentProcessRole = "JOBDB_TEST_COMMENTS_PROCESS_ROLE"
const commentWorkerProxy = "JOBDB_TEST_COMMENTS_WORKER_PROXY"

func TestCommentInvocationWorkerProcessHelper(test *testing.T) {
	baseURL := os.Getenv(commentWorkerProxy)
	if baseURL == "" {
		return
	}
	var access jobdb.CommentTaskAccess
	require.NoError(test, json.NewDecoder(os.Stdin).Decode(&access))
	worker, err := New(baseURL, nil)
	require.NoError(test, err)
	bound, closeBinding, err := worker.OpenCommentInvocationV2(context.Background(), access, nil)
	require.NoError(test, err)
	defer closeBinding()
	require.NoError(test, json.NewEncoder(os.Stdout).Encode(commentinvocation.ID(bound)))
	_, err = io.Copy(io.Discard, os.Stdin)
	require.NoError(test, err)
}

func TestCommentReplicaProcessHelper(t *testing.T) {
	database := os.Getenv(commentProcessDB)
	if database == "" {
		return
	}
	ctx := celltest.Context(context.Background())
	backend, err := sqlite.NewFromConfig(ctx, sqlite.Config{DBPath: database, Projects: celltest.UnrestrictedProjects{}})
	require.NoError(t, err)
	opts := ServerOptions{LeaseTokenSigningKey: bytes.Repeat([]byte{0x87}, 32), LeaseTokenAudience: "comments-replica-test"}
	var handler http.Handler
	if os.Getenv(commentProcessRole) == "isolated" {
		handler, err = NewDelegationServerWithOptions(backend, opts)
	} else {
		handler, err = NewServerWithOptions(backend, opts)
	}
	require.NoError(t, err)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	require.NoError(t, json.NewEncoder(os.Stdout).Encode("http://"+listener.Addr().String()))
	require.NoError(t, http.Serve(listener, celltest.Handler(handler)))
}

func startCommentReplica(t *testing.T, ctx context.Context, database, role string) (*Runtime, func()) {
	t.Helper()
	binary, err := os.Executable()
	require.NoError(t, err)
	child := exec.CommandContext(ctx, binary, "-test.run=^TestCommentReplicaProcessHelper$")
	child.Env = append(os.Environ(), commentProcessDB+"="+database, commentProcessRole+"="+role)
	output, err := child.StdoutPipe()
	require.NoError(t, err)
	diagnostics, err := os.Create(filepath.Join(t.TempDir(), "server.log"))
	require.NoError(t, err)
	defer diagnostics.Close()
	child.Stderr = diagnostics
	require.NoError(t, child.Start())
	var once sync.Once
	stop := func() { once.Do(func() { _ = child.Process.Kill(); _ = child.Wait() }) }
	t.Cleanup(stop)
	var baseURL string
	if err := json.NewDecoder(output).Decode(&baseURL); err != nil {
		stop()
		data, _ := os.ReadFile(diagnostics.Name())
		t.Fatalf("%s server PID %d did not start: %v\n%s", role, child.Process.Pid, err, data)
	}
	t.Logf("started %s server PID %d", role, child.Process.Pid)
	client, err := New(baseURL, nil)
	require.NoError(t, err)
	return client, stop
}

func TestCommentsV2SplitIngressAcrossProcesses(t *testing.T) {
	ctx, cancel := context.WithTimeout(celltest.Context(context.Background()), 30*time.Second)
	defer cancel()
	database := filepath.Join(t.TempDir(), "replicas.sqlite")
	owner, stopOwner := startCommentReplica(t, ctx, database, "owner")
	replica, _ := startCommentReplica(t, ctx, database, "owner-replica")
	isolated, _ := startCommentReplica(t, ctx, database, "isolated")
	key := submitCommentJob(t, ctx, owner)
	startupPost, err := owner.PostCommentV2(ctx, jobdb.PostCommentV2Request{
		JobKey: key, RetryKey: "startup", Audience: jobdb.CommentInformTask,
		ArtifactUploads: []jobdb.ArtifactUpload{commentTestFile("payload.txt", "startup bytes")},
	})
	require.NoError(t, err)
	private, err := owner.PostCommentV2(ctx, jobdb.PostCommentV2Request{
		JobKey: key, RetryKey: "private", ArtifactUploads: []jobdb.ArtifactUpload{commentTestFile("payload.txt", "private bytes")},
	})
	require.NoError(t, err)
	lease, err := owner.GetJobLease(ctx, jobdb.GetJobLeaseRequest{JobKey: key, WorkerID: "worker", Routes: []jobdb.Route{{JobType: "comment-job"}}, LeaseDuration: time.Minute})
	require.NoError(t, err)
	require.NotNil(t, lease)
	ownerTask := jobdb.CommentTaskAccess{JobKey: key, LeaseID: lease.LeaseID(), LeaseToken: leaseTransportToken(lease)}
	bind := func() (context.Context, func() error, jobdb.CommentTaskAccess) {
		t.Helper()
		bound, closeBinding, err := owner.OpenCommentInvocationV2(ctx, ownerTask, nil)
		require.NoError(t, err)
		grant, err := owner.CreateDelegation(bound, lease, jobdb.CreateDelegationRequest{Permissions: jobdb.DelegationPermissions{
			ReadComments: true, Read: &jobdb.DelegationChapters{Ordinals: []int64{0}},
		}})
		require.NoError(t, err)
		task := ownerTask
		task.LeaseToken = leaseTransportToken(grant)
		return bound, closeBinding, task
	}
	bound, closeBinding, task := bind()
	defer closeBinding()
	ownerRead := jobdb.CommentReadV2{JobKey: key, Task: &ownerTask}
	read := jobdb.CommentReadV2{JobKey: key, Task: &task}
	snapshot, err := isolated.CommentStartupV2(ctx, task)
	require.NoError(t, err)
	otherSnapshot, err := replica.CommentStartupV2(bound, ownerTask)
	require.NoError(t, err)
	require.Equal(t, snapshot, otherSnapshot)
	page, err := isolated.ListStartupCommentsV2(ctx, task, snapshot, 0, 100)
	require.NoError(t, err)
	require.Equal(t, []jobdb.CommentV2{startupPost}, page.Comments)
	livePost, err := replica.PostCommentV2(ctx, jobdb.PostCommentV2Request{JobKey: key, RetryKey: "live", Audience: jobdb.CommentInformTask})
	require.NoError(t, err)
	live, err := isolated.ListCommentsV2(ctx, jobdb.ListCommentsV2Request{CommentReadV2: read, After: snapshot.Through})
	require.NoError(t, err)
	require.Equal(t, []jobdb.CommentV2{livePost}, live.Comments)
	get := jobdb.GetCommentV2Request{CommentReadV2: read, ID: startupPost.ID}
	item, err := isolated.GetCommentV2(ctx, get)
	require.NoError(t, err)
	require.Equal(t, startupPost, item)
	require.Equal(t, "startup bytes", commentTestRead(t, ctx, isolated, read, startupPost.ID, "payload.txt"))
	_, err = isolated.GetCommentV2(ctx, jobdb.GetCommentV2Request{CommentReadV2: read, ID: private.ID})
	require.ErrorIs(t, err, jobdb.ErrCommentNotFound)
	_, err = replica.commentRequest(bound, http.MethodPatch, read, "/invocation", nil, nil)
	require.ErrorIs(t, err, jobdb.ErrLeasePermissionDenied, "delegated reads cannot renew their own binding")
	_, err = replica.commentRequest(ctx, http.MethodPatch, ownerRead, "/invocation", nil, nil)
	require.ErrorIs(t, err, jobdb.ErrLeasePermissionDenied, "a parent token alone cannot renew a binding")

	reply, err := replica.commentRequest(bound, http.MethodDelete, ownerRead, "/invocation", nil, nil)
	require.NoError(t, err)
	require.NoError(t, reply.Body.Close())
	_, err = owner.commentRequest(bound, http.MethodPatch, ownerRead, "/invocation", nil, nil)
	require.ErrorIs(t, err, jobdb.ErrLeasePermissionDenied, "a late renewal on another replica cannot revive a revoked binding")
	_, err = owner.CommentStartupV2(bound, ownerTask)
	require.ErrorIs(t, err, jobdb.ErrLeasePermissionDenied)
	_, err = replica.CommentStartupV2(bound, ownerTask)
	require.ErrorIs(t, err, jobdb.ErrLeasePermissionDenied)
	_, err = isolated.CommentStartupV2(ctx, task)
	require.ErrorIs(t, err, jobdb.ErrLeasePermissionDenied)
	_, err = isolated.ListStartupCommentsV2(ctx, task, snapshot, 0, 100)
	require.ErrorIs(t, err, jobdb.ErrLeasePermissionDenied)
	_, err = isolated.ListCommentsV2(ctx, jobdb.ListCommentsV2Request{CommentReadV2: read})
	require.ErrorIs(t, err, jobdb.ErrLeasePermissionDenied)
	_, err = isolated.GetCommentV2(ctx, get)
	require.ErrorIs(t, err, jobdb.ErrLeasePermissionDenied)
	_, err = isolated.OpenCommentArtifactV2(ctx, jobdb.OpenCommentArtifactV2Request{GetCommentV2Request: get, Name: "payload.txt"})
	require.ErrorIs(t, err, jobdb.ErrLeasePermissionDenied)
	_, err = isolated.GetChapter(ctx, jobdb.ChapterRef{JobKey: key, LeaseID: task.LeaseID, LeaseToken: task.LeaseToken, Ordinal: 0})
	require.NoError(t, err, "parent and its numbered read grant remain live")
	history := jobdb.CommentReadV2{JobKey: key}
	require.Equal(t, "startup bytes", commentTestRead(t, ctx, replica, history, startupPost.ID, "payload.txt"))
	require.Equal(t, "private bytes", commentTestRead(t, ctx, replica, history, private.ID, "payload.txt"))

	_, cleanupAbandoned, abandoned := bind()
	defer cleanupAbandoned()
	_, err = isolated.CommentStartupV2(ctx, abandoned)
	require.NoError(t, err)
	stopOwner()
	require.Eventually(t, func() bool {
		_, err := isolated.CommentStartupV2(ctx, abandoned)
		return errors.Is(err, jobdb.ErrLeasePermissionDenied)
	}, commentInvocationTTL+2*time.Second, 50*time.Millisecond, "an owner process killed without cleanup must not leave authority until parent expiry")
	_, err = isolated.GetChapter(ctx, jobdb.ChapterRef{JobKey: key, LeaseID: abandoned.LeaseID, LeaseToken: abandoned.LeaseToken, Ordinal: 0})
	require.NoError(t, err)
}

func TestCommentsV2AbandonedWorkerAcrossProcesses(test *testing.T) {
	ctx, cancel := context.WithTimeout(celltest.Context(context.Background()), 40*time.Second)
	defer cancel()
	database := filepath.Join(test.TempDir(), "worker-loss.sqlite")
	owner, _ := startCommentReplica(test, ctx, database, "owner")
	replica, _ := startCommentReplica(test, ctx, database, "owner-replica")
	isolated, _ := startCommentReplica(test, ctx, database, "isolated")
	key := submitCommentJob(test, ctx, owner)
	startupPost, err := owner.PostCommentV2(ctx, jobdb.PostCommentV2Request{JobKey: key, RetryKey: "startup", Audience: jobdb.CommentInformTask,
		ArtifactUploads: []jobdb.ArtifactUpload{commentTestFile("payload.txt", "startup bytes")}})
	require.NoError(test, err)
	private, err := owner.PostCommentV2(ctx, jobdb.PostCommentV2Request{JobKey: key, RetryKey: "private",
		ArtifactUploads: []jobdb.ArtifactUpload{commentTestFile("payload.txt", "private bytes")}})
	require.NoError(test, err)
	lease, err := owner.GetJobLease(ctx, jobdb.GetJobLeaseRequest{JobKey: key, WorkerID: "worker", Routes: []jobdb.Route{{JobType: "comment-job"}}, LeaseDuration: time.Minute})
	require.NoError(test, err)
	require.NotNil(test, lease)
	access := jobdb.CommentTaskAccess{JobKey: key, LeaseID: lease.LeaseID(), LeaseToken: leaseTransportToken(lease)}

	var mu sync.Mutex
	var lastRenewal time.Time
	var stopped bool
	registered := make(chan time.Time, 1)
	release := make(chan struct{})
	upstream := &http.Client{Transport: http.DefaultTransport.(*http.Transport).Clone()}
	defer upstream.CloseIdleConnections()
	proxy := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, req *http.Request) {
		target := owner.raw.Server
		if req.Method == http.MethodPatch {
			mu.Lock()
			defer mu.Unlock()
			if stopped {
				writer.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			target = replica.raw.Server
		}
		forward, stop := context.WithTimeout(context.WithoutCancel(req.Context()), 45*time.Second)
		defer stop()
		upstreamRequest, err := http.NewRequestWithContext(forward, req.Method, strings.TrimRight(target, "/")+req.URL.RequestURI(), nil)
		if err != nil {
			test.Error(err)
			writer.WriteHeader(http.StatusBadGateway)
			return
		}
		upstreamRequest.Header = req.Header.Clone()
		reply, err := upstream.Do(upstreamRequest)
		if err != nil {
			test.Error(err)
			writer.WriteHeader(http.StatusBadGateway)
			return
		}
		defer reply.Body.Close()
		if reply.StatusCode == http.StatusOK && req.Method == http.MethodPatch {
			sent, err := strconv.ParseInt(req.Header.Get(commentInvocationSentAtHeader), 10, 64)
			if err != nil {
				test.Error(err)
			} else {
				lastRenewal = time.Unix(0, sent)
			}
		}
		writer.Header().Set(commentInvocationHeader, reply.Header.Get(commentInvocationHeader))
		writer.Header().Set("Content-Length", "0")
		writer.WriteHeader(reply.StatusCode)
		if reply.StatusCode == http.StatusOK && req.Method == http.MethodPost {
			registered <- time.Now()
			_ = http.NewResponseController(writer).Flush()
			<-release
		}
	}))
	defer proxy.Close()
	defer close(release)

	binary, err := os.Executable()
	require.NoError(test, err)
	worker := exec.CommandContext(ctx, binary, "-test.run=^TestCommentInvocationWorkerProcessHelper$")
	worker.Env = append(os.Environ(), commentWorkerProxy+"="+proxy.URL)
	stdin, err := worker.StdinPipe()
	require.NoError(test, err)
	stdout, err := worker.StdoutPipe()
	require.NoError(test, err)
	worker.Stderr = os.Stderr
	require.NoError(test, worker.Start())
	var stopOnce sync.Once
	stopWorker := func() { stopOnce.Do(func() { _ = worker.Process.Kill(); _ = worker.Wait() }) }
	defer stopWorker()
	require.NoError(test, json.NewEncoder(stdin).Encode(access))
	var id string
	output := bufio.NewReader(stdout)
	line, err := output.ReadBytes('\n')
	require.NoError(test, err, "%s", line)
	if err := json.Unmarshal(line, &id); err != nil {
		rest, _ := io.ReadAll(output)
		test.Fatalf("comment worker did not register: %v\n%s%s", err, line, rest)
	}
	registeredAt := <-registered
	test.Logf("worker PID %d registered through a proxy pinned upstream to the owner; renewals go to the other owner replica", worker.Process.Pid)
	bound := commentinvocation.Bind(ctx, id)
	grant, err := owner.CreateDelegation(bound, lease, jobdb.CreateDelegationRequest{Permissions: jobdb.DelegationPermissions{
		ReadComments: true, Read: &jobdb.DelegationChapters{Ordinals: []int64{0}},
	}})
	require.NoError(test, err)
	delegated := access
	delegated.LeaseToken = leaseTransportToken(grant)

	snapshot, err := isolated.CommentStartupV2(ctx, delegated)
	require.NoError(test, err)
	livePost, err := replica.PostCommentV2(ctx, jobdb.PostCommentV2Request{JobKey: key, RetryKey: "live", Audience: jobdb.CommentInformTask})
	require.NoError(test, err)
	targets := []struct {
		client *Runtime
		ctx    context.Context
		task   jobdb.CommentTaskAccess
	}{{owner, bound, access}, {replica, bound, access}, {isolated, ctx, delegated}}
	require.Eventually(test, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return time.Since(registeredAt) >= commentInvocationTTL && lastRenewal.After(registeredAt)
	}, 2*commentInvocationTTL, 25*time.Millisecond)
	for _, target := range targets {
		got, err := target.client.CommentStartupV2(target.ctx, target.task)
		require.NoError(test, err, "worker renewal must keep authority live past registration expiry")
		require.Greater(test, got.Through, snapshot.Through)
		page, err := target.client.ListStartupCommentsV2(target.ctx, target.task, snapshot, 0, 100)
		require.NoError(test, err)
		require.Equal(test, []jobdb.CommentV2{startupPost}, page.Comments)
		read := jobdb.CommentReadV2{JobKey: key, Task: &target.task}
		live, err := target.client.ListCommentsV2(target.ctx, jobdb.ListCommentsV2Request{CommentReadV2: read, After: snapshot.Through})
		require.NoError(test, err)
		require.Equal(test, []jobdb.CommentV2{livePost}, live.Comments)
		item, err := target.client.GetCommentV2(target.ctx, jobdb.GetCommentV2Request{CommentReadV2: read, ID: startupPost.ID})
		require.NoError(test, err)
		require.Equal(test, startupPost, item)
		require.Equal(test, "startup bytes", commentTestRead(test, target.ctx, target.client, read, startupPost.ID, "payload.txt"))
	}

	stopWorker()
	mu.Lock()
	stopped = true
	sentAt := lastRenewal
	mu.Unlock()
	test.Logf("worker killed without DELETE; checking all replica routes at last renewal + %s without closing the upstream registration request", commentInvocationTTL)
	timer := time.NewTimer(time.Until(sentAt.Add(commentInvocationTTL)))
	defer timer.Stop()
	select {
	case <-timer.C:
	case <-ctx.Done():
		test.Fatal(ctx.Err())
	}
	route := commentPath(jobdb.CommentReadV2{JobKey: key, Task: &access}) + "/invocation"
	replayed, err := http.NewRequestWithContext(ctx, http.MethodPatch, strings.TrimRight(replica.raw.Server, "/")+route, nil)
	require.NoError(test, err)
	replayed.Header.Set("X-JobDB-Lease-Token", access.LeaseToken)
	replayed.Header.Set(commentInvocationHeader, id)
	replayed.Header.Set(commentInvocationSentAtHeader, strconv.FormatInt(sentAt.UnixNano(), 10))
	reply, err := upstream.Do(replayed)
	require.NoError(test, err)
	require.NoError(test, reply.Body.Close())
	require.Equal(test, http.StatusForbidden, reply.StatusCode, "replaying the last authenticated renewal cannot extend its deadline")
	for _, target := range targets {
		_, err := target.client.CommentStartupV2(target.ctx, target.task)
		require.ErrorIs(test, err, jobdb.ErrLeasePermissionDenied)
		_, err = target.client.ListStartupCommentsV2(target.ctx, target.task, snapshot, 0, 100)
		require.ErrorIs(test, err, jobdb.ErrLeasePermissionDenied)
		read := jobdb.CommentReadV2{JobKey: key, Task: &target.task}
		_, err = target.client.ListCommentsV2(target.ctx, jobdb.ListCommentsV2Request{CommentReadV2: read})
		require.ErrorIs(test, err, jobdb.ErrLeasePermissionDenied)
		get := jobdb.GetCommentV2Request{CommentReadV2: read, ID: startupPost.ID}
		_, err = target.client.GetCommentV2(target.ctx, get)
		require.ErrorIs(test, err, jobdb.ErrLeasePermissionDenied)
		_, err = target.client.OpenCommentArtifactV2(target.ctx, jobdb.OpenCommentArtifactV2Request{GetCommentV2Request: get, Name: "payload.txt"})
		require.ErrorIs(test, err, jobdb.ErrLeasePermissionDenied)
		_, err = target.client.GetChapter(target.ctx, jobdb.ChapterRef{JobKey: key, LeaseID: target.task.LeaseID, LeaseToken: target.task.LeaseToken, Ordinal: 0})
		require.NoError(test, err, "parent lease and numbered read still work")
	}
	for _, client := range []*Runtime{owner, replica} {
		history := jobdb.CommentReadV2{JobKey: key}
		require.Equal(test, "startup bytes", commentTestRead(test, ctx, client, history, startupPost.ID, "payload.txt"))
		require.Equal(test, "private bytes", commentTestRead(test, ctx, client, history, private.ID, "payload.txt"))
	}
}
