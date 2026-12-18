package remote

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/colony-2/jobdb/pkg/internal/commentinvocation"
	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/celltest"
	"github.com/colony-2/jobdb/pkg/jobdb/runtime/toy"
	"github.com/stretchr/testify/require"
)

func TestCommentsV2CloseFencesUnacknowledgedReplacement(test *testing.T) {
	ctx, cancel := context.WithTimeout(celltest.Context(context.Background()), 20*time.Second)
	defer cancel()
	backend := toy.New(toy.WithProjects(celltest.UnrestrictedProjects{}))
	handler := celltest.Handler(NewServer(backend))
	type receipt struct {
		id     string
		sentAt time.Time
	}
	committed := make(chan receipt, 1)
	var registrations atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if request.Method == http.MethodPost && strings.HasSuffix(request.URL.Path, "/comments/invocation") && registrations.Add(1) == 2 {
			reply := httptest.NewRecorder()
			handler.ServeHTTP(reply, request)
			sentNS, err := strconv.ParseInt(request.Header.Get(commentInvocationSentAtHeader), 10, 64)
			if err != nil || reply.Code != http.StatusOK {
				test.Errorf("replacement registration did not commit: HTTP %d, timestamp parse: %v", reply.Code, err)
				writer.WriteHeader(http.StatusBadGateway)
				return
			}
			committed <- receipt{id: reply.Header().Get(commentInvocationHeader), sentAt: time.Unix(0, sentNS)}
			<-request.Context().Done()
			return
		}
		handler.ServeHTTP(writer, request)
	}))
	defer server.Close()
	client, err := New(server.URL, server.Client())
	require.NoError(test, err)
	key := submitCommentJob(test, ctx, client)
	post, err := client.PostCommentV2(ctx, jobdb.PostCommentV2Request{JobKey: key, RetryKey: "visible", Audience: jobdb.CommentInformTask})
	require.NoError(test, err)
	lease, err := client.GetJobLease(ctx, jobdb.GetJobLeaseRequest{JobKey: key, WorkerID: "worker", Routes: []jobdb.Route{{JobType: "comment-job"}}, LeaseDuration: time.Minute})
	require.NoError(test, err)
	require.NotNil(test, lease)
	access := jobdb.CommentTaskAccess{JobKey: key, LeaseID: lease.LeaseID(), LeaseToken: leaseTransportToken(lease)}
	read := jobdb.CommentReadV2{JobKey: key, Task: &access}
	bound, closeBinding, err := client.OpenCommentInvocationV2(ctx, access, nil)
	require.NoError(test, err)
	defer closeBinding()
	oldID := commentinvocation.ID(bound)
	reply, err := client.commentRequest(commentinvocation.Bind(ctx, oldID), http.MethodDelete, read, "/invocation", nil, nil)
	require.NoError(test, err)
	require.NoError(test, reply.Body.Close())
	var replacement receipt
	select {
	case replacement = <-committed:
	case <-ctx.Done():
		test.Fatal(ctx.Err())
	}
	require.NotEqual(test, oldID, replacement.id)
	look := jobdb.GetCommentV2Request{CommentReadV2: read, ID: post.ID}
	unacknowledged := commentinvocation.Bind(ctx, replacement.id)
	got, err := client.GetCommentV2(unacknowledged, look)
	require.NoError(test, err, "the replacement exists in storage while its receipt is withheld")
	require.Equal(test, post, got)
	require.Empty(test, commentinvocation.ID(bound), "the binding must not be published before receipt")
	require.NoError(test, closeBinding(), "close must wait out a replacement whose ID was never acknowledged")
	_, err = client.GetCommentV2(unacknowledged, look)
	require.ErrorIs(test, err, jobdb.ErrLeasePermissionDenied)
	_, err = client.registerCommentInvocation(ctx, read, replacement.sentAt)
	require.ErrorIs(test, err, jobdb.ErrLeasePermissionDenied, "delayed registration cannot create authority after the drain deadline")
	_, err = client.GetChapter(ctx, jobdb.ChapterRef{JobKey: key, LeaseID: access.LeaseID, LeaseToken: access.LeaseToken, Ordinal: 0})
	require.NoError(test, err, "the parent lease remains live")
}
