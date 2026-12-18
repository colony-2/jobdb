package remote

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"net/http"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/colony-2/jobdb/pkg/internal/commentinvocation"
	"github.com/colony-2/jobdb/pkg/jobdb"
	runtimecore "github.com/colony-2/jobdb/pkg/jobdb/runtime/core"
	"github.com/google/uuid"
)

const commentInvocationHeader = "X-JobDB-Comment-Invocation"
const commentInvocationSentAtHeader = "X-JobDB-Comment-Invocation-Sent-At-Ns"

const (
	commentInvocationTTL     = 5 * time.Second
	commentInvocationRefresh = time.Second
	commentInvocationSkew    = time.Second
)

func validCommentInvocationID(id string) bool {
	parsed, err := uuid.Parse(id)
	return err == nil && parsed.Version() == 4 && parsed.String() == id
}

func (s *proxyServer) commentInvocationBinding(claims leaseTokenClaims, id string) runtimecore.CommentInvocationBinding {
	namespace := sha256.Sum256(s.tokens.grantKey())
	return runtimecore.CommentInvocationBinding{
		JobKey:  jobdb.JobKey{TenantId: claims.TenantID, JobId: claims.JobID},
		LeaseID: claims.LeaseID, WorkerID: claims.WorkerID, Namespace: hex.EncodeToString(namespace[:]), ID: id,
	}
}

func (s *proxyServer) checkCommentInvocation(ctx context.Context, claims leaseTokenClaims, id string) error {
	if !validCommentInvocationID(id) {
		return jobdb.ErrLeasePermissionDenied
	}
	store, ok := s.runtime.(runtimecore.CommentInvocationStore)
	if !ok {
		return jobdb.ErrCommentsUnsupported
	}
	return store.ValidateCommentInvocationV2(ctx, s.commentInvocationBinding(claims, id))
}

func commentInvocationExpiry(request *http.Request, now time.Time) (time.Time, error) {
	values := request.Header.Values(commentInvocationSentAtHeader)
	if len(values) != 1 {
		return time.Time{}, jobdb.ErrLeasePermissionDenied
	}
	sentNS, err := strconv.ParseInt(values[0], 10, 64)
	if err != nil {
		return time.Time{}, jobdb.ErrLeasePermissionDenied
	}
	sent := time.Unix(0, sentNS)
	expires := sent.Add(commentInvocationTTL)
	if !expires.After(now) || sent.After(now.Add(commentInvocationSkew)) {
		return time.Time{}, jobdb.ErrLeasePermissionDenied
	}
	if maximum := now.Add(commentInvocationTTL); expires.After(maximum) {
		return maximum, nil
	}
	return expires, nil
}

func (s *proxyServer) serveCommentInvocation(writer http.ResponseWriter, request *http.Request, claims leaseTokenClaims) {
	store, ok := s.runtime.(runtimecore.CommentInvocationStore)
	if !ok {
		writeCommentError(writer, jobdb.ErrCommentsUnsupported)
		return
	}
	var expiry time.Time
	if request.Method == http.MethodPost || request.Method == http.MethodPatch {
		var err error
		expiry, err = commentInvocationExpiry(request, time.Now())
		if err != nil {
			writeCommentError(writer, err)
			return
		}
	}
	switch request.Method {
	case http.MethodPost:
		if _, ok := s.runtime.(jobdb.CommentsV2); !ok {
			writeCommentError(writer, jobdb.ErrCommentsUnsupported)
			return
		}
		if _, err := s.parentValidity(request.Context(), claims); err != nil {
			writeCommentError(writer, err)
			return
		}
		id := uuid.NewString()
		binding := s.commentInvocationBinding(claims, id)
		if err := store.UpdateCommentInvocationV2(request.Context(), binding, runtimecore.RegisterCommentInvocation, expiry); err != nil {
			writeCommentError(writer, err)
			return
		}
		writer.Header().Set(commentInvocationHeader, id)
		writer.WriteHeader(http.StatusOK)
	case http.MethodPatch, http.MethodDelete:
		id := request.Header.Get(commentInvocationHeader)
		if len(request.Header.Values(commentInvocationHeader)) != 1 || !validCommentInvocationID(id) {
			writeCommentError(writer, jobdb.ErrLeasePermissionDenied)
			return
		}
		action := runtimecore.RevokeCommentInvocation
		if request.Method == http.MethodPatch {
			action = runtimecore.RefreshCommentInvocation
		}
		if err := store.UpdateCommentInvocationV2(request.Context(), s.commentInvocationBinding(claims, id), action, expiry); err != nil {
			writeCommentError(writer, err)
			return
		}
		writer.WriteHeader(http.StatusOK)
	default:
		writeCommentError(writer, jobdb.ErrLeasePermissionDenied)
	}
}

// OpenCommentInvocationV2 binds owner comment calls and new comment delegations
// to this invocation. The returned context follows replacement bindings; grants
// already issued remain tied to their issuing ID. Close waits for acknowledged
// revocation or expiry and reports a failure to revoke any known binding.
// If the initial registration might have committed without a receipt, Open
// waits for its possible authority to expire before returning the error, even
// if ctx has been canceled.
// currentToken, if non-nil, supplies the latest owner token for the same lease
// on renew, recovery, and close. It must be safe to call from the renewal goroutine.
func (r *Runtime) OpenCommentInvocationV2(ctx context.Context, task jobdb.CommentTaskAccess, currentToken func() string) (context.Context, func() error, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	sentAt := time.Now()
	possibleUntil := sentAt.Add(commentInvocationTTL)
	id, err := r.registerCommentInvocation(ctx, jobdb.CommentReadV2{JobKey: task.JobKey, Task: &task}, sentAt)
	if err != nil {
		waitForCommentInvocationExpiry(possibleUntil)
		return nil, nil, err
	}
	read := func() jobdb.CommentReadV2 {
		access := task
		if currentToken != nil {
			access.LeaseToken = currentToken()
		}
		return jobdb.CommentReadV2{JobKey: task.JobKey, Task: &access}
	}
	var current atomic.Value
	current.Store(id)
	bound := commentinvocation.BindSource(ctx, func() string { return current.Load().(string) })
	worker, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	var closeErr error
	go func() {
		defer close(done)
		closeErr = r.runCommentInvocation(worker, read, id, possibleUntil, func(replacement string) { current.Store(replacement) })
	}()
	closeInvocation := func() error {
		cancel()
		<-done
		return closeErr
	}
	return bound, closeInvocation, nil
}

func (runtime *Runtime) registerCommentInvocation(ctx context.Context, read jobdb.CommentReadV2, sentAt time.Time) (string, error) {
	path := commentPath(read) + "/invocation"
	response, err := runtime.commentRequestAt(ctx, http.MethodPost, read, path, nil, nil, sentAt)
	if err != nil {
		return "", err
	}
	response.Body.Close()
	id := response.Header.Get(commentInvocationHeader)
	if !validCommentInvocationID(id) {
		return "", jobdb.ErrLeasePermissionDenied
	}
	return id, nil
}

func (runtime *Runtime) runCommentInvocation(ctx context.Context, read func() jobdb.CommentReadV2, id string, possibleUntil time.Time, publish func(string)) error {
	call := func(ctx context.Context, method string, sentAt time.Time) error {
		requestCtx, cancel := context.WithTimeout(commentinvocation.Bind(ctx, id), commentInvocationRefresh)
		defer cancel()
		access := read()
		reply, err := runtime.commentRequestAt(requestCtx, method, access, commentPath(access)+"/invocation", nil, nil, sentAt)
		if err == nil {
			reply.Body.Close()
		}
		return err
	}
	ticker := time.NewTicker(commentInvocationRefresh)
	defer ticker.Stop()
	retiring := false
renew:
	for {
		select {
		case <-ctx.Done():
			break renew
		case <-ticker.C:
		}
		if ctx.Err() != nil {
			break
		}
		if id != "" {
			if !retiring {
				sentAt := time.Now()
				if err := call(ctx, http.MethodPatch, sentAt); errors.Is(err, jobdb.ErrLeasePermissionDenied) {
					retiring = true
				} else {
					possibleUntil = sentAt.Add(commentInvocationTTL)
				}
			}
			if !retiring || call(ctx, http.MethodDelete, time.Time{}) != nil {
				continue
			}
			id = ""
			publish("")
			possibleUntil = time.Time{}
		}
		if ctx.Err() != nil || time.Now().Before(commentInvocationDrainDeadline(possibleUntil)) {
			continue
		}
		attempt, cancel := context.WithTimeout(ctx, commentInvocationRefresh)
		sentAt := time.Now()
		possibleUntil = sentAt.Add(commentInvocationTTL)
		replacement, err := runtime.registerCommentInvocation(attempt, read(), sentAt)
		cancel()
		if err != nil {
			continue
		}
		id, retiring = replacement, false
		publish(id)
	}
	var err error
	if id != "" {
		err = call(context.WithoutCancel(ctx), http.MethodDelete, time.Time{})
		if err == nil {
			return nil
		}
	}
	waitForCommentInvocationExpiry(possibleUntil)
	return err
}

func waitForCommentInvocationExpiry(possibleUntil time.Time) {
	if remaining := time.Until(commentInvocationDrainDeadline(possibleUntil)); remaining > 0 {
		time.Sleep(remaining)
	}
}

func commentInvocationDrainDeadline(possibleUntil time.Time) time.Time {
	if possibleUntil.IsZero() {
		return possibleUntil
	}
	return possibleUntil.Add(commentInvocationSkew)
}
