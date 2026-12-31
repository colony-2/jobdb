package remote

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"strconv"
	"time"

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
