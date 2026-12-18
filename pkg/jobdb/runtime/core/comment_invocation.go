package runtimecore

import (
	"context"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb"
)

type CommentInvocationBinding struct {
	JobKey                           jobdb.JobKey
	LeaseID, WorkerID, Namespace, ID string
}

type CommentInvocationAction uint8

const (
	RegisterCommentInvocation CommentInvocationAction = iota + 1
	RefreshCommentInvocation
	RevokeCommentInvocation
)

// CommentInvocationStore is the authoritative, uncached HTTP invocation state.
// All ingresses must use the same store. Register and refresh fence the exact
// live lease. The time argument is an absolute expiry, not a duration from
// commit. Refresh must never shorten a binding or recreate one that is absent
// or expired. Revoke ignores the time argument and is idempotent; after it
// commits, later validations must deny access.
type CommentInvocationStore interface {
	UpdateCommentInvocationV2(context.Context, CommentInvocationBinding, CommentInvocationAction, time.Time) error
	ValidateCommentInvocationV2(context.Context, CommentInvocationBinding) error
}
