package runtimecore

import (
	"context"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb"
)

type InterludeInvocationBinding struct {
	JobKey                           jobdb.JobKey
	LeaseID, WorkerID, Namespace, ID string
}

type InterludeInvocationAction uint8

const (
	RegisterInterludeInvocation InterludeInvocationAction = iota + 1
	RefreshInterludeInvocation
	RevokeInterludeInvocation
)

// InterludeInvocationStore is the authoritative, uncached HTTP invocation state.
// All ingresses must use the same store. Register and refresh fence the exact
// live lease. The time argument is an absolute expiry, not a duration from
// commit. Refresh must never shorten a binding or recreate one that is absent
// or expired. Revoke ignores the time argument and is idempotent; after it
// commits, later validations must deny access.
type InterludeInvocationStore interface {
	UpdateInterludeInvocation(context.Context, InterludeInvocationBinding, InterludeInvocationAction, time.Time) error
	ValidateInterludeInvocation(context.Context, InterludeInvocationBinding) error
}
