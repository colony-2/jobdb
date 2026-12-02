package jobdb

import "context"

type SupersedeStatus string

const (
	SupersedeCancelled       SupersedeStatus = "cancelled"
	SupersedeAlreadyFinished SupersedeStatus = "already_finished"
	SupersedeCancelFailed    SupersedeStatus = "cancel_failed"
)

type SupersedeOutcome struct {
	PreviousJobID string          `json:"previousJobId"`
	Status        SupersedeStatus `json:"status"`
}

type JobCancellationAuthorizer func(context.Context, JobKey) error
type JobReadAuthorizer func(context.Context, JobKey) error
type jobCancelAuthorityKey struct{}
type jobReadAuthorityKey struct{}

// WithJobCancellationAuthorizer installs the host's trusted exact-job cancel policy.
// An ordinary submission grant or a lease does not substitute for this policy.
func WithJobCancellationAuthorizer(ctx context.Context, authorize JobCancellationAuthorizer) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, jobCancelAuthorityKey{}, authorize)
}

// WithJobReadAuthorizer installs the host's trusted exact-job read policy.
// Without it, links are omitted and handoff receipts cannot be replayed.
func WithJobReadAuthorizer(ctx context.Context, authorize JobReadAuthorizer) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, jobReadAuthorityKey{}, authorize)
}

func AuthorizeJobCancellation(ctx context.Context, key JobKey) error {
	if ctx != nil {
		if authorize, _ := ctx.Value(jobCancelAuthorityKey{}).(JobCancellationAuthorizer); authorize != nil && authorize(ctx, key) == nil {
			return nil
		}
	}
	return ErrCellForbidden
}

func AuthorizeJobRead(ctx context.Context, key JobKey) error {
	if ctx != nil {
		if authorize, _ := ctx.Value(jobReadAuthorityKey{}).(JobReadAuthorizer); authorize != nil && authorize(ctx, key) == nil {
			return nil
		}
	}
	return ErrCellForbidden
}

// AuthorizeDependencyRead applies an installed host policy to direct wait
// inspection. Without one, the host's existing ingress policy owns access.
func AuthorizeDependencyRead(ctx context.Context, key JobKey) error {
	if ctx != nil {
		if authorize, _ := ctx.Value(jobReadAuthorityKey{}).(JobReadAuthorizer); authorize != nil && authorize(ctx, key) != nil {
			return ErrCellForbidden
		}
	}
	return nil
}

type JobSupersessionCapability interface{ SupportsJobSupersession() bool }

var ErrJobSupersessionUnsupported = &CellError{"job_supersession_unsupported", 400}
