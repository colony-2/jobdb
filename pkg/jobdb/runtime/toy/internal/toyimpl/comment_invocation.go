package toyimpl

import (
	"context"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb"
	runtimecore "github.com/colony-2/jobdb/pkg/jobdb/runtime/core"
)

var _ runtimecore.InterludeInvocationStore = (*Runtime)(nil)

func (r *Runtime) UpdateInterludeInvocation(ctx context.Context, binding runtimecore.InterludeInvocationBinding, action runtimecore.InterludeInvocationAction, expiry time.Time) error {
	record := r.engine.getJobRecord(binding.JobKey)
	if record == nil {
		if action == runtimecore.RevokeInterludeInvocation {
			return nil
		}
		return jobdb.ErrExecutionLeaseLost
	}
	record.mu.Lock()
	defer record.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if action == runtimecore.RevokeInterludeInvocation {
		delete(record.commentInvocations, binding)
		return nil
	}
	if binding.WorkerID == "" || binding.Namespace == "" || binding.ID == "" {
		return jobdb.ErrInvalidInterlude
	}
	now := r.now()
	if !expiry.After(now) {
		return jobdb.ErrLeasePermissionDenied
	}
	if !record.leased || record.leaseID != binding.LeaseID || record.leaseWorkerID != binding.WorkerID || !record.leaseExpiresAt.After(now) || record.cancelled || record.archived != nil {
		return jobdb.ErrExecutionLeaseLost
	}
	switch action {
	case runtimecore.RegisterInterludeInvocation:
		if _, exists := record.commentInvocations[binding]; exists {
			return jobdb.ErrLeasePermissionDenied
		}
		for active, expires := range record.commentInvocations {
			if !expires.After(now) {
				delete(record.commentInvocations, active)
			}
		}
		if record.commentInvocations == nil {
			record.commentInvocations = make(map[runtimecore.InterludeInvocationBinding]time.Time)
		}
	case runtimecore.RefreshInterludeInvocation:
		previous := record.commentInvocations[binding]
		if !previous.After(now) {
			return jobdb.ErrLeasePermissionDenied
		}
		if !expiry.After(previous) {
			return nil
		}
	default:
		return jobdb.ErrInvalidInterlude
	}
	record.commentInvocations[binding] = expiry
	return nil
}

func (r *Runtime) ValidateInterludeInvocation(ctx context.Context, binding runtimecore.InterludeInvocationBinding) error {
	record := r.engine.getJobRecord(binding.JobKey)
	if record == nil {
		return jobdb.ErrLeasePermissionDenied
	}
	record.mu.Lock()
	defer record.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if !record.commentInvocations[binding].After(r.now()) {
		return jobdb.ErrLeasePermissionDenied
	}
	return nil
}
