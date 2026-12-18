package toyimpl

import (
	"context"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb"
	runtimecore "github.com/colony-2/jobdb/pkg/jobdb/runtime/core"
)

var _ runtimecore.CommentInvocationStore = (*Runtime)(nil)

func (r *Runtime) UpdateCommentInvocationV2(ctx context.Context, binding runtimecore.CommentInvocationBinding, action runtimecore.CommentInvocationAction, expiry time.Time) error {
	record := r.engine.getJobRecord(binding.JobKey)
	if record == nil {
		if action == runtimecore.RevokeCommentInvocation {
			return nil
		}
		return jobdb.ErrExecutionLeaseLost
	}
	record.mu.Lock()
	defer record.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if action == runtimecore.RevokeCommentInvocation {
		delete(record.commentInvocations, binding)
		return nil
	}
	if binding.WorkerID == "" || binding.Namespace == "" || binding.ID == "" {
		return jobdb.ErrInvalidComment
	}
	now := r.now()
	if !expiry.After(now) {
		return jobdb.ErrLeasePermissionDenied
	}
	if !record.leased || record.leaseID != binding.LeaseID || record.leaseWorkerID != binding.WorkerID || !record.leaseExpiresAt.After(now) || record.cancelled || record.archived != nil {
		return jobdb.ErrExecutionLeaseLost
	}
	switch action {
	case runtimecore.RegisterCommentInvocation:
		if _, exists := record.commentInvocations[binding]; exists {
			return jobdb.ErrLeasePermissionDenied
		}
		for active, expires := range record.commentInvocations {
			if !expires.After(now) {
				delete(record.commentInvocations, active)
			}
		}
		if record.commentInvocations == nil {
			record.commentInvocations = make(map[runtimecore.CommentInvocationBinding]time.Time)
		}
	case runtimecore.RefreshCommentInvocation:
		previous := record.commentInvocations[binding]
		if !previous.After(now) {
			return jobdb.ErrLeasePermissionDenied
		}
		if !expiry.After(previous) {
			return nil
		}
	default:
		return jobdb.ErrInvalidComment
	}
	record.commentInvocations[binding] = expiry
	return nil
}

func (r *Runtime) ValidateCommentInvocationV2(ctx context.Context, binding runtimecore.CommentInvocationBinding) error {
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
