package runtimecore

import (
	"context"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/internal/goalstate"
)

type HandoffReceipt = goalstate.HandoffReceipt
type HandoffIntent = goalstate.HandoffIntent

// SupersessionScheduler opts in to linked cancellation and receipt recovery.
// The publisher must persist the descriptor's intent and receipt atomically
// with the job, and compare the descriptor on replay even if supersede is absent.
// CancelJob with Superseded set must atomically recheck that both jobs are
// visible. CancelHandoff must also record the definitive outcome in that mutation.
type SupersessionScheduler interface {
	LoadHandoff(context.Context, jobdb.JobKey, string) (HandoffReceipt, error)
	VisibleJob(context.Context, jobdb.JobKey) error
	CancelHandoff(context.Context, HandoffReceipt) (jobdb.SupersedeStatus, error)
}

func (r *Runtime) handoffStore() SupersessionScheduler {
	store, _ := r.scheduler.(SupersessionScheduler)
	return store
}

func (r *Runtime) SupportsJobSupersession() bool { return r.handoffStore() != nil }

func (r *Runtime) projectSuperseded(ctx context.Context, key jobdb.JobKey, id string) string {
	if store := r.handoffStore(); store != nil {
		return goalstate.ProjectSuperseded(ctx, key, id, store.VisibleJob)
	}
	return ""
}
