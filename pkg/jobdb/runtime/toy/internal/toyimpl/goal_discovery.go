package toyimpl

import (
	"context"
	"slices"
	"sort"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/internal/waitstate"
)

func (r *Runtime) ListDependencyWaits(ctx context.Context, req jobdb.ListDependencyWaitsRequest) (jobdb.ListDependencyWaitsResponse, error) {
	out := jobdb.ListDependencyWaitsResponse{Waits: []jobdb.DependencyWaitInfo{}}
	if err := req.Validate(); err != nil {
		return out, err
	}
	if err := waitstate.AuthorizeQuery(ctx, req); err != nil {
		return out, err
	}
	if ctx != nil && ctx.Err() != nil {
		return out, ctx.Err()
	}
	size := jobdb.DiscoveryPageSize(req.PageSize)
	filter := req
	filter.PageToken = ""
	filter.PageSize = 0
	scope, err := jobdb.DiscoveryPageScope(filter)
	if err != nil {
		return out, err
	}
	after, err := jobdb.DecodeDiscoveryPage(req.PageToken, scope, 2)
	if err != nil {
		return out, err
	}
	r.engine.mu.Lock()
	defer r.engine.mu.Unlock()
	e := r.engine
	e.initGoalsLocked()
	engine := waitstate.Engine{Store: e.goalStoreLocked(), Now: r.now()}
	for key := range e.goalWaits {
		if key.JobKey.TenantId != req.TenantId || req.ConsumerJobID != "" && key.JobKey.JobId != req.ConsumerJobID {
			continue
		}
		if key.JobKey.JobId < after[0] || key.JobKey.JobId == after[0] && key.WaitID <= after[1] {
			continue
		}
		if req.ConsumerJobID == "" && jobdb.AuthorizeDependencyRead(ctx, key.JobKey) != nil {
			continue
		}
		w, err := e.goalStoreLocked().Wait(key)
		if err != nil {
			return out, err
		}
		w, err = engine.Evaluate(w)
		if err != nil {
			return out, err
		}
		if req.Target != nil {
			pending := false
			for _, d := range w.Dependencies {
				if d.Target == *req.Target && d.State == jobdb.DependencyPending {
					pending = true
				}
			}
			if w.State != jobdb.DependencyPending || !pending {
				continue
			}
		}
		if len(req.States) > 0 && !slices.Contains(req.States, w.State) {
			continue
		}
		out.Waits = append(out.Waits, waitstate.ProjectReadable(ctx, w))
	}
	sort.Slice(out.Waits, func(i, j int) bool {
		a, b := out.Waits[i], out.Waits[j]
		if a.JobKey.JobId != b.JobKey.JobId {
			return a.JobKey.JobId < b.JobKey.JobId
		}
		return a.WaitID < b.WaitID
	})
	if len(out.Waits) > size {
		out.Waits = out.Waits[:size]
		last := out.Waits[size-1]
		out.NextPageToken = jobdb.EncodeDiscoveryPage(scope, last.JobKey.JobId, last.WaitID)
	}
	return out, nil
}
func (e *ToyEngine) blockingWaitLocked(ctx context.Context, key jobdb.JobKey, rec *jobRecord, now time.Time) (*jobdb.DependencyWaitInfo, error) {
	if rec.dependencyWaitID == "" || rec.archived != nil || rec.cancelled {
		return nil, nil
	}
	e.initGoalsLocked()
	w, err := e.goalStoreLocked().Wait(jobdb.DependencyWaitKey{JobKey: key, WaitID: rec.dependencyWaitID})
	if err != nil {
		return nil, err
	}
	w, err = (waitstate.Engine{Store: e.goalStoreLocked(), Now: now}).Evaluate(w)
	if err != nil {
		return nil, err
	}
	if w.State != jobdb.DependencyPending {
		return nil, nil
	}
	out := waitstate.ProjectReadable(ctx, w)
	return &out, nil
}

// The list projection reads only persisted wait state; explanations belong to detail.
func (e *ToyEngine) blockingWaitSummaryLocked(key jobdb.JobKey, rec *jobRecord, now time.Time) (*jobdb.DependencyWaitSummary, error) {
	if rec.dependencyWaitID == "" || rec.archived != nil || rec.cancelled {
		return nil, nil
	}
	e.initGoalsLocked()
	w, err := e.goalStoreLocked().Wait(jobdb.DependencyWaitKey{JobKey: key, WaitID: rec.dependencyWaitID})
	if err != nil {
		return nil, err
	}
	if w.State != jobdb.DependencyPending || (w.Deadline != nil && !now.Before(*w.Deadline)) {
		return nil, nil
	}
	out := &jobdb.DependencyWaitSummary{WaitID: w.WaitID}
	if w.Deadline != nil {
		d := *w.Deadline
		out.Deadline = &d
	}
	return out, nil
}
