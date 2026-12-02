package toyimpl

import (
	"context"
	"fmt"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/internal/goalstate"
	"github.com/colony-2/jobdb/pkg/jobdb/internal/waitstate"
)

type preparedGoalJob struct {
	Request goalstate.Preparation
}

type restartRequestKey struct{ tenant, id string }

func (e *ToyEngine) initGoalsLocked() {
	if e.goalWaits == nil {
		e.goalWaits = map[jobdb.DependencyWaitKey]waitstate.Record{}
		e.preparedGoals = map[jobdb.JobKey]preparedGoalJob{}
		e.goalRequests = map[restartRequestKey]jobdb.JobKey{}
	}
}
func (r *Runtime) PrepareJob(ctx context.Context, req goalstate.Preparation) (goalstate.Prepared, error) {
	if req.SelectedGoalID != "" {
		return goalstate.Prepared{}, jobdb.ErrPrimaryGoalSelectionUnsupported
	}
	if req.ShareGoal {
		return goalstate.Prepared{}, jobdb.ErrJobGoalSemanticsUnsupported
	}
	if err := jobdb.ValidateDependencies(req.Dependencies); err != nil {
		return goalstate.Prepared{}, err
	}
	if projectErr := jobdb.RequireProjectWrite(ctx, r.projects, req.Key.TenantId); projectErr != nil {
		var projectZero0 goalstate.Prepared
		return projectZero0, projectErr
	}

	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return goalstate.Prepared{}, err
		}
	}
	r.engine.mu.Lock()
	defer r.engine.mu.Unlock()
	e := r.engine
	e.initGoalsLocked()
	if req.RequestID != "" {
		if key, ok := e.goalRequests[restartRequestKey{tenant: req.Key.TenantId, id: req.RequestID}]; ok {
			if req.Key.JobId != "" && req.Key != key {
				return goalstate.Prepared{}, jobdb.NewExistingJobMismatchError("destination differs")
			}
			req.Key = key
		}
	}
	target, err := e.prepareCellLocked(ctx, req)
	if err != nil {
		return goalstate.Prepared{}, err
	}
	req.Target = target
	key := req.Key
	requestKey := restartRequestKey{tenant: key.TenantId, id: req.RequestID}
	if old, ok := e.preparedGoals[key]; ok {
		if old.Request.Target.CellRepo != target.CellRepo || old.Request.Target.CellID != target.CellID {
			return goalstate.Prepared{}, jobdb.NewExistingJobMismatchError("cell differs")
		}
		if old.Request.Descriptor != req.Descriptor || old.Request.RequestID != req.RequestID {
			return goalstate.Prepared{}, goalstate.PreparationMismatch(old.Request.Descriptor, req.Descriptor)
		}
		return goalstate.Prepared{Target: target, Key: key, Published: e.jobRecords[key] != nil}, nil
	}
	if key.JobId == "" {
		var err error
		key, err = e.idGenerator(key.TenantId)
		if err != nil {
			return goalstate.Prepared{}, err
		}
	}
	if err := key.Validate(); err != nil {
		return goalstate.Prepared{}, err
	}
	req.Key = key
	e.preparedGoals[key] = preparedGoalJob{Request: req}
	if req.RequestID != "" {
		e.goalRequests[requestKey] = key
	}
	return goalstate.Prepared{Target: target, Key: key}, nil
}

// publishGoalLocked is called with the new job provisionally inserted. It
// commits staged waiter state only after all validations succeed. The provisional
// origin is removed by the caller on error, together with the unpublished job.
func (e *ToyEngine) publishGoalLocked(ctx context.Context, key jobdb.JobKey, record *jobRecord) error {
	e.initGoalsLocked()
	p, ok := e.preparedGoals[key]
	if !ok {
		return jobdb.ErrInvalidCell
	}
	target, cells, err := e.publishCellLocked(ctx, key)
	if err != nil {
		return err
	}
	record.cell = target
	state := e.goalStoreLocked().Clone()
	record.key = key
	if p.Request.PriorJobID != "" {
		record.restartSource = jobdb.JobKey{TenantId: key.TenantId, JobId: p.Request.PriorJobID}
	}
	engine := waitstate.Engine{Store: state, Now: time.Now().UTC()}
	if len(p.Request.Dependencies) > 0 {
		if _, err := engine.Register(key, jobdb.DependencyWait{WaitID: "submission", Dependencies: p.Request.Dependencies}, true); err != nil {
			return err
		}
		record.dependencyWaitID = "submission"
	}
	intent, err := goalstate.HandoffFromDescriptor(p.Request.Descriptor)
	if err != nil {
		return err
	}
	if intent.PreviousJobID != "" {
		if _, err = goalstate.ValidateHandoffTarget(key, intent.PreviousJobID); err != nil {
			return err
		}
		if e.handoffs == nil {
			e.handoffs = make(map[jobdb.JobKey]goalstate.HandoffReceipt)
		}
		e.handoffs[key] = goalstate.HandoffReceipt{Key: key, Intent: intent}
	}
	state.commit()
	e.cells[key.TenantId] = cells
	return nil
}
func (r *Runtime) GetDependencyWait(ctx context.Context, key jobdb.DependencyWaitKey) (jobdb.DependencyWaitInfo, error) {
	if err := jobdb.AuthorizeDependencyRead(ctx, key.JobKey); err != nil {
		return jobdb.DependencyWaitInfo{}, err
	}
	r.engine.mu.Lock()
	defer r.engine.mu.Unlock()
	e := r.engine
	e.initGoalsLocked()
	if e.jobRecords[key.JobKey] == nil {
		return jobdb.DependencyWaitInfo{}, jobdb.ErrJobNotFound
	}
	w, err := e.goalStoreLocked().Wait(key)
	if err != nil {
		return jobdb.DependencyWaitInfo{}, err
	}
	w, err = (waitstate.Engine{Store: e.goalStoreLocked(), Now: r.now()}).Evaluate(w)
	return waitstate.ProjectReadable(ctx, w), err
}
func (e *ToyEngine) dependencyReadyLocked(record *jobRecord, now time.Time) (bool, error) {
	if record.dependencyWaitID == "" {
		return true, nil
	}
	e.initGoalsLocked()
	w, err := e.goalStoreLocked().Wait(jobdb.DependencyWaitKey{JobKey: record.key, WaitID: record.dependencyWaitID})
	if err != nil {
		return false, fmt.Errorf("wait for job %s: %w", record.key, err)
	}
	return w.State != jobdb.DependencyPending || (w.Deadline != nil && !now.Before(*w.Deadline)), nil
}

func (r *Runtime) DiscardJobPreparation(ctx context.Context, key jobdb.JobKey) error {
	if projectErr := jobdb.RequireProjectWrite(ctx, r.projects, key.TenantId); projectErr != nil {
		return projectErr
	}

	r.engine.mu.Lock()
	defer r.engine.mu.Unlock()
	e := r.engine
	if e.jobRecords[key] != nil {
		return nil
	}
	p, ok := e.preparedGoals[key]
	if ok {
		delete(e.preparedGoals, key)
		if p.Request.RequestID != "" {
			delete(e.goalRequests, restartRequestKey{tenant: key.TenantId, id: p.Request.RequestID})
		}
	}
	return nil
}
