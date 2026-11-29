package toyimpl

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/internal/goalstate"
	"github.com/segmentio/ksuid"
)

type preparedGoalJob struct {
	Request goalstate.Preparation
	GoalID  string
	Receipt *jobdb.JobHandle
}

func (e *ToyEngine) initGoalsLocked() {
	if e.goalWaits == nil {
		e.goalWaits = map[jobdb.DependencyWaitKey]jobdb.DependencyWaitInfo{}
		e.preparedGoals = map[jobdb.JobKey]preparedGoalJob{}
		e.goalRequests = map[jobdb.GoalKey]jobdb.JobKey{}
	}
}
func goalJob(k jobdb.JobKey, r *jobRecord) goalstate.Job {
	kind := r.recordKind
	if kind == "" {
		kind = jobdb.JobRecordExecution
	}
	return goalstate.Job{Key: k, RecordKind: kind, GoalID: r.goalID, Terminal: r.archived != nil || r.cancelled, Success: r.archived != nil && (r.completionStatus == "success" || r.completionStatus == "succeeded"), CreatedAt: r.createdAt}
}
func (r *Runtime) PrepareJob(ctx context.Context, req goalstate.Preparation) (goalstate.Prepared, error) {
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
		if key, ok := e.goalRequests[jobdb.GoalKey{TenantId: req.Key.TenantId, GoalID: req.RequestID}]; ok {
			if req.Key.JobId != "" && req.Key != key {
				return goalstate.Prepared{}, jobdb.NewExistingJobMismatchError("destination differs")
			}
			req.Key = key
		}
	}
	if old, ok := e.preparedGoals[req.Key]; ok && old.Receipt != nil {
		if err := jobdb.AuthorizePrimaryGoalSelection(ctx, jobdb.GoalKey{TenantId: req.Key.TenantId, GoalID: old.GoalID}, old.Request.Target); err != nil {
			return goalstate.Prepared{}, err
		}
		if old.Request.Descriptor != req.Descriptor || old.Request.RequestID != req.RequestID {
			return goalstate.Prepared{}, goalstate.PreparationMismatch(old.Request.Descriptor, req.Descriptor)
		}
		if req.Cell != old.Request.Cell {
			cell, ok := e.cellsLocked(req.Key.TenantId).ByName(req.Cell)
			if !ok || cell.ID != old.Receipt.CellID {
				return goalstate.Prepared{}, jobdb.NewExistingJobMismatchError("cell differs")
			}
		}
		if req.CellRepo != "" {
			repo, err := jobdb.NormalizeCellRepo(req.CellRepo)
			if err != nil {
				return goalstate.Prepared{}, err
			}
			if repo != old.Receipt.CellRepo {
				return goalstate.Prepared{}, jobdb.NewExistingJobMismatchError("repository differs")
			}
		}
		h := *old.Receipt
		return goalstate.Prepared{Key: req.Key, Target: old.Request.Target, GoalID: old.GoalID, Published: true, Receipt: &h}, nil
	}
	target, err := e.prepareCellLocked(ctx, req)
	if err != nil {
		return goalstate.Prepared{}, err
	}
	req.Target = target
	key := req.Key
	requestKey := jobdb.GoalKey{TenantId: key.TenantId, GoalID: req.RequestID}
	if req.RequestID != "" {
		if prior, ok := e.goalRequests[requestKey]; ok {
			if key.JobId != "" && key != prior {
				return goalstate.Prepared{}, jobdb.NewExistingJobMismatchError("destination differs")
			}
			key = prior
		}
	}
	if old, ok := e.preparedGoals[key]; ok {
		if old.Request.Target.CellRepo != target.CellRepo || old.Request.Target.CellID != target.CellID {
			return goalstate.Prepared{}, jobdb.NewExistingJobMismatchError("cell differs")
		}
		if old.Request.Descriptor != req.Descriptor || old.Request.RequestID != req.RequestID {
			return goalstate.Prepared{}, goalstate.PreparationMismatch(old.Request.Descriptor, req.Descriptor)
		}
		if req.SelectedGoalID != "" {
			g, err := e.goalStoreLocked().Goal(jobdb.GoalKey{TenantId: key.TenantId, GoalID: req.SelectedGoalID})
			if err != nil {
				return goalstate.Prepared{}, err
			}
			if err = goalstate.ValidateSelectedGoal(ctx, req, target, g); err != nil {
				return goalstate.Prepared{}, err
			}
		}
		return goalstate.Prepared{Target: target, Key: key, GoalID: old.GoalID, Published: e.jobRecords[key] != nil}, nil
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
	goalID := ksuid.New().String()
	if req.SelectedGoalID != "" {
		goalID = req.SelectedGoalID
		g, err := e.goalStoreLocked().Goal(jobdb.GoalKey{TenantId: key.TenantId, GoalID: goalID})
		if err != nil {
			return goalstate.Prepared{}, err
		}
		if err = goalstate.ValidateSelectedGoal(ctx, req, target, g); err != nil {
			return goalstate.Prepared{}, err
		}
	}
	if req.ShareGoal {
		source := e.jobRecords[jobdb.JobKey{TenantId: key.TenantId, JobId: req.PriorJobID}]
		if source == nil {
			return goalstate.Prepared{}, jobdb.ErrJobNotFound
		}
		goalID = source.goalID
		g, err := e.goalStoreLocked().Goal(jobdb.GoalKey{TenantId: key.TenantId, GoalID: goalID})
		if err != nil {
			return goalstate.Prepared{}, err
		}
		if g.State != jobdb.GoalOpen {
			return goalstate.Prepared{}, jobdb.ErrGoalConflict
		}
	}
	req.Key = key
	e.preparedGoals[key] = preparedGoalJob{Request: req, GoalID: goalID}
	if req.RequestID != "" {
		e.goalRequests[requestKey] = key
	}
	return goalstate.Prepared{Target: target, Key: key, GoalID: goalID}, nil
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
	gk := jobdb.GoalKey{TenantId: key.TenantId, GoalID: p.GoalID}
	record.goalID = p.GoalID
	record.key = key
	if p.Request.ShareGoal || p.Request.SelectedGoalID != "" {
		g, err := state.Goal(gk)
		if err != nil {
			return err
		}
		if err := goalstate.ValidateSelectedGoal(ctx, p.Request, target, g); err != nil {
			return err
		}
		if err := state.checkAdmission(gk, key); err != nil {
			return err
		}
	} else {
		if _, err := state.Goal(gk); !errors.Is(err, jobdb.ErrGoalNotFound) {
			if err != nil {
				return err
			}
			return jobdb.ErrGoalConflict
		}
		record.goalOrigin = true
	}
	engine := goalstate.Engine{Store: state, Now: time.Now().UTC()}
	if len(p.Request.Dependencies) > 0 {
		if _, err := engine.Register(key, jobdb.DependencyWait{WaitID: "submission", Dependencies: p.Request.Dependencies}, true); err != nil {
			return err
		}
		record.dependencyWaitID = "submission"
	}
	if err := engine.CheckCycle(key.TenantId, jobdb.DependencyTarget{GoalID: p.GoalID}); err != nil {
		return err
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
	if p.Request.SelectedGoalID != "" {
		h := target.Handle(key, p.GoalID)
		p.Receipt = &h
		p.Request.Target = target
		e.preparedGoals[key] = p
	}
	state.commit()
	e.cells[key.TenantId] = cells
	return nil
}
func (r *Runtime) GetGoal(ctx context.Context, k jobdb.GoalKey) (jobdb.GoalInfo, error) {
	if err := k.Validate(); err != nil {
		return jobdb.GoalInfo{}, err
	}
	r.engine.mu.Lock()
	defer r.engine.mu.Unlock()
	r.engine.initGoalsLocked()
	return r.engine.goalStoreLocked().Goal(k)
}
func (r *Runtime) FailGoal(ctx context.Context, req jobdb.FailGoalRequest) (jobdb.GoalInfo, error) {
	if err := req.Validate(); err != nil {
		return jobdb.GoalInfo{}, err
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return jobdb.GoalInfo{}, err
	}
	if err := jobdb.RequireProjectWrite(ctx, r.projects, req.GoalKey.TenantId); err != nil {
		return jobdb.GoalInfo{}, err
	}
	r.engine.mu.Lock()
	defer r.engine.mu.Unlock()
	r.engine.initGoalsLocked()
	tx := &toyFailureTransaction{toyGoalStore: r.engine.goalStoreLocked().Clone()}
	out, err := (goalstate.Engine{Store: tx, Now: time.Now().UTC()}).FailWithRecord(req)
	if err != nil {
		return jobdb.GoalInfo{}, err
	}
	if err := ctx.Err(); err != nil {
		return jobdb.GoalInfo{}, err
	}
	// No fallible operation follows publication. Readers share this mutex, so
	// the retained job, closure and settled waits become visible together.
	tx.commit()
	return out, nil
}
func (r *Runtime) GetDependencyWait(ctx context.Context, key jobdb.DependencyWaitKey) (jobdb.DependencyWaitInfo, error) {
	r.engine.mu.Lock()
	defer r.engine.mu.Unlock()
	e := r.engine
	e.initGoalsLocked()
	if e.jobRecords[key.JobKey] == nil {
		return jobdb.DependencyWaitInfo{}, jobdb.ErrJobNotFound
	}
	w, err := e.goalStoreLocked().Wait(key)
	if err != nil {
		return w, err
	}
	return (goalstate.Engine{Store: e.goalStoreLocked(), Now: time.Now().UTC()}).Evaluate(w)
}
func (e *ToyEngine) otherGoalsLocked(key jobdb.JobKey) []string {
	return []string{}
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
	if ok && p.Receipt == nil {
		delete(e.preparedGoals, key)
		if p.Request.RequestID != "" {
			delete(e.goalRequests, jobdb.GoalKey{TenantId: key.TenantId, GoalID: p.Request.RequestID})
		}
	}
	return nil
}

func (r *Runtime) SupportsPrimaryGoalSelection() bool { return true }

// JobGoalCapabilities describes guarantees enforced by this backend's scheduler
// transaction. It does not certify deployment writer exclusion or overlap drain.
func (r *Runtime) JobGoalCapabilities() jobdb.JobGoalCapabilities {
	return jobdb.JobGoalCapabilities{ImmutableMembership: true, AtomicAdmission: true, TerminalFailureRecords: true}
}
