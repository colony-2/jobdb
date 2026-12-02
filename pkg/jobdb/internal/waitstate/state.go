package waitstate

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb"
)

type Job struct {
	Terminal bool
	Success  bool
}

type Store interface {
	ExactJob(jobdb.JobKey) (Job, error)
	Wait(jobdb.DependencyWaitKey) (Record, error)
	SaveWait(Record) error
	ConsumerWaits(jobdb.JobKey) ([]Record, error)
	TargetWaits(string, jobdb.DependencyTarget) ([]Record, error)
}

type Engine struct {
	Store Store
	Now   time.Time
}

func (e Engine) Complete(key jobdb.JobKey) error {
	if err := e.CloseConsumer(key); err != nil {
		return err
	}
	return e.settleTarget(key.TenantId, jobdb.DependencyTarget{JobID: key.JobId})
}
func (e Engine) CloseConsumer(key jobdb.JobKey) error {
	waits, err := e.Store.ConsumerWaits(key)
	if err != nil {
		return err
	}
	for _, w := range waits {
		if w.State == jobdb.DependencyPending {
			var err error
			w, err = e.Evaluate(w)
			if err != nil {
				return err
			}
			if w.State == jobdb.DependencyPending {
				w.State = jobdb.DependencyCancelled
			}

			closePending(&w)
			if err = e.Store.SaveWait(w); err != nil {
				return err
			}
		}
	}
	return nil
}
func (e Engine) Register(key jobdb.JobKey, req jobdb.DependencyWait, submission bool) (Record, error) {
	if err := jobdb.ValidateDependencyWait(&req, submission); err != nil {
		return Record{}, err
	}
	if _, err := e.Store.ExactJob(key); err != nil {
		return Record{}, err
	}
	wk := jobdb.DependencyWaitKey{JobKey: key, WaitID: req.WaitID}
	old, err := e.Store.Wait(wk)
	if err == nil {
		if !sameDescriptor(old, req) {
			return old, jobdb.ErrDependencyWaitConflict
		}
		evaluated, err := e.Evaluate(old)
		if err != nil {
			return old, err
		}
		return evaluated, e.Store.SaveWait(evaluated)
	}
	if !errors.Is(err, jobdb.ErrDependencyWaitNotFound) {
		return old, err
	}
	w := Record{JobKey: key, WaitID: req.WaitID, Deadline: req.Deadline, State: jobdb.DependencyPending, Dependencies: make([]Resolution, len(req.Dependencies))}
	for i, d := range req.Dependencies {
		if d.Target.JobID == key.JobId {
			return w, jobdb.ErrDependencyCycle
		}
		if _, err = e.Store.ExactJob(jobdb.JobKey{TenantId: key.TenantId, JobId: d.Target.JobID}); err != nil {
			return w, err
		}
		w.Dependencies[i] = Resolution{Target: d.Target, Condition: d.Condition, State: jobdb.DependencyPending}
	}
	w, err = e.Evaluate(w)
	if err != nil {
		return w, err
	}
	if err = e.Store.SaveWait(w); err != nil {
		return w, err
	}
	if err = e.checkCycle(key.TenantId, jobdb.DependencyTarget{JobID: key.JobId}); err != nil {
		return w, err
	}
	return w, nil
}
func sameDescriptor(w Record, r jobdb.DependencyWait) bool {
	if !reflect.DeepEqual(w.Deadline, r.Deadline) || len(w.Dependencies) != len(r.Dependencies) {
		return false
	}
	for i, d := range r.Dependencies {
		if w.Dependencies[i].Target != d.Target || w.Dependencies[i].Condition != d.Condition {
			return false
		}
	}
	return true
}
func closePending(w *Record) {
	for i := range w.Dependencies {
		if w.Dependencies[i].State == jobdb.DependencyPending {
			w.Dependencies[i].State = jobdb.DependencyCancelled
			w.Dependencies[i].BlockedReason = ""
		}
	}
}

// Evaluate projects timeouts without requiring a write on inspection. Every
// mutation uses this same rule before persisting a new resolution.
func (e Engine) Evaluate(w Record) (Record, error) {
	if w.State != jobdb.DependencyPending {
		return w, nil
	}
	if w.Deadline != nil && !e.Now.Before(*w.Deadline) {
		w.State = jobdb.DependencyTimedOut
		closePending(&w)
		return w, nil
	}
	all := true
	for i := range w.Dependencies {
		d := &w.Dependencies[i]
		if d.State != jobdb.DependencyPending {
			continue
		}
		if d.Target.GoalID != "" || d.Target.JobID == "" {
			return w, jobdb.ErrInvalidDependency
		}
		j, err := e.Store.ExactJob(jobdb.JobKey{TenantId: w.JobKey.TenantId, JobId: d.Target.JobID})
		if err != nil {
			return w, err
		}
		if j.Terminal {
			if j.Success || d.Condition == jobdb.JobPrereqComplete {
				d.State = jobdb.DependencySatisfied
				d.SatisfiedByJobID = d.Target.JobID
			} else {
				d.State = jobdb.DependencyFailed
				d.Failure = &jobdb.GoalFailure{Code: "job_dependency_failed", JobID: d.Target.JobID, Message: fmt.Sprintf("prerequisite job %s did not succeed", d.Target.JobID), FailedAt: e.Now}
			}
		}
		if d.State == jobdb.DependencyFailed {
			w.State = jobdb.DependencyFailed
			idx := i
			w.FailedDependencyIndex = &idx
			w.Failure = d.Failure
			closePending(&w)
			return w, nil
		}
		if d.State == jobdb.DependencyPending {
			all = false
		} else {
			d.BlockedReason = ""
		}
	}
	if all {
		w.State = jobdb.DependencySatisfied
	}
	return w, nil
}
func (e Engine) settleTarget(tenant string, target jobdb.DependencyTarget) error {
	waits, err := e.Store.TargetWaits(tenant, target)
	if err != nil {
		return err
	}
	for _, w := range waits {
		w, err = e.Evaluate(w)
		if err != nil {
			return err
		}
		if err = e.Store.SaveWait(w); err != nil {
			return err
		}
	}
	return nil
}

// Only unresolved exact-job edges participate in cycle detection.
func (e Engine) checkCycle(tenant string, start jobdb.DependencyTarget) error {
	active := map[jobdb.DependencyTarget]bool{}
	done := map[jobdb.DependencyTarget]bool{}
	var visit func(jobdb.DependencyTarget) error
	visit = func(n jobdb.DependencyTarget) error {
		if active[n] {
			return jobdb.ErrDependencyCycle
		}
		if done[n] {
			return nil
		}
		active[n] = true
		if n.GoalID != "" || n.JobID == "" {
			return jobdb.ErrInvalidDependency
		}
		key := jobdb.JobKey{TenantId: tenant, JobId: n.JobID}
		j, err := e.Store.ExactJob(key)
		if err != nil {
			return err
		}
		if !j.Terminal {
			ws, err := e.Store.ConsumerWaits(key)
			if err != nil {
				return err
			}
			for _, w := range ws {
				if w.State != jobdb.DependencyPending || (w.Deadline != nil && !e.Now.Before(*w.Deadline)) {
					continue
				}
				for _, d := range w.Dependencies {
					if d.State == jobdb.DependencyPending {
						if err = visit(d.Target); err != nil {
							return err
						}
					}
				}
			}
		}
		active[n] = false
		done[n] = true
		return nil
	}
	return visit(start)
}

func ProjectReadable(ctx context.Context, record Record) jobdb.DependencyWaitInfo {
	out := jobdb.DependencyWaitInfo{
		JobKey: record.JobKey, WaitID: record.WaitID, State: record.State, Deadline: record.Deadline,
		Dependencies: make([]jobdb.DependencyResolution, 0, len(record.Dependencies)),
	}
	for index, stored := range record.Dependencies {
		if stored.Target.GoalID != "" || stored.Target.JobID == "" {
			continue
		}
		dependency := jobdb.DependencyResolution{
			Target: jobdb.ExactDependencyTarget{JobID: stored.Target.JobID}, Condition: stored.Condition,
			State: stored.State, SatisfiedByJobID: stored.SatisfiedByJobID, BlockedReason: stored.BlockedReason,
		}
		if exactFailure(stored.Failure, stored.Target.JobID) {
			dependency.Failure = publicFailure(stored.Failure)
		}
		if record.FailedDependencyIndex != nil && index == *record.FailedDependencyIndex && record.State == jobdb.DependencyFailed && dependency.State == jobdb.DependencyFailed {
			visibleIndex := len(out.Dependencies)
			out.FailedDependencyIndex = &visibleIndex
			if exactFailure(record.Failure, stored.Target.JobID) {
				out.Failure = publicFailure(record.Failure)
			}
		}
		out.Dependencies = append(out.Dependencies, dependency)
	}
	return Redact(ctx, out)
}

func Redact(ctx context.Context, wait jobdb.DependencyWaitInfo) jobdb.DependencyWaitInfo {
	original := wait.Dependencies
	failedIndex, failure := wait.FailedDependencyIndex, wait.Failure
	wait.Dependencies = make([]jobdb.DependencyResolution, 0, len(original))
	wait.FailedDependencyIndex, wait.Failure = nil, nil
	for index, dependency := range original {
		if dependency.Target.JobID == "" || !readable(ctx, wait.JobKey.TenantId, dependency.Target.JobID) ||
			(dependency.SatisfiedByJobID != "" && dependency.SatisfiedByJobID != dependency.Target.JobID && !readable(ctx, wait.JobKey.TenantId, dependency.SatisfiedByJobID)) {
			continue
		}
		if dependency.Failure != nil && (dependency.Failure.JobID != dependency.Target.JobID || dependency.Failure.Code != "job_dependency_failed") {
			dependency.Failure = nil
		}
		if failedIndex != nil && index == *failedIndex && wait.State == jobdb.DependencyFailed && dependency.State == jobdb.DependencyFailed {
			visibleIndex := len(wait.Dependencies)
			wait.FailedDependencyIndex = &visibleIndex
			if failure != nil && failure.JobID == dependency.Target.JobID && failure.Code == "job_dependency_failed" {
				wait.Failure = failure
			}
		}
		wait.Dependencies = append(wait.Dependencies, dependency)
	}
	return wait
}

func publicFailure(failure *jobdb.GoalFailure) *jobdb.DependencyFailure {
	return &jobdb.DependencyFailure{Code: failure.Code, JobID: failure.JobID, Message: failure.Message}
}

func readable(ctx context.Context, tenant, id string) bool {
	return jobdb.AuthorizeDependencyRead(ctx, jobdb.JobKey{TenantId: tenant, JobId: id}) == nil
}

func AuthorizeQuery(ctx context.Context, request jobdb.ListDependencyWaitsRequest) error {
	if request.ConsumerJobID != "" && !readable(ctx, request.TenantId, request.ConsumerJobID) {
		return jobdb.ErrCellForbidden
	}
	if request.Target != nil && !readable(ctx, request.TenantId, request.Target.JobID) {
		return jobdb.ErrCellForbidden
	}
	return nil
}

func exactFailure(failure *jobdb.GoalFailure, jobID string) bool {
	return failure != nil && failure.Code == "job_dependency_failed" && failure.JobID == jobID && failure.GoalID == "" && len(failure.TerminalJobIDs) == 0 && len(failure.NonTerminalJobIDs) == 0
}
