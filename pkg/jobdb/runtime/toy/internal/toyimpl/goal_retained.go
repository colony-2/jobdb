package toyimpl

import (
	"maps"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/internal/waitstate"
	"github.com/colony-2/jobdb/pkg/jobdb/runtime/cellstate"
)

type toyGoalStore struct {
	engine *ToyEngine
	waits  map[jobdb.DependencyWaitKey]waitstate.Record
}

var _ waitstate.Store = (*toyGoalStore)(nil)

func (e *ToyEngine) goalStoreLocked() *toyGoalStore {
	e.initGoalsLocked()
	return &toyGoalStore{engine: e, waits: e.goalWaits}
}

func (s *toyGoalStore) Clone() *toyGoalStore {
	return &toyGoalStore{engine: s.engine, waits: maps.Clone(s.waits)}
}

func (s *toyGoalStore) commit() {
	s.engine.goalWaits = s.waits
}

func (s *toyGoalStore) Wait(k jobdb.DependencyWaitKey) (waitstate.Record, error) {
	w, ok := s.waits[k]
	if !ok {
		return w, jobdb.ErrDependencyWaitNotFound
	}
	return cellstate.Clone(w), nil
}
func (s *toyGoalStore) ExactJob(key jobdb.JobKey) (waitstate.Job, error) {
	record := s.engine.jobRecords[key]
	if record == nil {
		return waitstate.Job{}, jobdb.ErrJobNotFound
	}
	return waitstate.Job{
		Terminal: record.archived != nil || record.cancelled,
		Success:  record.archived != nil && (record.completionStatus == "success" || record.completionStatus == "succeeded"),
	}, nil
}
func (s *toyGoalStore) SaveWait(w waitstate.Record) error {
	s.waits[jobdb.DependencyWaitKey{JobKey: w.JobKey, WaitID: w.WaitID}] = cellstate.Clone(w)
	return nil
}
func (s *toyGoalStore) ConsumerWaits(k jobdb.JobKey) ([]waitstate.Record, error) {
	out := []waitstate.Record{}
	for key, w := range s.waits {
		if key.JobKey == k && w.State == jobdb.DependencyPending {
			out = append(out, cellstate.Clone(w))
		}
	}
	return out, nil
}
func (s *toyGoalStore) TargetWaits(tenant string, t jobdb.DependencyTarget) ([]waitstate.Record, error) {
	out := []waitstate.Record{}
	for key, w := range s.waits {
		if key.JobKey.TenantId != tenant || w.State != jobdb.DependencyPending {
			continue
		}
		for _, d := range w.Dependencies {
			if d.Target == t && d.State == jobdb.DependencyPending {
				out = append(out, cellstate.Clone(w))
				break
			}
		}
	}
	return out, nil
}
