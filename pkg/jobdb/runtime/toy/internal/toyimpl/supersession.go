package toyimpl

import (
	"context"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/internal/goalstate"
	"github.com/colony-2/jobdb/pkg/jobdb/internal/waitstate"
)

func (r *Runtime) SupportsJobSupersession() bool { return true }

func (e *ToyEngine) LoadHandoff(ctx context.Context, key jobdb.JobKey, requestID string) (goalstate.HandoffReceipt, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if requestID != "" {
		requestKey := e.goalRequests[restartRequestKey{tenant: key.TenantId, id: requestID}]
		if receipt := e.handoffs[requestKey]; receipt.Key.JobId != "" {
			return receipt, nil
		}
	}
	return e.handoffs[key], nil
}

func (e *ToyEngine) VisibleJob(ctx context.Context, key jobdb.JobKey) error {
	if err := lockProbe(ctx, &e.mu); err != nil {
		return err
	}
	defer e.mu.Unlock()
	return e.visibleJobLocked(key)
}

func (e *ToyEngine) visibleJobLocked(key jobdb.JobKey) error {
	record := e.jobRecords[key]
	if record == nil || record.hidden {
		return jobdb.ErrJobNotFound
	}
	return nil
}

func (e *ToyEngine) CancelHandoff(ctx context.Context, receipt goalstate.HandoffReceipt) (jobdb.SupersedeStatus, error) {
	var changed bool
	e.mu.Lock()
	defer func() {
		e.mu.Unlock()
		if changed {
			e.hintWork(receipt.Key.TenantId, jobdb.Route{})
		}
	}()
	if err := ctx.Err(); err != nil {
		return "", err
	}
	current := e.handoffs[receipt.Key]
	if current.Key != receipt.Key || current.Intent != receipt.Intent {
		return "", jobdb.ErrSubmissionReceiptUnavailable
	}
	if current.Status != "" {
		return current.Status, nil
	}
	previous := jobdb.JobKey{TenantId: receipt.Key.TenantId, JobId: receipt.Intent.PreviousJobID}
	status, err := e.cancelJobLocked(jobdb.CancelJobRequest{JobKey: previous, Superseded: receipt.Key.JobId, Reason: "superseded"})
	if err != nil {
		return "", err
	}
	current.Status = status
	e.handoffs[receipt.Key] = current
	changed = true
	return status, nil
}

func (e *ToyEngine) cancelJobLocked(req jobdb.CancelJobRequest) (jobdb.SupersedeStatus, error) {
	if req.Superseded != "" {
		if err := e.visibleJobLocked(req.JobKey); err != nil {
			return "", err
		}
		if err := e.visibleJobLocked(jobdb.JobKey{TenantId: req.JobKey.TenantId, JobId: req.Superseded}); err != nil {
			return "", err
		}
	}
	record := e.jobRecords[req.JobKey]
	if record == nil {
		return "", jobdb.ErrJobNotFound
	}
	record.mu.Lock()
	defer record.mu.Unlock()
	if record.archived != nil {
		if req.Superseded != "" && record.superseded == req.Superseded {
			return jobdb.SupersedeCancelled, nil
		}
		return jobdb.SupersedeAlreadyFinished, nil
	}
	now := e.now()
	wasCancelled, previousStatus := record.cancelled, record.completionStatus
	record.cancelled = true
	record.archived = &now
	record.completionStatus = "cancelled"
	state := e.goalStoreLocked().Clone()
	if err := (waitstate.Engine{Store: state, Now: now}).Complete(req.JobKey); err != nil {
		record.archived, record.cancelled, record.completionStatus = nil, wasCancelled, previousStatus
		return "", err
	}
	record.completionDetail = req.Reason
	record.status = jobdb.JobStatusCancelled
	record.err = context.Canceled
	record.leased = false
	record.leaseID = ""
	record.superseded = req.Superseded
	state.commit()
	return jobdb.SupersedeCancelled, nil
}
