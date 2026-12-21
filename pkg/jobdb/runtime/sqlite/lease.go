package sqlite

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/clientpayload"
	"github.com/colony-2/jobdb/pkg/jobdb/runtime/cellstate"
)

type executionLease struct {
	state                 jobdb.ExecutionState
	cell                  jobdb.ResolvedCell
	goalID                string
	mu                    sync.Mutex // protects this handle's expiry during KeepAlive
	clientPayload         json.RawMessage
	clientPayloadRevision int64
	runtime               *Runtime
	jobKey                jobdb.JobKey
	leaseID               string
	workerID              string
	route                 jobdb.Route
	payload               []byte
	duration              time.Duration
	expiresAt             time.Time
	schemaHash            string
}

func (l *executionLease) LeaseID() string { return l.leaseID }

func (l *executionLease) LeaseWorkerID() string { return l.workerID }

func (l *executionLease) LeaseExpiry() time.Time {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.expiresAt
}

func (l *executionLease) checkExpiry() error {
	if !l.LeaseExpiry().After(l.runtime.now()) {
		return jobdb.ErrExecutionLeaseLost
	}
	return nil
}

func (l *executionLease) LeaseSchemaHash() string { return l.schemaHash }

func (l *executionLease) Job() jobdb.JobHandle {
	return l.cell.Handle(l.jobKey)
}

func (l *executionLease) Route() jobdb.Route { return l.route }

func (l *executionLease) ClientPayload() json.RawMessage { return cloneJSON(l.clientPayload) }
func (l *executionLease) ClientPayloadRevision() int64   { return l.clientPayloadRevision }
func (l *executionLease) ExecutionState() jobdb.ExecutionState {
	return jobdb.CloneExecutionState(l.state)
}

func (l *executionLease) KeepAlive(ctx context.Context) error {

	if err := l.checkExpiry(); err != nil {
		return err
	}
	expiresAt, err := l.runtime.KeepAliveLeaseByIDWithExpiry(ctx, l.jobKey, l.leaseID, l.workerID, l.duration)
	if err != nil {
		return err
	}
	l.mu.Lock()
	l.expiresAt = expiresAt
	l.mu.Unlock()
	return nil
}

func (l *executionLease) StopKeepAlive() {}

func (l *executionLease) Complete(ctx context.Context, req jobdb.CompleteExecutionRequest) error {

	if err := l.checkExpiry(); err != nil {
		return err
	}
	return l.runtime.CompleteJobWithLeaseByID(ctx, l.jobKey, l.leaseID, l.workerID, req)
}

func (l *executionLease) Reschedule(ctx context.Context, req jobdb.RescheduleExecutionRequest) error {

	if err := l.checkExpiry(); err != nil {
		return err
	}
	return l.runtime.RescheduleJobWithLeaseByID(ctx, l.jobKey, l.leaseID, l.workerID, req)
}

func (l *executionLease) SubmitJob(ctx context.Context, req jobdb.SubmitJobRequest) (jobdb.JobHandle, error) {
	if req.Job.GoalID != "" {
		return jobdb.JobHandle{}, jobdb.ErrPrimaryGoalSelectionUnsupported
	}
	if err := l.checkExpiry(); err != nil {
		return jobdb.JobHandle{}, err
	}
	return l.runtime.SubmitJobWithLeaseByID(ctx, l.jobKey, l.leaseID, l.workerID, req)
}

func (l *executionLease) SubmitRestartJob(ctx context.Context, req jobdb.SubmitRestartJobRequest) (jobdb.JobHandle, error) {
	if err := l.checkExpiry(); err != nil {
		return jobdb.JobHandle{}, err
	}
	return l.runtime.SubmitRestartJobWithLeaseByID(ctx, l.jobKey, l.leaseID, l.workerID, req)
}

func (r *Runtime) KeepAliveLeaseByID(ctx context.Context, jobKey jobdb.JobKey, leaseID string, workerID string, leaseDuration time.Duration) error {
	_, err := r.KeepAliveLeaseByIDWithExpiry(ctx, jobKey, leaseID, workerID, leaseDuration)
	return err
}

func (r *Runtime) KeepAliveLeaseByIDWithExpiry(ctx context.Context, jobKey jobdb.JobKey, leaseID string, workerID string, leaseDuration time.Duration) (time.Time, error) {
	if projectErr := jobdb.RequireProjectWrite(ctx, r.projects, jobKey.TenantId); projectErr != nil {
		var projectZero0 time.Time
		return projectZero0, projectErr
	}

	if ctx == nil {
		ctx = context.Background()
	}
	if err := r.validate(); err != nil {
		return time.Time{}, err
	}
	if leaseID == "" || workerID == "" {
		return time.Time{}, jobdb.ErrExecutionLeaseLost
	}
	var expires time.Time
	err := r.withTx(ctx, func(tx *sql.Tx) error {
		row, err := r.loadJobRowTx(ctx, tx, jobKey)
		if err != nil {
			return err
		}
		now := r.now()
		if err := validateLeaseRow(row, leaseID, workerID, now); err != nil {
			return err
		}
		expires = now.Add(leaseDurationOrDefault(leaseDuration))
		_, err = tx.ExecContext(ctx, `
UPDATE jobdb_jobs
SET lease_expires_at_ns = ?, last_lease_updated_at_ns = ?, updated_at_ns = ?
WHERE tenant_id = ? AND job_id = ? AND lease_id = ?`,
			timeToNS(expires), now.UnixNano(), timeToNS(now), jobKey.TenantId, jobKey.JobId, leaseID)
		if err != nil {
			return err
		}
		previous := timeFromNS(row.leaseExpiresAtNS.Int64)
		return r.insertLeaseEvent(ctx, tx, row, now, "", &previous)
	})
	if err != nil {
		return time.Time{}, err
	}
	return expires, nil
}

func (r *Runtime) CompleteJobWithLeaseByID(ctx context.Context, jobKey jobdb.JobKey, leaseID string, workerID string, req jobdb.CompleteExecutionRequest) error {
	return r.completeJobWithLeaseByID(ctx, jobKey, leaseID, workerID, req)
}

func (r *Runtime) completeJobWithLeaseByID(ctx context.Context, jobKey jobdb.JobKey, leaseID string, workerID string, req jobdb.CompleteExecutionRequest) (retErr error) {
	if projectErr := jobdb.RequireProjectWrite(ctx, r.projects, jobKey.TenantId); projectErr != nil {
		return projectErr
	}

	if ctx == nil {
		ctx = context.Background()
	}
	if err := r.validate(); err != nil {
		return err
	}
	if leaseID == "" || workerID == "" {
		return jobdb.ErrExecutionLeaseLost
	}
	if err := clientpayload.ValidateUpdate(req.ClientPayloadUpdate, false); err != nil {
		return err
	}
	if req.Chapter != nil && jobdb.ChapterPayloadFailure(*req.Chapter) {
		if len(req.ArtifactUploads) > 0 || req.ClientPayloadUpdate != nil {
			return fmt.Errorf("payload failure cannot carry uploads or client updates")
		}
		return r.completePayloadFailure(ctx, jobKey, *req.Chapter, func(_ *sql.Tx, row jobRow) error {
			return validateLeaseRow(row, leaseID, workerID, r.now())
		})
	}

	row, err := r.loadJobRow(ctx, jobKey)
	if err != nil {
		return err
	}
	if err := validateLeaseRow(row, leaseID, workerID, r.now()); err != nil {
		return err
	}
	if _, _, err := clientpayload.Apply(row.clientPayload, row.clientPayloadRevision, req.ClientPayloadUpdate); err != nil {
		return err
	}
	chapter, err := r.prepareCompletionChapter(ctx, jobKey, row, req)
	if err != nil {
		return err
	}
	published := false
	defer func() {
		if chapter.staged != nil && !published {
			if err := chapter.staged.Discard(); err != nil {
				retErr = errors.Join(retErr, fmt.Errorf("discard staged completion artifacts: %w", err))
			}
		}
	}()
	status := completionStatusFromRequest(req.Status)
	var appended bool
	err = r.withWorkTx(ctx, jobKey.TenantId, jobdb.Route{}, func(tx *sql.Tx) error {
		row, err := r.loadJobRowTx(ctx, tx, jobKey)
		if err != nil {
			return err
		}
		acceptedAt := r.now()
		if err := validateLeaseRow(row, leaseID, workerID, acceptedAt); err != nil {
			return err
		}
		appended, err = r.publishCompletionChapter(ctx, tx, jobKey, row, chapter, acceptedAt)
		if err != nil {
			return err
		}
		if err := r.updateClientPayloadTx(ctx, tx, row, req.ClientPayloadUpdate); err != nil {
			return err
		}
		cancelRequested := 0
		if status == "cancelled" {
			cancelRequested = 1
		}
		now := r.now()
		_, err = tx.ExecContext(ctx, `
UPDATE jobdb_jobs
SET archived_at_ns = ?, completion_status = ?, completion_detail = ?,
	cancel_requested = CASE WHEN ? = 1 THEN 1 ELSE cancel_requested END,
	lease_id = NULL, lease_worker_id = NULL, lease_expires_at_ns = NULL,
	alternate_job_type = NULL, alternate_task_type = NULL, alternate_at_ns = NULL, updated_at_ns = ?
WHERE tenant_id = ? AND job_id = ?`,
			timeToNS(now), status, nullableString(req.Detail), cancelRequested, timeToNS(now), jobKey.TenantId, jobKey.JobId)
		if err != nil {
			return err
		}
		return waitEngine(ctx, tx, now).Complete(jobKey)
	})
	published = err == nil && appended
	return err
}

func (r *Runtime) RescheduleJobWithLeaseByID(ctx context.Context, jobKey jobdb.JobKey, leaseID string, workerID string, req jobdb.RescheduleExecutionRequest) error {
	if projectErr := jobdb.RequireProjectWrite(ctx, r.projects, jobKey.TenantId); projectErr != nil {
		return projectErr
	}

	if ctx == nil {
		ctx = context.Background()
	}
	if err := r.validate(); err != nil {
		return err
	}
	if leaseID == "" || workerID == "" {
		return jobdb.ErrExecutionLeaseLost
	}
	if err := jobdb.ValidateDependencyReschedule(req); err != nil {
		return err
	}
	task, err := jobdb.RescheduleTaskWait(req.NextRoute, req.TaskWait)
	if err != nil {
		return err
	}
	if err := jobdb.ValidateAlternateRoute(req.AlternateRoute, req.AlternateAfter, task); err != nil {
		return err
	}
	if err := clientpayload.ValidateUpdate(req.ClientPayloadUpdate, false); err != nil {
		return err
	}
	waitFor, err := encodeWaitFor(req.WaitForJobIDs)
	if err != nil {
		return err
	}
	now := r.now()
	availableAt := now
	var waitDeadline any
	if req.WaitUntil != nil {
		if len(req.WaitForJobIDs) > 0 {
			// A join's deadline is an alternative wakeup, not a not-before time.
			waitDeadline = timeToNS(req.WaitUntil.UTC())
		} else {
			availableAt = req.WaitUntil.UTC()
		}
	}
	var alternateJob, alternateTask any
	var alternateAt any
	if req.AlternateRoute != nil {
		after := time.Duration(0)
		if req.AlternateAfter != nil {
			after = *req.AlternateAfter
		}
		alternateJob, alternateTask = req.AlternateRoute.JobType, req.AlternateRoute.TaskType
		alternateAt = timeToNS(now.Add(after))
	}
	route := req.NextRoute
	if req.AlternateRoute != nil {
		route = jobdb.Route{}
	}
	return r.withWorkTx(ctx, jobKey.TenantId, route, func(tx *sql.Tx) error {
		row, err := r.loadJobRowTx(ctx, tx, jobKey)
		if err != nil {
			return err
		}
		if err := validateLeaseRow(row, leaseID, workerID, r.now()); err != nil {
			return err
		}
		waitID := ""
		if row.dependencyWaitID != "" && (req.DependencyWait == nil || req.DependencyWait.WaitID != row.dependencyWaitID) {
			if err := waitEngine(ctx, tx, now).CloseConsumer(jobKey); err != nil {
				return err
			}
		}
		if req.DependencyWait != nil {
			if _, err := waitEngine(ctx, tx, now).Register(jobKey, *req.DependencyWait, false); err != nil {
				return err
			}
			waitID = req.DependencyWait.WaitID
		}
		if _, err := tx.ExecContext(ctx, "UPDATE jobdb_jobs SET dependency_wait_id=? WHERE tenant_id=? AND job_id=?", waitID, jobKey.TenantId, jobKey.JobId); err != nil {
			return err
		}
		storedPayload, err := decodeJobPayload(row.payload)
		if err != nil {
			return err
		}
		storedPayload.TaskWait = nil
		if task != nil {
			storedPayload.TaskWait = &taskWait{InputStep: task.InputOrdinal, OutputStep: task.OutputOrdinal, InputHash: task.InputHash, Next: task.ResumeJobType}
		}
		payloadBytes, err := encodeJobPayload(storedPayload)
		if err != nil {
			return err
		}
		if err := r.updateClientPayloadTx(ctx, tx, row, req.ClientPayloadUpdate); err != nil {
			return err
		}
		_, err = tx.ExecContext(ctx, `
UPDATE jobdb_jobs
SET crash_budget_remaining = 5, resource_not_before_ns=NULL, resource_resume=NULL, route_job_type = ?, route_task_type = ?, payload = ?, wait_for = ?, available_at_ns = ?, wait_deadline_ns = ?,
	lease_id = NULL, lease_worker_id = NULL, lease_expires_at_ns = NULL,
	alternate_job_type = ?, alternate_task_type = ?, alternate_at_ns = ?, updated_at_ns = ?
WHERE tenant_id = ? AND job_id = ?`,
			req.NextRoute.JobType, req.NextRoute.TaskType, payloadBytes, waitFor, timeToNS(availableAt), waitDeadline, alternateJob, alternateTask, alternateAt, timeToNS(now), jobKey.TenantId, jobKey.JobId)
		return err
	})
}

func (r *Runtime) SubmitJobWithLeaseByID(ctx context.Context, parentJobKey jobdb.JobKey, leaseID string, workerID string, req jobdb.SubmitJobRequest) (jobdb.JobHandle, error) {
	if req.Job.GoalID != "" {
		return jobdb.JobHandle{}, jobdb.ErrPrimaryGoalSelectionUnsupported
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := r.validate(); err != nil {
		return jobdb.JobHandle{}, err
	}
	if leaseID == "" || workerID == "" {
		return jobdb.JobHandle{}, jobdb.ErrExecutionLeaseLost
	}
	if _, err := r.validateLease(ctx, parentJobKey, leaseID, workerID); err != nil {
		return jobdb.JobHandle{}, submissionStorageError(err, "validate_parent_lease", parentJobKey, nil)
	}
	req.Job.TenantId = parentJobKey.TenantId
	return r.submitJobWithParent(cellstate.WithLease(ctx, cellstate.LeaseProof{JobKey: parentJobKey, LeaseID: leaseID, WorkerID: workerID}), req, parentJobKey.JobId)
}

func (r *Runtime) SubmitRestartJobWithLeaseByID(ctx context.Context, parentJobKey jobdb.JobKey, leaseID string, workerID string, req jobdb.SubmitRestartJobRequest) (jobdb.JobHandle, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := r.validate(); err != nil {
		return jobdb.JobHandle{}, err
	}
	if leaseID == "" || workerID == "" {
		return jobdb.JobHandle{}, jobdb.ErrExecutionLeaseLost
	}
	if _, err := r.validateLease(ctx, parentJobKey, leaseID, workerID); err != nil {
		return jobdb.JobHandle{}, submissionStorageError(err, "validate_parent_lease", parentJobKey, nil)
	}
	if req.Job.PriorJobKey.TenantId != "" && req.Job.PriorJobKey.TenantId != parentJobKey.TenantId {
		return jobdb.JobHandle{}, fmt.Errorf("prior job tenantId must match parent tenantId")
	}
	req.Job.PriorJobKey.TenantId = parentJobKey.TenantId
	return r.submitRestartJobWithParent(cellstate.WithLease(ctx, cellstate.LeaseProof{JobKey: parentJobKey, LeaseID: leaseID, WorkerID: workerID}), req, parentJobKey.JobId)
}

// ValidateExecutionLeaseByID checks a live parent without extending it.
func (r *Runtime) ValidateExecutionLeaseByID(ctx context.Context, key jobdb.JobKey, leaseID, workerID string) (jobdb.LeaseValidity, error) {
	if leaseID == "" || workerID == "" {
		return jobdb.LeaseValidity{}, jobdb.ErrExecutionLeaseLost
	}
	row, err := r.validateLease(ctx, key, leaseID, workerID)
	if err != nil {
		return jobdb.LeaseValidity{}, err
	}
	return jobdb.LeaseValidity{ExecutionState: rowExecutionState(row), ClientPayloadRevision: row.clientPayloadRevision, Cell: row.cell, ExpiresAt: timeFromNS(row.leaseExpiresAtNS.Int64), Route: row.nextRoute}, nil
}

func (r *Runtime) validateLease(ctx context.Context, jobKey jobdb.JobKey, leaseID string, workerID string) (jobRow, error) {
	row, err := r.loadJobRow(ctx, jobKey)
	if err != nil {
		return jobRow{}, err
	}
	return row, validateLeaseRow(row, leaseID, workerID, r.now())
}

func validateLeaseRow(row jobRow, leaseID string, workerID string, now time.Time) error {
	if row.archivedAtNS.Valid || row.cancelRequested {
		return jobdb.ErrExecutionLeaseLost
	}
	if !row.leaseID.Valid || row.leaseID.String == "" || row.leaseID.String != leaseID {
		return jobdb.ErrExecutionLeaseLost
	}
	if workerID != "" && (!row.leaseWorkerID.Valid || row.leaseWorkerID.String != workerID) {
		return jobdb.ErrExecutionLeaseLost
	}
	if !row.leaseExpiresAtNS.Valid || !timeFromNS(row.leaseExpiresAtNS.Int64).After(now) {
		return jobdb.ErrExecutionLeaseLost
	}
	return nil
}

func classifyLeaseMutationError(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, jobdb.ErrJobNotFound) || errors.Is(err, jobdb.ErrExecutionLeaseLost) {
		return err
	}
	return err
}

func nullableString(value string) any {
	if value == "" {
		return nil
	}
	return value
}
