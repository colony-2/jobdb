package sqlite

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/runtime/sqlite/internal/chapterstore/core"
	"github.com/colony-2/jobdb/pkg/jobdb/runtime/sqlite/internal/chapterstore/story"
	"github.com/segmentio/ksuid"
)

// claimWaitingTask installs the recovery route before publishing any output.
// Failure after this commits leaves a job lease whose expiry enables replay.
func (r *Runtime) claimWaitingTask(ctx context.Context, expected jobRow, resumeJobType string, policy jobdb.RunPolicy) (*executionLease, error) {
	key := jobdb.JobKey{TenantId: expected.tenantID, JobId: expected.jobID}
	payload, err := encodeJobPayload(jobPayload{RunPolicy: policy})
	if err != nil {
		return nil, err
	}
	lease := &executionLease{cell: expected.cell, runtime: r, jobKey: key, goalID: expected.goalID, leaseID: ksuid.New().String(),
		workerID: r.workerID, route: jobdb.Route{JobType: resumeJobType}, payload: payload,
		duration: defaultRemoteLeaseDuration}
	err = r.withTx(ctx, func(tx *sql.Tx) error {
		current, err := r.loadJobRowTx(ctx, tx, key)
		if err != nil {
			return err
		}
		now := r.now()
		if current.archivedAtNS.Valid || current.cancelRequested ||
			(current.leaseExpiresAtNS.Valid && current.leaseExpiresAtNS.Int64 > timeToNS(now)) ||
			current.nextRoute != expected.nextRoute || !bytes.Equal(current.payload, expected.payload) {
			return fmt.Errorf("%w: waiting task changed", jobdb.ErrConflict)
		}
		// Claim only eligible work. Existing availability and dependencies can stay
		// unchanged: they have already been satisfied when the lease is installed.
		status, err := statusFromRow(ctx, tx, current, now)
		if err != nil {
			return err
		}
		if status != jobdb.JobStatusReady || current.crashBudgetRemaining == 0 || (current.resourceNotBefore.Valid && current.resourceNotBefore.Int64 > timeToNS(now)) {
			return fmt.Errorf("%w: waiting task is not ready", jobdb.ErrConflict)
		}
		lease.expiresAt = now.Add(lease.duration)
		// Drop task coordinates to match the job-only route. Alternate routing must
		// not redirect recovery to another task after this lease expires.
		_, err = tx.ExecContext(ctx, `UPDATE jobdb_jobs SET crash_budget_remaining=CASE WHEN substr(lease_worker_id,1,13) = 'jobdb-append-' THEN crash_budget_remaining WHEN lease_id IS NOT NULL THEN crash_budget_remaining-1 ELSE crash_budget_remaining END,route_job_type=?,route_task_type='',payload=?,lease_id=?,lease_worker_id=?,lease_expires_at_ns=?,last_lease_updated_at_ns=?,alternate_job_type=NULL,alternate_task_type=NULL,alternate_at_ns=NULL,updated_at_ns=? WHERE tenant_id=? AND job_id=?`,
			resumeJobType, payload, lease.leaseID, lease.workerID, timeToNS(lease.expiresAt), now.UnixNano(), timeToNS(now), key.TenantId, key.JobId)
		if err != nil {
			return err
		}
		return r.insertLeaseEvent(ctx, tx, current, now, jobdb.LeaseAcquisitionTaskCompletion, nil)
	})
	if err != nil {
		return nil, err
	}
	return lease, nil
}

func (r *Runtime) appendTaskOutput(ctx context.Context, lease *executionLease, chapter story.Chapter) error {
	row, err := r.loadJobRow(ctx, lease.jobKey)
	if err != nil {
		return err
	}
	if row.cancelRequested {
		return jobdb.ErrExecutionLeaseLost
	}
	if err := validateLeaseRow(row, lease.leaseID, lease.workerID, r.now()); err != nil {
		return err
	}
	// The chapter store commits independently. A lease can expire after this
	// check; the atomic ordinal constraint decides competing appends, and the
	// job-only recovery route lets a new worker replay the committed history.
	if err := r.chapterStore.SaveChapter(chapterContext(ctx), storyKeyForJob(lease.jobKey), chapter); err != nil {
		if errors.Is(err, core.ErrConflict) {
			return fmt.Errorf("%w: output chapter %d already exists or is not appendable", jobdb.ErrConflict, chapter.Ordinal())
		}
		return err
	}
	return nil
}
