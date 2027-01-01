package sqlite

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/clientpayload"
	"github.com/colony-2/jobdb/pkg/jobdb/provider/runtimecodec"
	runtimecore "github.com/colony-2/jobdb/pkg/jobdb/runtime/core"
)

const jobColumns = `
tenant_id, job_id, cell_id, cell_name, cell_repo, goal_id, dependency_wait_id, job_type, route_job_type, route_task_type, payload, client_payload, client_payload_revision, initial_payload_digest, metadata, parent_job_id, wait_for,
available_at_ns, wait_deadline_ns, created_at_ns, updated_at_ns, archived_at_ns,
cancel_requested, completion_status, completion_detail,
crash_budget_remaining, lease_id, lease_worker_id, lease_expires_at_ns, last_lease_updated_at_ns, alternate_job_type, alternate_task_type, alternate_at_ns, append_key, append_gen, record_kind, goal_failure, resource_not_before_ns, resource_resume
`

type jobRow struct {
	appendKey             sql.NullString
	appendGeneration      sql.NullInt64
	recordKind            jobdb.JobRecordKind
	terminalFailure       *jobdb.GoalFailure
	cell                  jobdb.ResolvedCell
	goalID                string
	dependencyWaitID      string
	clientPayload         json.RawMessage
	clientPayloadRevision int64
	initialPayloadDigest  string
	tenantID              string
	jobID                 string
	jobType               string
	nextRoute             jobdb.Route
	payload               []byte
	metadata              json.RawMessage
	parentJobID           sql.NullString
	waitForRaw            []byte
	availableAtNS         int64
	waitDeadlineNS        sql.NullInt64
	createdAtNS           int64
	updatedAtNS           int64
	archivedAtNS          sql.NullInt64
	cancelRequested       bool
	completionStatus      sql.NullString
	completionDetail      sql.NullString
	leaseID               sql.NullString
	leaseWorkerID         sql.NullString
	leaseExpiresAtNS      sql.NullInt64
	lastLeaseUpdatedAtNS  sql.NullInt64
	alternateRoute        *jobdb.Route
	alternateAtNS         sql.NullInt64

	crashBudgetRemaining int64
	resourceNotBefore    sql.NullInt64
	resourceResume       []byte
}

func scanJobRow(scanner interface{ Scan(dest ...any) error }) (jobRow, error) {
	var row jobRow
	var cancelRequested int
	var alternateJob, alternateTask sql.NullString
	var payload, client, failure []byte
	var metadata []byte
	var waitFor []byte
	if err := scanner.Scan(
		&row.tenantID,
		&row.jobID,
		&row.cell.CellID, &row.cell.Cell, &row.cell.CellRepo,
		&row.goalID, &row.dependencyWaitID,
		&row.jobType,
		&row.nextRoute.JobType, &row.nextRoute.TaskType,
		&payload, &client, &row.clientPayloadRevision, &row.initialPayloadDigest,
		&metadata,
		&row.parentJobID,
		&waitFor,
		&row.availableAtNS,
		&row.waitDeadlineNS,
		&row.createdAtNS,
		&row.updatedAtNS,
		&row.archivedAtNS,
		&cancelRequested,
		&row.completionStatus,
		&row.completionDetail,
		&row.crashBudgetRemaining,
		&row.leaseID,
		&row.leaseWorkerID,
		&row.leaseExpiresAtNS,
		&row.lastLeaseUpdatedAtNS,
		&alternateJob, &alternateTask,
		&row.alternateAtNS, &row.appendKey, &row.appendGeneration, &row.recordKind, &failure, &row.resourceNotBefore, &row.resourceResume,
	); err != nil {
		return jobRow{}, err
	}
	if len(row.resourceResume) > 0 {
		var resume jobdb.ResourceResume
		if err := json.Unmarshal(row.resourceResume, &resume); err != nil || resume.Validate() != nil {
			return jobRow{}, fmt.Errorf("%w: resource resume", jobdb.ErrInvalidJobRecord)
		}
	}
	if err := row.recordKind.Validate(); err != nil {
		return jobRow{}, err
	}
	if len(failure) > 0 {
		if err := json.Unmarshal(failure, &row.terminalFailure); err != nil {
			return jobRow{}, fmt.Errorf("%w: invalid saved failure: %v", jobdb.ErrInvalidJobRecord, err)
		}
	}
	if alternateJob.Valid {
		row.alternateRoute = &jobdb.Route{JobType: alternateJob.String, TaskType: alternateTask.String}
	}
	row.clientPayload = cloneJSON(client)
	row.payload = cloneBytes(payload)
	row.metadata = append(json.RawMessage(nil), metadata...)
	row.waitForRaw = cloneBytes(waitFor)
	row.cancelRequested = cancelRequested != 0
	return row, nil
}

func (r *Runtime) loadJobRow(ctx context.Context, jobKey jobdb.JobKey) (jobRow, error) {
	row, err := scanJobRow(r.db.QueryRowContext(ctx, `SELECT `+jobColumns+` FROM jobdb_enabled_jobs WHERE tenant_id = ? AND job_id = ?`, jobKey.TenantId, jobKey.JobId))
	if err == sql.ErrNoRows {
		return jobRow{}, jobdb.ErrJobNotFound
	}
	return row, err
}

func (r *Runtime) loadJobRowTx(ctx context.Context, tx *sql.Tx, jobKey jobdb.JobKey) (jobRow, error) {
	row, err := scanJobRow(tx.QueryRowContext(ctx, `SELECT `+jobColumns+` FROM jobdb_enabled_jobs WHERE tenant_id = ? AND job_id = ?`, jobKey.TenantId, jobKey.JobId))
	if err == sql.ErrNoRows {
		return jobRow{}, jobdb.ErrJobNotFound
	}
	return row, err
}

func (r *Runtime) insertJobRecord(ctx context.Context, jobKey jobdb.JobKey, jobType string, metadata json.RawMessage, waitFor []string, payload jobPayload, workerID string, availableAt *time.Time, update *jobdb.ClientPayloadUpdate) error {
	return r.withTx(ctx, func(tx *sql.Tx) error {
		return r.insertJobRecordTx(ctx, tx, jobKey, jobType, metadata, waitFor, payload, workerID, availableAt, update)
	})
}

func (r *Runtime) insertJobRecordTx(ctx context.Context, tx *sql.Tx, jobKey jobdb.JobKey, jobType string, metadata json.RawMessage, waitFor []string, payload jobPayload, workerID string, availableAt *time.Time, update *jobdb.ClientPayloadUpdate) error {
	if err := validateSubmissionAvailability(availableAt); err != nil {
		return err
	}
	initial, revision, err := clientpayload.Initial(update)
	if err != nil {
		return err
	}
	digest, err := clientpayload.Digest(initial)
	if err != nil {
		return err
	}
	payloadBytes, err := encodeJobPayload(payload)
	if err != nil {
		return err
	}
	waitBytes, err := encodeWaitFor(waitFor)
	if err != nil {
		return err
	}
	now := r.now()
	facts, _ := ctx.Value(appendFactsKey{}).(runtimecore.CreateJobRequest)
	var appendKey, appendGen any
	createdAt := now
	if facts.AppendKey != "" {
		appendKey, appendGen = facts.AppendKey, facts.AppendGeneration
		// Publication can recover a start chapter written by an earlier call.
		// Keep its creation time and default availability, independent of retry time.
		if !facts.CreatedAt.IsZero() {
			createdAt = facts.CreatedAt
		}
	}
	leaseableAt := createdAt
	if availableAt != nil {
		leaseableAt = availableAt.UTC()
	}
	// Never overwrite a published goal during equivalent submission recovery.
	var count int
	if err := tx.QueryRowContext(ctx, "SELECT count(*) FROM jobdb_jobs WHERE tenant_id=? AND job_id=?", jobKey.TenantId, jobKey.JobId).Scan(&count); err != nil {
		return err
	}
	if count > 0 {
		return jobdb.ErrConflict
	}
	target, err := r.publishCell(ctx, tx, jobKey)
	if err != nil {
		return err
	}
	deps, err := preparedDependencies(ctx, tx, jobKey)
	if err != nil {
		return err
	}
	waitID := ""
	if len(deps) > 0 {
		waitID = "submission"
	}
	_, err = tx.ExecContext(ctx, `
INSERT INTO jobdb_jobs (
	tenant_id, job_id, cell_id, cell_name, cell_repo, goal_id, dependency_wait_id, job_type, route_job_type, route_task_type, payload, client_payload, client_payload_revision, initial_payload_digest, metadata, parent_job_id, wait_for,
	available_at_ns, created_at_ns, updated_at_ns, append_key, append_gen
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		jobKey.TenantId,
		jobKey.JobId, target.CellID, target.Cell, target.CellRepo, "", waitID,
		jobType,
		jobType, "",
		payloadBytes, nullableJSON(initial), revision, digest,
		cloneJSON(metadata),
		parentJobIDFromMetadata(metadata),
		waitBytes,
		timeToNS(leaseableAt),
		timeToNS(createdAt),
		timeToNS(now), appendKey, appendGen,
	)
	if err != nil {
		return fmt.Errorf("sqlite runtime: insert job: %w", err)
	}
	if len(deps) > 0 {
		if _, err = waitEngine(ctx, tx, now).Register(jobKey, jobdb.DependencyWait{WaitID: "submission", Dependencies: deps}, true); err != nil {
			return err
		}
	}
	return saveExactPublication(ctx, tx, jobKey)
}

func parentJobIDFromMetadata(metadata json.RawMessage) any {
	parentJobID, ok, err := jobdb.ExtractParentJobID(metadata)
	if err != nil || !ok {
		return nil
	}
	return parentJobID
}

func (r *Runtime) ensureSubmittedJobRecord(ctx context.Context, jobKey jobdb.JobKey, jobType string, metadata json.RawMessage, waitFor []string, payload jobPayload, workerID string, availableAt *time.Time, update *jobdb.ClientPayloadUpdate) error {
	if err := validateSubmissionAvailability(availableAt); err != nil {
		return err
	}
	insertErr := r.insertJobRecord(ctx, jobKey, jobType, metadata, waitFor, payload, workerID, availableAt, update)
	if insertErr == nil {
		return nil
	}
	row, err := r.loadJobRow(ctx, jobKey)
	if err != nil {
		return insertErr
	}
	initial, _, err := clientpayload.Initial(update)
	if err != nil {
		return err
	}
	digest, err := clientpayload.Digest(initial)
	if err != nil {
		return err
	}
	if row.initialPayloadDigest != digest {
		return jobdb.NewExistingJobMismatchError("initial client payload differs")
	}
	if !jsonObjectsEqual(row.metadata, metadata) {
		return jobdb.NewExistingJobMismatchError(fmt.Sprintf("job %s already exists with different metadata", jobKey))
	}
	if availableAt != nil && !availabilityFromNS(row.availableAtNS).Equal(*availableAt) {
		return jobdb.NewExistingJobMismatchError(fmt.Sprintf("job %s already exists with different availableAt", jobKey))
	}
	return nil
}

func (r *Runtime) withTx(ctx context.Context, fn func(*sql.Tx) error) error {
	if r.resourceWriteErr != nil {
		return r.resourceWriteErr
	}
	return sqliteTx(ctx, r.db, fn)
}

func (r *Runtime) withReadTx(ctx context.Context, fn func(*sql.Tx) error) error {
	tx, err := r.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return err
	}
	defer tx.Rollback()
	return fn(tx)
}

func sqliteTx(ctx context.Context, db interface {
	BeginTx(context.Context, *sql.TxOptions) (*sql.Tx, error)
}, fn func(*sql.Tx) error) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	// Acquire the SQLite writer reservation before reading scheduler facts. This
	// prevents deferred read transactions racing into SQLITE_BUSY_SNAPSHOT.
	if _, err := tx.ExecContext(ctx, "UPDATE jobdb_jobs SET job_id=job_id WHERE 0"); err != nil {
		return err
	}
	if err := fn(tx); err != nil {
		return err
	}
	return tx.Commit()
}

func decodeWaitFor(raw []byte) ([]string, error) {
	return runtimecodec.DecodeWaitForJobs(raw)
}

func encodeWaitFor(waitFor []string) ([]byte, error) {
	return runtimecodec.EncodeWaitForJobs(waitFor)
}

func timeToNS(t time.Time) int64 {
	if t.IsZero() {
		return 0
	}
	return t.UTC().UnixNano()
}

func timeFromNS(ns int64) time.Time {
	if ns == 0 {
		return time.Time{}
	}
	return time.Unix(0, ns).UTC()
}

func nullTimeFromNS(v sql.NullInt64) *time.Time {
	if !v.Valid || v.Int64 == 0 {
		return nil
	}
	t := timeFromNS(v.Int64)
	return &t
}

func leaseUpdateTime(ns sql.NullInt64) *time.Time {
	if !ns.Valid {
		return nil
	}
	stamp := time.Unix(0, ns.Int64).UTC()
	return &stamp
}

func cloneJSON(raw json.RawMessage) json.RawMessage {
	if raw == nil {
		return nil
	}
	return append(json.RawMessage(nil), raw...)
}

func cloneBytes(raw []byte) []byte {
	if raw == nil {
		return nil
	}
	return append([]byte(nil), raw...)
}

func cloneString(value string) *string {
	v := value
	return &v
}

func statusFromRow(ctx context.Context, tx queryer, row jobRow, now time.Time) (jobdb.JobStatus, error) {
	if row.archivedAtNS.Valid {
		if row.cancelRequested || (row.completionStatus.Valid && row.completionStatus.String == "cancelled") {
			return jobdb.JobStatusCancelled, nil
		}
		return jobdb.JobStatusCompleted, nil
	}
	if row.cancelRequested {
		return jobdb.JobStatusCancelled, nil
	}
	if row.leaseID.Valid && row.leaseID.String != "" {
		if row.leaseExpiresAtNS.Valid && timeFromNS(row.leaseExpiresAtNS.Int64).After(now) {
			return jobdb.JobStatusActive, nil
		}
	}
	if resourceDeadlineDue(row, now) {
		return jobdb.JobStatusReady, nil
	}
	readyStructured, err := structuredWaitReady(ctx, tx, row, now)
	if err != nil {
		return "", err
	}
	if !readyStructured {
		return jobdb.JobStatusPendingJobs, nil
	}
	waitFor, err := decodeWaitFor(row.waitForRaw)
	if err != nil {
		return "", err
	}
	ready, err := dependenciesReady(ctx, tx, row.tenantID, waitFor)
	if err != nil {
		return "", err
	}
	if !ready && (!row.waitDeadlineNS.Valid || timeFromNS(row.waitDeadlineNS.Int64).After(now)) {
		return jobdb.JobStatusPendingJobs, nil
	}
	if row.resourceNotBefore.Valid && timeFromNS(row.resourceNotBefore.Int64).After(now) {
		return jobdb.JobStatusAwaitingFuture, nil
	}
	if availabilityFromNS(row.availableAtNS).After(now) {
		return jobdb.JobStatusAwaitingFuture, nil
	}
	if row.crashBudgetRemaining == 0 {
		return jobdb.JobStatusCrashConcern, nil
	}
	return jobdb.JobStatusReady, nil
}

type queryer interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

func dependenciesReady(ctx context.Context, q queryer, tenantID string, waitFor []string) (bool, error) {
	if len(waitFor) == 0 {
		return true, nil
	}
	for _, id := range waitFor {
		if id == "" {
			continue
		}
		var archivedAt sql.NullInt64
		err := q.QueryRowContext(ctx, `SELECT archived_at_ns FROM jobdb_jobs WHERE tenant_id = ? AND job_id = ?`, tenantID, id).Scan(&archivedAt)
		if err == sql.ErrNoRows {
			continue
		}
		if err != nil {
			return false, err
		}
		if !archivedAt.Valid {
			return false, nil
		}
	}
	return true, nil
}

// Resource deadline admission is job-only and independent of both the retained
// not-before gate and crash credit. Keep its alternate coordinates on recovery.
func resourceDeadlineDue(row jobRow, now time.Time) bool {
	return len(row.resourceResume) > 0 && row.alternateRoute != nil && row.alternateRoute.TaskType == "" && row.alternateAtNS.Valid && !timeFromNS(row.alternateAtNS.Int64).After(now)
}

func effectiveNextRoute(row jobRow, now time.Time) (route jobdb.Route, alternateFired bool) {
	if row.alternateRoute != nil && row.alternateAtNS.Valid {
		if !timeFromNS(row.alternateAtNS.Int64).After(now) {
			return *row.alternateRoute, true
		}
	}
	return row.nextRoute, false
}

func leaseDurationOrDefault(d time.Duration) time.Duration {
	if d <= 0 {
		return defaultRemoteLeaseDuration
	}
	return d
}

func nullableJSON(raw json.RawMessage) any {
	if raw == nil {
		return nil
	}
	return []byte(raw)
}
func (r *Runtime) updateClientPayloadTx(ctx context.Context, tx *sql.Tx, row jobRow, u *jobdb.ClientPayloadUpdate) error {
	value, rev, err := clientpayload.Apply(row.clientPayload, row.clientPayloadRevision, u)
	if err != nil {
		return err
	}
	if u == nil {
		return nil
	}
	_, err = tx.ExecContext(ctx, "UPDATE jobdb_jobs SET client_payload=?,client_payload_revision=? WHERE tenant_id=? AND job_id=?", nullableJSON(value), rev, row.tenantID, row.jobID)
	return err
}
