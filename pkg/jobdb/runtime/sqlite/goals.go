package sqlite

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/internal/goalstate"
	"github.com/colony-2/jobdb/pkg/jobdb/internal/waitstate"
	"github.com/colony-2/jobdb/pkg/jobdb/jobid"
)

type goalQuery interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
	ExecContext(context.Context, string, ...any) (sql.Result, error)
}
type goalStore struct {
	ctx context.Context
	q   goalQuery
}

func waitEngine(ctx context.Context, query goalQuery, now time.Time) waitstate.Engine {
	return waitstate.Engine{Store: goalStore{ctx, query}, Now: now}
}

func (s goalStore) ExactJob(key jobdb.JobKey) (waitstate.Job, error) {
	var job waitstate.Job
	err := s.q.QueryRowContext(s.ctx, `SELECT archived_at_ns IS NOT NULL,
		archived_at_ns IS NOT NULL AND coalesce(completion_status IN ('success','succeeded'),0)
		FROM jobdb_enabled_jobs WHERE tenant_id=? AND job_id=?`, key.TenantId, key.JobId).Scan(&job.Terminal, &job.Success)
	if errors.Is(err, sql.ErrNoRows) {
		return waitstate.Job{}, jobdb.ErrJobNotFound
	}
	return job, err
}
func (s goalStore) Wait(key jobdb.DependencyWaitKey) (waitstate.Record, error) {
	var raw []byte
	var w waitstate.Record
	err := s.q.QueryRowContext(s.ctx, `SELECT payload FROM jobdb_dependency_waits WHERE tenant_id=? AND job_id=? AND wait_id=?`, key.JobKey.TenantId, key.JobKey.JobId, key.WaitID).Scan(&raw)
	if err == sql.ErrNoRows {
		return w, jobdb.ErrDependencyWaitNotFound
	}
	if err != nil {
		return w, err
	}
	err = json.Unmarshal(raw, &w)
	return w, err
}
func (s goalStore) SaveWait(w waitstate.Record) error {
	raw, err := json.Marshal(w)
	if err != nil {
		return err
	}
	_, err = s.q.ExecContext(s.ctx, `INSERT INTO jobdb_dependency_waits(tenant_id,job_id,wait_id,state,payload) VALUES(?,?,?,?,?) ON CONFLICT(tenant_id,job_id,wait_id) DO UPDATE SET state=excluded.state,payload=excluded.payload`, w.JobKey.TenantId, w.JobKey.JobId, w.WaitID, string(w.State), raw)
	if err != nil {
		return err
	}
	_, err = s.q.ExecContext(s.ctx, `DELETE FROM jobdb_dependency_targets WHERE tenant_id=? AND job_id=? AND wait_id=?`, w.JobKey.TenantId, w.JobKey.JobId, w.WaitID)
	if err != nil {
		return err
	}
	if w.State != jobdb.DependencyPending {
		return nil
	}
	for _, d := range w.Dependencies {
		if d.State != jobdb.DependencyPending {
			continue
		}
		kind, id := targetParts(d.Target)
		_, err = s.q.ExecContext(s.ctx, `INSERT INTO jobdb_dependency_targets(tenant_id,job_id,wait_id,target_kind,target_id) VALUES(?,?,?,?,?)`, w.JobKey.TenantId, w.JobKey.JobId, w.WaitID, kind, id)
		if err != nil {
			return err
		}
	}
	return nil
}
func targetParts(t jobdb.DependencyTarget) (string, string) {
	if t.GoalID != "" {
		return "goal", t.GoalID
	}
	return "job", t.JobID
}
func (s goalStore) ConsumerWaits(key jobdb.JobKey) ([]waitstate.Record, error) {
	return s.waitQuery(`SELECT payload FROM jobdb_dependency_waits WHERE tenant_id=? AND job_id=? AND state='PENDING'`, key.TenantId, key.JobId)
}
func (s goalStore) TargetWaits(tenant string, target jobdb.DependencyTarget) ([]waitstate.Record, error) {
	kind, id := targetParts(target)
	return s.waitQuery(`SELECT w.payload FROM jobdb_dependency_targets t JOIN jobdb_dependency_waits w ON w.tenant_id=t.tenant_id AND w.job_id=t.job_id AND w.wait_id=t.wait_id WHERE t.tenant_id=? AND t.target_kind=? AND t.target_id=? ORDER BY w.job_id,w.wait_id`, tenant, kind, id)
}
func (s goalStore) waitQuery(query string, args ...any) ([]waitstate.Record, error) {
	rows, err := s.q.QueryContext(s.ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []waitstate.Record{}
	for rows.Next() {
		var raw []byte
		var w waitstate.Record
		if err = rows.Scan(&raw); err != nil {
			return nil, err
		}
		if err = json.Unmarshal(raw, &w); err != nil {
			return nil, err
		}
		out = append(out, w)
	}
	return out, rows.Err()
}

func (r *Runtime) GetDependencyWait(ctx context.Context, key jobdb.DependencyWaitKey) (jobdb.DependencyWaitInfo, error) {
	if err := jobdb.AuthorizeDependencyRead(ctx, key.JobKey); err != nil {
		return jobdb.DependencyWaitInfo{}, err
	}
	ctx = ctxOrBackground(ctx)
	// Read all target state at one snapshot and use a clock sampled before that
	// snapshot. A concurrent resolution cannot become a contradictory timeout.
	tx, err := r.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return jobdb.DependencyWaitInfo{}, err
	}
	defer tx.Rollback()
	engine := waitEngine(ctx, tx, time.Now().UTC())
	if _, err := engine.Store.ExactJob(key.JobKey); err != nil {
		return jobdb.DependencyWaitInfo{}, err
	}
	wait, err := engine.Store.Wait(key)
	if err != nil {
		return jobdb.DependencyWaitInfo{}, err
	}
	wait, err = engine.Evaluate(wait)
	return waitstate.ProjectReadable(ctx, wait), err
}
func (r *Runtime) goalHandle(ctx context.Context, key jobdb.JobKey) (jobdb.JobHandle, error) {
	j, err := r.loadJobRow(ctxOrBackground(ctx), key)
	if err != nil {
		return jobdb.JobHandle{}, submissionStorageError(err, "get_submitted_job", key, nil)
	}
	var name string
	if err = r.db.QueryRowContext(ctxOrBackground(ctx), "SELECT name FROM jobdb_cells WHERE tenant_id=? AND cell_id=?", key.TenantId, j.cell.CellID).Scan(&name); err != nil {
		return jobdb.JobHandle{}, submissionStorageError(err, "get_submitted_job", key, nil)
	}
	j.cell.Cell = name
	return j.cell.Handle(key), nil
}

func structuredWaitReady(ctx context.Context, q queryer, row jobRow, now time.Time) (bool, error) {
	if row.dependencyWaitID == "" {
		return true, nil
	}
	var raw []byte
	err := q.QueryRowContext(ctx, `SELECT payload FROM jobdb_dependency_waits WHERE tenant_id=? AND job_id=? AND wait_id=?`, row.tenantID, row.jobID, row.dependencyWaitID).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) {
		return false, jobdb.ErrDependencyWaitNotFound
	}
	if err != nil {
		return false, err
	}
	var w waitstate.Record
	if err = json.Unmarshal(raw, &w); err != nil {
		return false, err
	}
	return w.State != jobdb.DependencyPending || (w.Deadline != nil && !now.Before(*w.Deadline)), nil
}

const preparationRead = `(SELECT tenant_id,job_id,request_id,descriptor,cell_id,cell_name,cell_repo,0 AS retired
	FROM jobdb_job_preparations UNION ALL
	SELECT tenant_id,job_id,request_id,descriptor,cell_id,cell_name,cell_repo,share_goal FROM jobdb_goal_preparations)`

// PrepareJob reserves exact submission identities without publishing a job.
func (r *Runtime) PrepareJob(ctx context.Context, req goalstate.Preparation) (out goalstate.Prepared, err error) {
	if req.SelectedGoalID != "" {
		return out, jobdb.ErrPrimaryGoalSelectionUnsupported
	}
	if req.ShareGoal {
		return out, jobdb.ErrJobGoalSemanticsUnsupported
	}
	if err := jobdb.ValidateDependencies(req.Dependencies); err != nil {
		return out, err
	}
	if projectErr := jobdb.RequireProjectWrite(ctx, r.projects, req.Key.TenantId); projectErr != nil {
		var projectZero0 goalstate.Prepared
		return projectZero0, projectErr
	}

	if req, err = normalizeSubmissionAvailability(req); err != nil {
		return out, err
	}
	ctx = ctxOrBackground(ctx)
	err = r.withTx(ctx, func(tx *sql.Tx) error {
		if req.RequestID != "" {
			var id, descriptor string
			var shared bool
			err := tx.QueryRowContext(ctx, "SELECT job_id,descriptor,retired FROM "+preparationRead+" WHERE tenant_id=? AND request_id=?", req.Key.TenantId, req.RequestID).Scan(&id, &descriptor, &shared)
			if err == nil {
				if shared || !submissionDescriptorsEqual(descriptor, req.Descriptor) {
					return jobdb.NewExistingJobMismatchError("submission identity belongs to a different operation")
				}
				if req.Key.JobId != "" && req.Key.JobId != id {
					return jobdb.NewExistingJobMismatchError("destination differs")
				}
				req.Key.JobId = id
			} else if err != sql.ErrNoRows {
				return err
			}
		}
		var retired bool
		var created bool
		if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM jobdb_jobs WHERE tenant_id=? AND job_id=? AND creation_hash IS NOT NULL)`, req.Key.TenantId, req.Key.JobId).Scan(&created); err != nil {
			return err
		}
		if created {
			return jobdb.NewExistingJobMismatchError("destination belongs to an ordinary submission")
		}
		if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM jobdb_submission_receipts WHERE tenant_id=? AND job_id=?
			UNION ALL SELECT 1 FROM jobdb_goal_preparations WHERE tenant_id=? AND job_id=? AND share_goal=1)`, req.Key.TenantId, req.Key.JobId, req.Key.TenantId, req.Key.JobId).Scan(&retired); err != nil {
			return err
		}
		if retired {
			return jobdb.NewExistingJobMismatchError("submission identity belongs to a different operation")
		}
		target, e := r.prepareCell(ctx, tx, &req)
		if e != nil {
			return e
		}
		req.Target = target
		query := `SELECT job_id,descriptor,cell_id,cell_name,cell_repo FROM ` + preparationRead + ` WHERE tenant_id=? AND job_id=?`
		args := []any{req.Key.TenantId, req.Key.JobId}
		if req.RequestID != "" {
			query = `SELECT job_id,descriptor,cell_id,cell_name,cell_repo FROM ` + preparationRead + ` WHERE tenant_id=? AND request_id=?`
			args = []any{req.Key.TenantId, req.RequestID}
		}
		var id, descriptor string
		var old jobdb.ResolvedCell
		e = tx.QueryRowContext(ctx, query, args...).Scan(&id, &descriptor, &old.CellID, &old.Cell, &old.CellRepo)
		if e == nil {
			if old.CellRepo != target.CellRepo || old.CellID != target.CellID {
				return jobdb.NewExistingJobMismatchError("cell differs")
			}
			if !submissionDescriptorsEqual(descriptor, req.Descriptor) || (req.Key.JobId != "" && id != req.Key.JobId) {
				return goalstate.PreparationMismatch(descriptor, req.Descriptor)
			}
			out = goalstate.Prepared{Target: target, Key: jobdb.JobKey{TenantId: req.Key.TenantId, JobId: id}}
			var count int
			if e = tx.QueryRowContext(ctx, `SELECT count(*) FROM jobdb_jobs WHERE tenant_id=? AND job_id=?`, out.Key.TenantId, id).Scan(&count); e != nil {
				return e
			}
			out.Published = count != 0
			if !out.Published {
				var historical bool
				if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM jobdb_goal_preparations WHERE tenant_id=? AND job_id=?)`, out.Key.TenantId, id).Scan(&historical); err != nil {
					return err
				}
				if historical {
					return jobdb.NewExistingJobMismatchError("legacy destination is no longer published")
				}
			}
			return nil
		}
		if e != sql.ErrNoRows {
			return e
		}
		if req.Key.JobId == "" {
			req.Key.JobId = jobid.New()
		}
		if e = req.Key.Validate(); e != nil {
			return e
		}
		intent, e := goalstate.HandoffFromDescriptor(req.Descriptor)
		if e != nil {
			return e
		}
		if intent.PreviousJobID != "" {
			if _, e = goalstate.ValidateHandoffTarget(req.Key, intent.PreviousJobID); e != nil {
				return e
			}
			var existing int
			e = tx.QueryRowContext(ctx, `SELECT 1 FROM jobdb_jobs WHERE tenant_id=? AND job_id=?`, req.Key.TenantId, req.Key.JobId).Scan(&existing)
			if e == nil {
				return jobdb.NewExistingJobMismatchError("destination has no matching handoff intent")
			}
			if !errors.Is(e, sql.ErrNoRows) {
				return e
			}
		}
		if req.RequestID != "" {
			var previous string
			e = tx.QueryRowContext(ctx, `SELECT descriptor FROM `+preparationRead+` WHERE tenant_id=? AND job_id=?`, req.Key.TenantId, req.Key.JobId).Scan(&previous)
			if e == nil {
				return jobdb.NewExistingJobMismatchError("destination belongs to a different operation")
			}
			if e != sql.ErrNoRows {
				return e
			}
		}
		deps, e := json.Marshal(req.Dependencies)
		if e != nil {
			return e
		}
		var requestID any
		if req.RequestID != "" {
			requestID = req.RequestID
		}
		_, e = tx.ExecContext(ctx, `INSERT INTO jobdb_job_preparations(tenant_id,job_id,request_id,descriptor,requested_cell,requested_repo,cell_id,cell_name,cell_repo,parent_job_id,prior_job_id,dependencies) VALUES(?,?,?,?,?,?,?,?,?,?,?,?)`, req.Key.TenantId, req.Key.JobId, requestID, req.Descriptor, req.Cell, req.CellRepo, target.CellID, target.Cell, target.CellRepo, req.ParentJobID, req.PriorJobID, deps)
		if e != nil {
			return e
		}
		out = goalstate.Prepared{Target: target, Key: req.Key}
		return nil
	})
	return
}
func preparedDependencies(ctx context.Context, tx *sql.Tx, key jobdb.JobKey) ([]jobdb.Dependency, error) {
	var raw []byte
	err := tx.QueryRowContext(ctx, `SELECT dependencies FROM jobdb_job_preparations WHERE tenant_id=? AND job_id=?`, key.TenantId, key.JobId).Scan(&raw)
	if err != nil {
		return nil, err
	}
	var deps []jobdb.Dependency
	if len(raw) > 0 {
		if err = json.Unmarshal(raw, &deps); err != nil {
			return nil, err
		}
	}
	return deps, jobdb.ValidateDependencies(deps)
}

func placeholders(n int) string { return strings.TrimSuffix(strings.Repeat("?,", n), ",") }

func (r *Runtime) DiscardJobPreparation(ctx context.Context, key jobdb.JobKey) error {
	if projectErr := jobdb.RequireProjectWrite(ctx, r.projects, key.TenantId); projectErr != nil {
		return projectErr
	}

	return r.withTx(ctx, func(tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, `DELETE FROM jobdb_job_preparations WHERE tenant_id=? AND job_id=? AND NOT EXISTS(SELECT 1 FROM jobdb_jobs j WHERE j.tenant_id=? AND j.job_id=?)`, key.TenantId, key.JobId, key.TenantId, key.JobId)
		return err
	})
}
