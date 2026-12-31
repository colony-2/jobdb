package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb"
	runtimecore "github.com/colony-2/jobdb/pkg/jobdb/runtime/core"
)

const commentInvocationSchema = `CREATE TABLE IF NOT EXISTS jobdb_comment_invocations (
	tenant_id TEXT NOT NULL, job_id TEXT NOT NULL, namespace TEXT NOT NULL,
	lease_id TEXT NOT NULL, worker_id TEXT NOT NULL, invocation_id TEXT NOT NULL,
	expires_at_ns INTEGER NOT NULL,
	PRIMARY KEY (tenant_id,job_id,namespace,lease_id,worker_id,invocation_id),
	FOREIGN KEY (tenant_id,job_id) REFERENCES jobdb_jobs(tenant_id,job_id) ON DELETE CASCADE
) WITHOUT ROWID`

const commentInvocationIdentity = `tenant_id=? AND job_id=? AND namespace=? AND lease_id=? AND worker_id=? AND invocation_id=?`

const commentInvocationExists = `SELECT EXISTS (SELECT 1 FROM sqlite_schema WHERE type='table' AND name='jobdb_comment_invocations')`

var _ runtimecore.InterludeInvocationStore = (*Runtime)(nil)

func commentInvocationArgs(binding runtimecore.InterludeInvocationBinding) []any {
	return []any{binding.JobKey.TenantId, binding.JobKey.JobId, binding.Namespace, binding.LeaseID, binding.WorkerID, binding.ID}
}

func (r *Runtime) UpdateInterludeInvocation(ctx context.Context, binding runtimecore.InterludeInvocationBinding, action runtimecore.InterludeInvocationAction, expiry time.Time) error {
	return r.withTx(ctx, func(tx *sql.Tx) error {
		args := commentInvocationArgs(binding)
		if action == runtimecore.RevokeInterludeInvocation {
			var exists bool
			if err := tx.QueryRowContext(ctx, commentInvocationExists).Scan(&exists); err != nil || !exists {
				return err
			}
			_, err := tx.ExecContext(ctx, `DELETE FROM jobdb_comment_invocations WHERE `+commentInvocationIdentity, args...)
			return err
		}
		if binding.WorkerID == "" || binding.Namespace == "" || binding.ID == "" {
			return jobdb.ErrInvalidInterlude
		}
		row, err := r.loadJobRowTx(ctx, tx, binding.JobKey)
		if err != nil {
			return err
		}
		now := r.now()
		if !expiry.After(now) {
			return jobdb.ErrLeasePermissionDenied
		}
		if err := validateLeaseRow(row, binding.LeaseID, binding.WorkerID, now); err != nil {
			return err
		}
		switch action {
		case runtimecore.RegisterInterludeInvocation:
			if _, err := tx.ExecContext(ctx, commentInvocationSchema); err != nil {
				return err
			}
			if _, err := tx.ExecContext(ctx, `DELETE FROM jobdb_comment_invocations WHERE tenant_id=? AND job_id=? AND expires_at_ns<=?`, binding.JobKey.TenantId, binding.JobKey.JobId, now.UnixNano()); err != nil {
				return err
			}
			_, err := tx.ExecContext(ctx, `INSERT INTO jobdb_comment_invocations (tenant_id,job_id,namespace,lease_id,worker_id,invocation_id,expires_at_ns) VALUES(?,?,?,?,?,?,?)`, append(args, expiry.UnixNano())...)
			return err
		case runtimecore.RefreshInterludeInvocation:
			var exists bool
			if err := tx.QueryRowContext(ctx, commentInvocationExists).Scan(&exists); err != nil {
				return err
			}
			if !exists {
				return jobdb.ErrLeasePermissionDenied
			}
			updated, err := tx.ExecContext(ctx, `UPDATE jobdb_comment_invocations SET expires_at_ns=MAX(expires_at_ns,?) WHERE `+commentInvocationIdentity+` AND expires_at_ns>?`, append(append([]any{expiry.UnixNano()}, args...), now.UnixNano())...)
			if err != nil {
				return err
			}
			count, err := updated.RowsAffected()
			if err == nil && count == 0 {
				return jobdb.ErrLeasePermissionDenied
			}
			return err
		default:
			return jobdb.ErrInvalidInterlude
		}
	})
}

func (r *Runtime) ValidateInterludeInvocation(ctx context.Context, binding runtimecore.InterludeInvocationBinding) error {
	tx, err := r.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var exists bool
	if err := tx.QueryRowContext(ctx, commentInvocationExists).Scan(&exists); err != nil {
		return err
	}
	if !exists {
		return jobdb.ErrLeasePermissionDenied
	}
	var expiresNS int64
	err = tx.QueryRowContext(ctx, `SELECT expires_at_ns FROM jobdb_comment_invocations WHERE `+commentInvocationIdentity, commentInvocationArgs(binding)...).Scan(&expiresNS)
	if errors.Is(err, sql.ErrNoRows) || err == nil && expiresNS <= r.now().UnixNano() {
		return jobdb.ErrLeasePermissionDenied
	}
	return err
}
