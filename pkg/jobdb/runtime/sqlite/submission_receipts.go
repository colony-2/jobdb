package sqlite

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/colony-2/jobdb/pkg/jobdb"
)

// Kept independently of jobs and preparations, without cascading foreign keys:
// deleting public work or staging must never make a destination reusable.
const submissionReceiptSchemaSQL = `CREATE TABLE IF NOT EXISTS jobdb_submission_receipts (
 tenant_id TEXT NOT NULL, job_id TEXT NOT NULL,
 descriptor BLOB NOT NULL, requested_cell TEXT NOT NULL,
 goal_id TEXT NOT NULL, cell_id TEXT NOT NULL, cell_name TEXT NOT NULL, cell_repo TEXT NOT NULL,
 PRIMARY KEY(tenant_id,job_id)
);`

func saveExactPublication(ctx context.Context, tx *sql.Tx, key jobdb.JobKey) error {
	var descriptor, prior string
	var requestID sql.NullString
	if err := tx.QueryRowContext(ctx, `SELECT descriptor,request_id,prior_job_id FROM jobdb_job_preparations WHERE tenant_id=? AND job_id=?`, key.TenantId, key.JobId).Scan(&descriptor, &requestID, &prior); err != nil {
		return err
	}
	if prior != "" {
		kind, _, _, restart, err := migrationDescriptor(descriptor)
		if err != nil || kind != "restart" || restart.PriorJobKey != (jobdb.JobKey{TenantId: key.TenantId, JobId: prior}) {
			return fmt.Errorf("SQLite restart publication has inconsistent source evidence")
		}
		if err := saveRestartSource(ctx, tx, key, prior); err != nil {
			return err
		}
	}
	return saveHandoff(ctx, tx, key, descriptor, requestID)
}
