package sqlite

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/internal/goalstate"
)

const supersededTable = "jobdb_superseded"
const handoffReceiptTable = "jobdb_handoff_receipts"

const supersededSchema = `CREATE TABLE jobdb_superseded (
 tenant_id TEXT NOT NULL, job_id TEXT NOT NULL, replacement_id TEXT NOT NULL,
 PRIMARY KEY(tenant_id, job_id)
)`

const handoffReceiptSchema = `CREATE TABLE jobdb_handoff_receipts (
 tenant_id TEXT NOT NULL, job_id TEXT NOT NULL, request_id TEXT,
 previous_id TEXT NOT NULL, principal TEXT NOT NULL, outcome TEXT NOT NULL DEFAULT '',
 PRIMARY KEY(tenant_id, job_id), UNIQUE(tenant_id, request_id)
)`

func ensureSupersessionSchema(ctx context.Context, tx *sql.Tx) error {
	present := 0
	for _, table := range []struct{ name, ddl string }{{supersededTable, supersededSchema}, {handoffReceiptTable, handoffReceiptSchema}} {
		var kind, definition string
		err := tx.QueryRowContext(ctx, `SELECT type,sql FROM sqlite_schema WHERE name=?`, table.name).Scan(&kind, &definition)
		if errors.Is(err, sql.ErrNoRows) {
			continue
		}
		if err != nil {
			return err
		}
		if kind != "table" || !validateJobMetadataSchema(definition, table.ddl) {
			return fmt.Errorf("SQLite: inconsistent schema %s", table.name)
		}
		present++
	}
	switch present {
	case 0:
		_, err := tx.ExecContext(ctx, supersededSchema+";"+handoffReceiptSchema)
		return err
	case 2:
		return nil
	default:
		return fmt.Errorf("SQLite: incomplete supersession schema")
	}
}

type handoffStore struct{ *Runtime }

func (r *Runtime) SupportsJobSupersession() bool { return true }

func (store handoffStore) LoadHandoff(ctx context.Context, key jobdb.JobKey, requestID string) (goalstate.HandoffReceipt, error) {
	if requestID == "" {
		if receipt, err := loadCreationHandoff(ctx, store.db, key); err != nil || receipt.Key.JobId != "" {
			return receipt, err
		}
	}
	return loadHandoff(ctx, store.db, key, requestID)
}

func loadHandoff(ctx context.Context, db queryer, key jobdb.JobKey, requestID string) (goalstate.HandoffReceipt, error) {
	var receipt goalstate.HandoffReceipt
	receipt.Key.TenantId = key.TenantId
	const base = `SELECT job_id,previous_id,principal,outcome FROM jobdb_handoff_receipts WHERE tenant_id=? AND `
	scan := func(column, id string) error {
		return db.QueryRowContext(ctx, base+column, key.TenantId, id).Scan(&receipt.Key.JobId, &receipt.Intent.PreviousJobID, &receipt.Intent.Principal, &receipt.Status)
	}
	if requestID != "" {
		if err := scan("request_id=?", requestID); !errors.Is(err, sql.ErrNoRows) {
			return receipt, err
		}
	}
	if key.JobId == "" {
		return goalstate.HandoffReceipt{}, nil
	}
	if err := scan("job_id=?", key.JobId); !errors.Is(err, sql.ErrNoRows) {
		return receipt, err
	}
	return goalstate.HandoffReceipt{}, nil
}

func saveHandoff(ctx context.Context, tx *sql.Tx, key jobdb.JobKey, descriptor string, requestID sql.NullString) error {
	intent, err := goalstate.HandoffFromDescriptor(descriptor)
	if err != nil || intent.PreviousJobID == "" {
		return err
	}
	if _, err = goalstate.ValidateHandoffTarget(key, intent.PreviousJobID); err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO jobdb_handoff_receipts(tenant_id,job_id,request_id,previous_id,principal) VALUES(?,?,?,?,?)`, key.TenantId, key.JobId, requestID, intent.PreviousJobID, intent.Principal)
	return err
}

func visibleJob(ctx context.Context, db queryer, key jobdb.JobKey) error {
	var found int
	err := db.QueryRowContext(ctx, `SELECT 1 FROM jobdb_enabled_jobs WHERE tenant_id=? AND job_id=? AND hidden_at_ns IS NULL`, key.TenantId, key.JobId).Scan(&found)
	if errors.Is(err, sql.ErrNoRows) {
		return jobdb.ErrJobNotFound
	}
	return err
}

func (store handoffStore) VisibleJob(ctx context.Context, key jobdb.JobKey) error {
	return visibleJob(ctx, store.db, key)
}

func (store handoffStore) CancelHandoff(ctx context.Context, receipt goalstate.HandoffReceipt) (status jobdb.SupersedeStatus, err error) {
	previous := jobdb.JobKey{TenantId: receipt.Key.TenantId, JobId: receipt.Intent.PreviousJobID}
	err = store.withWorkTx(ctx, previous.TenantId, jobdb.Route{}, func(tx *sql.Tx) error {
		current, err := loadCreationHandoff(ctx, tx, receipt.Key)
		bound := current.Key.JobId != ""
		if err == nil && !bound {
			current, err = loadHandoff(ctx, tx, receipt.Key, "")
		}
		if err != nil {
			return err
		}
		if current.Key != receipt.Key || current.Intent != receipt.Intent {
			return jobdb.ErrSubmissionReceiptUnavailable
		}
		if current.Status != "" {
			status = current.Status
			return nil
		}
		status, err = store.cancelJobTx(ctx, tx, jobdb.CancelJobRequest{JobKey: previous, Superseded: receipt.Key.JobId, Reason: "superseded"})
		if err != nil {
			return err
		}
		if bound {
			_, err = tx.ExecContext(ctx, `UPDATE jobdb_jobs SET creation_handoff_outcome=? WHERE tenant_id=? AND job_id=?`, status, receipt.Key.TenantId, receipt.Key.JobId)
			return err
		}
		_, err = tx.ExecContext(ctx, `UPDATE jobdb_handoff_receipts SET outcome=? WHERE tenant_id=? AND job_id=?`, status, receipt.Key.TenantId, receipt.Key.JobId)
		return err
	})
	return
}

const supersededProjectionSQL = `COALESCE((SELECT s.replacement_id FROM jobdb_superseded s
 JOIN jobdb_enabled_jobs r ON r.tenant_id=s.tenant_id AND r.job_id=s.replacement_id AND r.hidden_at_ns IS NULL
 WHERE s.tenant_id=p.tenant_id AND s.job_id=p.job_id),'')`

func loadCreationHandoff(ctx context.Context, db queryer, key jobdb.JobKey) (goalstate.HandoffReceipt, error) {
	var factsRaw []byte
	var status jobdb.SupersedeStatus
	err := db.QueryRowContext(ctx, `SELECT creation_facts,creation_handoff_outcome FROM jobdb_enabled_jobs WHERE tenant_id=? AND job_id=? AND creation_facts IS NOT NULL`, key.TenantId, key.JobId).Scan(&factsRaw, &status)
	if errors.Is(err, sql.ErrNoRows) {
		return goalstate.HandoffReceipt{}, nil
	}
	if err != nil {
		return goalstate.HandoffReceipt{}, err
	}
	var facts creationFacts
	if err = json.Unmarshal(factsRaw, &facts); err != nil {
		return goalstate.HandoffReceipt{}, err
	}
	intent, err := goalstate.HandoffFromDescriptor(facts.Descriptor)
	if err != nil || intent.PreviousJobID == "" {
		return goalstate.HandoffReceipt{}, err
	}
	return goalstate.HandoffReceipt{Key: key, Intent: intent, Status: status}, nil
}
