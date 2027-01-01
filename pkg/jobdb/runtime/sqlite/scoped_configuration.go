package sqlite

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/configuration"
	"github.com/colony-2/jobdb/pkg/jobdb/provider/configstate"
	"github.com/colony-2/jobdb/pkg/jobdb/provider/configurationbroker"
)

const cellConfigurationTable = "jobdb_cell_configuration"

const cellConfigurationSchema = `CREATE TABLE ` + cellConfigurationTable + ` (
 tenant_id TEXT NOT NULL, cell_id TEXT NOT NULL, snapshot BLOB NOT NULL,
 PRIMARY KEY (tenant_id,cell_id),
 FOREIGN KEY (tenant_id,cell_id) REFERENCES jobdb_cells(tenant_id,cell_id)
)`

func ensureCellConfigurationSchema(ctx context.Context, tx *sql.Tx) error {
	var definition string
	err := tx.QueryRowContext(ctx, `SELECT sql FROM sqlite_schema WHERE name=? AND type='table'`, cellConfigurationTable).Scan(&definition)
	if errors.Is(err, sql.ErrNoRows) {
		_, err = tx.ExecContext(ctx, cellConfigurationSchema)
		return err
	}
	if err != nil {
		return err
	}
	if !validateJobMetadataSchema(definition, cellConfigurationSchema) {
		return fmt.Errorf("SQLite: inconsistent schema %s", cellConfigurationTable)
	}
	return nil
}

var (
	_ jobdb.CellConfigurationAdmin = (*Runtime)(nil)
)

func readConfigurationRow(row *sql.Row) (jobdb.ConfigurationSnapshot, error) {
	var raw []byte
	if err := row.Scan(&raw); err != nil {
		return jobdb.ConfigurationSnapshot{}, err
	}
	return decodeConfigurationRow(raw, len(raw))
}

func decodeConfigurationRow(raw []byte, limit int) (jobdb.ConfigurationSnapshot, error) {
	if len(raw) > limit {
		return jobdb.ConfigurationSnapshot{}, jobdb.ErrConfigurationReadTooLarge
	}
	var snapshot jobdb.ConfigurationSnapshot
	if err := configuration.ReadJSON(bytes.NewReader(raw), len(raw), &snapshot); err != nil || snapshot.Values == nil || !configuration.ValidateRevision(snapshot.Revision) {
		return jobdb.ConfigurationSnapshot{}, jobdb.ErrConfigurationFailed
	}
	return snapshot, nil
}

type configurationQueryer interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

func readCellConfiguration(ctx context.Context, query configurationQueryer, key jobdb.CellKey) (jobdb.ConfigurationSnapshot, error) {
	snapshot, err := readConfigurationRow(query.QueryRowContext(ctx, `SELECT snapshot FROM jobdb_cell_configuration WHERE tenant_id=? AND cell_id=?`, key.TenantID, key.CellID))
	if errors.Is(err, sql.ErrNoRows) {
		return configstate.Empty("cell", key.TenantID, key.CellID), nil
	}
	return snapshot, err
}

func (r *Runtime) GetCellConfiguration(ctx context.Context, key jobdb.CellKey) (jobdb.ConfigurationSnapshot, error) {
	return r.cellConfiguration(ctx, key, jobdb.TenantConfigurationRead, configstate.CellChange{})
}

// GetNamedCellConfiguration reads the local or effective view by retained name.
func (r *Runtime) GetNamedCellConfiguration(ctx context.Context, tenant, name string, localOnly bool) (jobdb.ConfigurationSnapshot, error) {
	limits := r.ConfigurationLimits()
	ctx, cancel := context.WithTimeout(ctxOrBackground(ctx), limits.ReadTimeout)
	defer cancel()
	if err := configstate.AuthorizeNamedCellRead(ctx, tenant, name, r); err != nil {
		return jobdb.ConfigurationSnapshot{}, err
	}
	if !localOnly && (r.configurationStore == nil || r.Store != r.configurationStore) {
		return jobdb.ConfigurationSnapshot{}, jobdb.ErrScopedConfigurationUnsupported
	}

	const lookup = ` FROM jobdb_cell_names AS n
	 JOIN jobdb_cells AS c ON c.tenant_id=n.tenant_id AND c.cell_id=n.cell_id
	 LEFT JOIN jobdb_cell_configuration AS local ON local.tenant_id=c.tenant_id AND local.cell_id=c.cell_id`
	const filter = ` WHERE n.tenant_id=? AND n.name=?`
	var cellID string
	var cellRaw, tenantRaw sql.Null[[]byte]
	var err error
	bound := int64(limits.MaxSnapshotBytes) + 1
	if localOnly {
		err = r.db.QueryRowContext(ctx, `SELECT c.cell_id, substr(local.snapshot, 1, ?)`+lookup+filter,
			bound, tenant, name).Scan(&cellID, &cellRaw)
	} else {
		err = r.db.QueryRowContext(ctx, `SELECT c.cell_id, substr(local.snapshot, 1, ?), substr(defaults.snapshot, 1, ?)`+lookup+
			` LEFT JOIN jobdb_configuration AS defaults ON defaults.tenant_id=c.tenant_id`+filter,
			bound, bound, tenant, name).Scan(&cellID, &cellRaw, &tenantRaw)
	}
	if errors.Is(err, sql.ErrNoRows) {
		return jobdb.ConfigurationSnapshot{}, jobdb.ErrCellNotFound
	}
	if err != nil {
		return jobdb.ConfigurationSnapshot{}, configuration.SafeError(err)
	}
	local := configstate.Empty("cell", tenant, cellID)
	if cellRaw.Valid {
		local, err = decodeConfigurationRow(cellRaw.V, limits.MaxSnapshotBytes)
		if err != nil {
			return jobdb.ConfigurationSnapshot{}, err
		}
	}
	if localOnly {
		return local, configuration.ValidateSnapshot(local, limits)
	}
	defaults := configuration.Empty()
	if tenantRaw.Valid {
		defaults, err = decodeConfigurationRow(tenantRaw.V, limits.MaxSnapshotBytes)
		if err != nil {
			return jobdb.ConfigurationSnapshot{}, err
		}
	}
	if err := configuration.ValidateSnapshot(defaults, limits); err != nil {
		return jobdb.ConfigurationSnapshot{}, err
	}
	return configstate.Effective(defaults, local, limits)
}

func (r *Runtime) SetCellConfigurationValue(ctx context.Context, req jobdb.SetCellConfigurationValueRequest) (string, error) {
	snapshot, err := r.cellConfiguration(ctx, req.CellKey, jobdb.TenantConfigurationSet, configstate.CellChange{Name: req.Name, Value: req.Value, ExpectedRevision: req.ExpectedRevision})
	return snapshot.Revision, err
}

func (r *Runtime) RemoveCellConfigurationValue(ctx context.Context, req jobdb.RemoveCellConfigurationValueRequest) (string, error) {
	snapshot, err := r.cellConfiguration(ctx, req.CellKey, jobdb.TenantConfigurationRemove, configstate.CellChange{Name: req.Name, Remove: true, ExpectedRevision: req.ExpectedRevision})
	return snapshot.Revision, err
}

func (r *Runtime) cellConfiguration(ctx context.Context, key jobdb.CellKey, action jobdb.TenantConfigurationAction, change configstate.CellChange) (jobdb.ConfigurationSnapshot, error) {
	ctx, cancel := context.WithTimeout(ctxOrBackground(ctx), r.ConfigurationLimits().ReadTimeout)
	defer cancel()
	if err := configstate.AuthorizeCell(ctx, key, action, r.projects); err != nil {
		return jobdb.ConfigurationSnapshot{}, err
	}
	write := action != jobdb.TenantConfigurationRead
	if write {
		if err := configstate.ValidateChange(change, r.ConfigurationLimits()); err != nil {
			return jobdb.ConfigurationSnapshot{}, err
		}
	}
	var result jobdb.ConfigurationSnapshot
	transact := r.withReadTx
	if write {
		transact = r.withTx
	}
	err := transact(ctx, func(tx *sql.Tx) error {
		var exists int
		if err := tx.QueryRowContext(ctx, `SELECT 1 FROM jobdb_cells WHERE tenant_id=? AND cell_id=?`, key.TenantID, key.CellID).Scan(&exists); errors.Is(err, sql.ErrNoRows) {
			return jobdb.ErrCellNotFound
		} else if err != nil {
			return err
		}
		current, err := readCellConfiguration(ctx, tx, key)
		if err != nil {
			return err
		}
		if !write {
			result = current
			return configuration.ValidateSnapshot(current, r.ConfigurationLimits())
		}
		result, err = configstate.Apply(current, change, r.ConfigurationLimits())
		if err != nil || result.Revision == current.Revision {
			return err
		}
		raw, err := json.Marshal(result)
		if err != nil {
			return err
		}
		_, err = tx.ExecContext(ctx, `INSERT INTO jobdb_cell_configuration(tenant_id,cell_id,snapshot) VALUES(?,?,?) ON CONFLICT(tenant_id,cell_id) DO UPDATE SET snapshot=excluded.snapshot`, key.TenantID, key.CellID, raw)
		return err
	})
	if err != nil {
		return jobdb.ConfigurationSnapshot{}, configuration.SafeError(err)
	}
	return result, nil
}

func (r *Runtime) getConfiguration(ctx context.Context, access configurationbroker.Access) (jobdb.ConfigurationSnapshot, error) {
	ctx, cancel := access.ReadContext(ctx, r.ConfigurationLimits().ReadTimeout)
	defer cancel()
	row, err := r.validateConfigurationLease(ctx, access)
	if err != nil {
		return jobdb.ConfigurationSnapshot{}, configuration.SafeError(err)
	}
	leaseExpiry := timeFromNS(row.leaseExpiresAtNS.Int64)
	readCtx, cancelRead := context.WithDeadline(ctx, leaseExpiry)
	defer cancelRead()
	tenant, err := r.GetTenantConfiguration(readCtx, access.JobKey.TenantId)
	var result jobdb.ConfigurationSnapshot
	if err == nil {
		var local jobdb.ConfigurationSnapshot
		if row.cell.CellID != "" {
			local, err = readCellConfiguration(readCtx, r.db, jobdb.CellKey{TenantID: access.JobKey.TenantId, CellID: row.cell.CellID})
		}
		if err == nil {
			result, err = configstate.Effective(tenant, local, r.ConfigurationLimits())
		}
	}
	_, leaseErr := r.validateConfigurationLease(readCtx, access)
	now := r.now()
	if !access.TokenExpiry.After(now) || !leaseExpiry.After(now) || errors.Is(leaseErr, jobdb.ErrExecutionLeaseLost) {
		return jobdb.ConfigurationSnapshot{}, jobdb.ErrExecutionLeaseLost
	}
	if deadlineErr := readCtx.Err(); deadlineErr != nil {
		err = deadlineErr
	} else if err == nil {
		err = leaseErr
	}
	if err != nil {
		return jobdb.ConfigurationSnapshot{}, configuration.SafeError(err)
	}
	return result, nil
}

func (r *Runtime) validateConfigurationLease(ctx context.Context, access configurationbroker.Access) (jobRow, error) {
	if access.LeaseID == "" || access.WorkerID == "" || !access.TokenExpiry.After(r.now()) {
		return jobRow{}, jobdb.ErrExecutionLeaseLost
	}
	row, err := r.validateLease(ctx, access.JobKey, access.LeaseID, access.WorkerID)
	if errors.Is(err, jobdb.ErrJobNotFound) || !access.TokenExpiry.After(r.now()) {
		return jobRow{}, jobdb.ErrExecutionLeaseLost
	}
	return row, err
}
