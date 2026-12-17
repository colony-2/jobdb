package sqlitesecrets

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/internal/secretsutil"
)

// ListOverrides is a trusted storage primitive. Use jobdb.CellSecretAdmin for
// caller authorization and project membership checks.
func (store *Store) ListOverrides(ctx context.Context, key jobdb.CellKey) ([]jobdb.CellSecretOverride, error) {
	rows, err := store.db.QueryContext(ctx, `SELECT name, revision FROM cell_secret_overrides WHERE tenant_id=? AND cell_id=? ORDER BY name`, key.TenantID, key.CellID)
	if err != nil {
		return nil, storeError(err)
	}
	defer rows.Close()
	overrides := make([]jobdb.CellSecretOverride, 0)
	size := int64(len(`{"overrides":[]}`) + 1)
	for rows.Next() {
		item := jobdb.CellSecretOverride{ProjectID: key.TenantID, CellID: key.CellID}
		if err := rows.Scan(&item.Name, &item.Revision); err != nil {
			return nil, storeError(err)
		}
		if !secretsutil.CellAdminSegment(item.Name) || !secretsutil.CellAdminRevision(item.Revision) {
			return nil, jobdb.ErrSecretResolutionFailed
		}
		if err := secretsutil.CellAdminBound(int64(len(item.Name)), store.maxResponseBytes-size); err != nil {
			return nil, err
		}
		raw, _ := json.Marshal(item)
		if len(overrides) != 0 {
			size++
		}
		size += int64(len(raw))
		if err := secretsutil.CellAdminBound(size, store.maxResponseBytes); err != nil {
			return nil, err
		}
		overrides = append(overrides, item)
	}
	if err := rows.Err(); err != nil {
		return nil, storeError(err)
	}
	if err := secretsutil.CellAdminBound(size, store.maxResponseBytes); err != nil {
		return nil, err
	}
	return overrides, nil
}

// WriteOverride is a trusted, atomic storage primitive. Use jobdb.CellSecretAdmin
// for caller authorization, project membership and request validation.
func (store *Store) WriteOverride(ctx context.Context, req jobdb.SetCellSecretOverrideRequest) (jobdb.CellSecretOverride, error) {
	var random [16]byte
	if _, err := rand.Read(random[:]); err != nil {
		return jobdb.CellSecretOverride{}, jobdb.ErrSecretResolutionFailed
	}
	item := jobdb.CellSecretOverride{ProjectID: req.TenantID, CellID: req.CellID, Name: req.Name, Revision: hex.EncodeToString(random[:])}
	raw, err := json.Marshal(item)
	if err != nil {
		return jobdb.CellSecretOverride{}, jobdb.ErrSecretResolutionFailed
	}
	if err := secretsutil.CellAdminBound(int64(len(raw)), store.maxResponseBytes); err != nil {
		return jobdb.CellSecretOverride{}, err
	}
	var result sql.Result
	switch {
	case req.IfAbsent:
		result, err = store.db.ExecContext(ctx, `INSERT INTO cell_secret_overrides(tenant_id,cell_id,name,value,revision) VALUES(?,?,?,?,?) ON CONFLICT(tenant_id,cell_id,name) DO NOTHING`, req.TenantID, req.CellID, req.Name, req.Value, item.Revision)
	case req.ExpectedRevision != "":
		result, err = store.db.ExecContext(ctx, `UPDATE cell_secret_overrides SET value=?,revision=? WHERE tenant_id=? AND cell_id=? AND name=? AND revision=?`, req.Value, item.Revision, req.TenantID, req.CellID, req.Name, req.ExpectedRevision)
	default:
		result, err = store.db.ExecContext(ctx, `INSERT INTO cell_secret_overrides(tenant_id,cell_id,name,value,revision) VALUES(?,?,?,?,?) ON CONFLICT(tenant_id,cell_id,name) DO UPDATE SET value=excluded.value,revision=excluded.revision`, req.TenantID, req.CellID, req.Name, req.Value, item.Revision)
	}
	if err := overrideMutation(result, err, req.IfAbsent || req.ExpectedRevision != ""); err != nil {
		return jobdb.CellSecretOverride{}, err
	}
	return item, nil
}

// DeleteOverride is a trusted, atomic storage primitive, not an administrator API.
func (store *Store) DeleteOverride(ctx context.Context, req jobdb.RemoveCellSecretOverrideRequest) error {
	if req.ExpectedRevision == "" {
		_, err := store.db.ExecContext(ctx, `DELETE FROM cell_secret_overrides WHERE tenant_id=? AND cell_id=? AND name=?`, req.TenantID, req.CellID, req.Name)
		return storeError(err)
	}
	result, err := store.db.ExecContext(ctx, `DELETE FROM cell_secret_overrides WHERE tenant_id=? AND cell_id=? AND name=? AND revision=?`, req.TenantID, req.CellID, req.Name, req.ExpectedRevision)
	return overrideMutation(result, err, true)
}

func overrideMutation(result sql.Result, err error, conditional bool) error {
	if err != nil {
		return storeError(err)
	}
	if conditional {
		affected, err := result.RowsAffected()
		if err != nil {
			return storeError(err)
		}
		if affected == 0 {
			return jobdb.ErrCellSecretPreconditionFailed
		}
	}
	return nil
}
