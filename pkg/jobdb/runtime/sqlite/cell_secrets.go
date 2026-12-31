package sqlite

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/provider/secretsutil"
	sqlitesecrets "github.com/colony-2/jobdb/pkg/jobdb/runtime/sqlite/secretstore"
	providers "github.com/colony-2/jobdb/pkg/jobdb/secrets/providers"
)

// CellSecretBinding pairs an ordered collection with its first SQLite store.
// The caller retains ownership of all stores and providers.
type CellSecretBinding struct {
	provider *providers.Collection
	store    *sqlitesecrets.Store
}

// NewCellSecretBinding enables overrides on the named first member only.
func NewCellSecretBinding(id string, members []providers.Member, options providers.Options) (*CellSecretBinding, error) {
	if len(members) == 0 || members[0].ID != id {
		return nil, errors.New("cell secret administration requires the first provider")
	}
	store, ok := members[0].Provider.(*sqlitesecrets.Store)
	if !ok || store == nil {
		return nil, errors.New("cell secret administration requires a SQLite provider")
	}
	bound := append([]providers.Member(nil), members...)
	bound[0].Provider = store.OverrideProvider()
	collection, err := providers.New(bound, options)
	if err != nil {
		return nil, err
	}
	return &CellSecretBinding{provider: collection, store: store}, nil
}

func validateCellSecretBinding(provider jobdb.SecretProvider, binding *CellSecretBinding) error {
	if binding != nil && (provider != nil || binding.provider == nil || binding.store == nil) {
		return errors.New("invalid SQLite cell secret binding or conflicting secret provider")
	}
	return nil
}

// WithCellSecretBinding configures a paired collection instead of WithSecretProvider.
func WithCellSecretBinding(binding *CellSecretBinding) Option {
	return func(options *runtimeOptions) { options.cellSecretBinding = binding }
}

func (r *Runtime) bindCellSecrets(binding *CellSecretBinding) {
	switch {
	case binding != nil:
		r.secretProvider = binding.provider
		r.cellSecretStore = binding.store
	case r.devSecrets != nil:
		r.secretProvider = r.devSecrets.OverrideProvider()
		r.cellSecretStore = r.devSecrets
	}
}

var _ jobdb.CellSecretAdmin = (*Runtime)(nil)

func (r *Runtime) checkCellSecretAdmin(ctx context.Context, key jobdb.CellKey, operation jobdb.CellSecretAdminOperation) error {
	if err := jobdb.CheckCellSecretAdministration(ctx, key.TenantID, operation); err != nil {
		return err
	}
	if !secretsutil.CellAdminSegment(key.TenantID) || !secretsutil.CellAdminSegment(key.CellID) {
		return jobdb.ErrInvalidSecretRequest
	}
	limit := r.SecretResolutionLimits().MaxResponseBytes
	if err := secretsutil.CellAdminBound(int64(len(key.TenantID))+int64(len(key.CellID)), limit); err != nil {
		return err
	}
	if r.cellSecretStore == nil {
		return jobdb.ErrCellSecretAdminUnsupported
	}
	if err := r.CheckProject(ctx, key.TenantID); err != nil {
		return cellSecretProjectError(err)
	}
	var exists int
	err := r.db.QueryRowContext(ctx, `SELECT 1 FROM jobdb_cells WHERE tenant_id=? AND cell_id=?`, key.TenantID, key.CellID).Scan(&exists)
	if errors.Is(err, sql.ErrNoRows) {
		return jobdb.ErrCellNotFound
	}
	if err != nil {
		return secretsutil.SafeError(err)
	}
	return nil
}

func cellSecretProjectError(err error) error {
	switch {
	case errors.Is(err, jobdb.ErrProjectNotFound):
		return jobdb.ErrProjectNotFound
	case errors.Is(err, jobdb.ErrProjectAccessDenied):
		return jobdb.ErrCellSecretAdminDenied
	case errors.Is(err, jobdb.ErrProjectUnavailable):
		return jobdb.ErrSecretsUnavailable
	case errors.Is(err, jobdb.ErrInvalidProject):
		return jobdb.ErrInvalidSecretRequest
	default:
		return secretsutil.SafeError(err)
	}
}

func (r *Runtime) ListCellSecretOverrides(ctx context.Context, key jobdb.CellKey) ([]jobdb.CellSecretOverride, error) {
	ctx, cancel := context.WithTimeout(ctxOrBackground(ctx), r.SecretResolutionLimits().LookupTimeout)
	defer cancel()
	if err := r.checkCellSecretAdmin(ctx, key, jobdb.CellSecretInventory); err != nil {
		return nil, err
	}
	return r.cellSecretStore.ListOverrides(ctx, key)
}

func (r *Runtime) SetCellSecretOverride(ctx context.Context, req jobdb.SetCellSecretOverrideRequest) (jobdb.CellSecretOverride, error) {
	limits := r.SecretResolutionLimits()
	ctx, cancel := context.WithTimeout(ctxOrBackground(ctx), limits.LookupTimeout)
	defer cancel()
	if err := r.checkCellSecretAdmin(ctx, req.CellKey, jobdb.CellSecretEdit); err != nil {
		return jobdb.CellSecretOverride{}, err
	}
	if _, err := secretsutil.CellAdminWrite(req, limits.MaxResponseBytes); err != nil {
		return jobdb.CellSecretOverride{}, err
	}
	metadata, _ := json.Marshal(jobdb.CellSecretOverride{ProjectID: req.TenantID, CellID: req.CellID, Name: req.Name, Revision: strings.Repeat("0", 32)})
	if err := secretsutil.CellAdminBound(int64(len(metadata)), limits.MaxResponseBytes); err != nil {
		return jobdb.CellSecretOverride{}, err
	}
	if err := r.projects.AdmitWrite(ctx, req.TenantID); err != nil {
		return jobdb.CellSecretOverride{}, cellSecretProjectError(err)
	}
	return r.cellSecretStore.WriteOverride(ctx, req)
}

func (r *Runtime) RemoveCellSecretOverride(ctx context.Context, req jobdb.RemoveCellSecretOverrideRequest) error {
	limits := r.SecretResolutionLimits()
	ctx, cancel := context.WithTimeout(ctxOrBackground(ctx), limits.LookupTimeout)
	defer cancel()
	if err := r.checkCellSecretAdmin(ctx, req.CellKey, jobdb.CellSecretEdit); err != nil {
		return err
	}
	if err := secretsutil.CellAdminName(req.Name, req.ExpectedRevision, limits.MaxResponseBytes); err != nil {
		return err
	}
	if err := r.projects.AdmitWrite(ctx, req.TenantID); err != nil {
		return cellSecretProjectError(err)
	}
	return r.cellSecretStore.DeleteOverride(ctx, req)
}
