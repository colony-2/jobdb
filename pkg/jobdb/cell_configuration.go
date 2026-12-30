package jobdb

import (
	"context"
	"encoding/json"
	"errors"
)

var (
	ErrConfigurationForbidden         = errors.New("configuration access forbidden")
	ErrConfigurationConditionRequired = errors.New("configuration revision required")
	ErrScopedConfigurationUnsupported = errors.New("scoped configuration is unsupported")
)

type TenantConfigurationAction string

const (
	TenantConfigurationRead   TenantConfigurationAction = "read"
	TenantConfigurationSet    TenantConfigurationAction = "set"
	TenantConfigurationRemove TenantConfigurationAction = "remove"
)

type tenantConfigurationPolicyKey struct{}

// WithTenantConfigurationPolicy supplies a policy for consumers that explicitly
// call AuthorizeTenantConfigurationAction. The built-in HTTP handlers and
// SQLite/toy configuration backends do not consult it. Bind only verified
// tenant-config actions to exact immutable tenant IDs, not to request data,
// lease claims, project administration, or registry permissions.
func WithTenantConfigurationPolicy(ctx context.Context, permits func(string, TenantConfigurationAction) bool) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, tenantConfigurationPolicyKey{}, permits)
}

func AuthorizeTenantConfigurationAction(ctx context.Context, tenant string, action TenantConfigurationAction) error {
	if ctx != nil && tenant != "" {
		permits, _ := ctx.Value(tenantConfigurationPolicyKey{}).(func(string, TenantConfigurationAction) bool)
		if permits != nil && permits(tenant, action) {
			return nil
		}
	}
	return ErrConfigurationForbidden
}

type SetCellConfigurationValueRequest struct {
	CellKey
	Name             string
	Value            json.RawMessage
	ExpectedRevision string
}

type RemoveCellConfigurationValueRequest struct {
	CellKey
	Name             string
	ExpectedRevision string
}

// CellConfigurationAdmin operates on local overrides by immutable cell ID.
// The returned revision is local to the cell, not its effective configuration.
type CellConfigurationAdmin interface {
	GetCellConfiguration(context.Context, CellKey) (ConfigurationSnapshot, error)
	SetCellConfigurationValue(context.Context, SetCellConfigurationValueRequest) (string, error)
	RemoveCellConfigurationValue(context.Context, RemoveCellConfigurationValueRequest) (string, error)
}
