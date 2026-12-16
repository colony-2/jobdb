package configstate

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"unicode/utf8"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/clientpayload"
	"github.com/colony-2/jobdb/pkg/jobdb/configuration"
	"github.com/colony-2/jobdb/pkg/jobdb/internal/leaseauth"
	"github.com/segmentio/ksuid"
)

func digest(parts ...string) string {
	raw, _ := json.Marshal(parts)
	return fmt.Sprintf("cfg-%x", sha256.Sum256(raw))
}

func Empty(scope, tenant, id string) jobdb.ConfigurationSnapshot {
	return jobdb.ConfigurationSnapshot{Revision: digest("initial", scope, tenant, id), Values: map[string]json.RawMessage{}}
}

func Effective(tenant, cell jobdb.ConfigurationSnapshot, limits jobdb.ConfigurationLimits) (jobdb.ConfigurationSnapshot, error) {
	if len(cell.Values) == 0 {
		return tenant, configuration.ValidateSnapshot(tenant, limits)
	}
	result := configuration.Clone(tenant)
	result.Revision = digest("effective", tenant.Revision, cell.Revision)
	for name, value := range cell.Values {
		result.Values[name] = append(json.RawMessage(nil), value...)
	}
	return result, configuration.ValidateSnapshot(result, limits)
}

func AuthorizeCell(ctx context.Context, key jobdb.CellKey, action jobdb.TenantConfigurationAction, projects jobdb.ProjectAdmission) error {
	if err := authorize(ctx, key.TenantID, action); err != nil {
		return err
	}
	if configuration.ValidateTenant(key.TenantID) != nil || key.CellID == "" || !utf8.ValidString(key.CellID) {
		return jobdb.ErrInvalidConfigurationRequest
	}
	if action != jobdb.TenantConfigurationRead {
		return jobdb.RequireProjectWrite(ctx, projects, key.TenantID)
	}
	return nil
}

func AuthorizeNamedCellRead(ctx context.Context, tenant, name string, projects jobdb.ProjectExistence) error {
	if err := authorize(ctx, tenant, jobdb.TenantConfigurationRead); err != nil {
		return err
	}
	if configuration.ValidateTenant(tenant) != nil || jobdb.ValidateCellName(name) != nil {
		return jobdb.ErrInvalidConfigurationRequest
	}
	return configuration.SafeError(projects.CheckProject(ctx, tenant))
}

func authorize(ctx context.Context, tenant string, action jobdb.TenantConfigurationAction) error {
	if _, leased := leaseauth.ClaimsFromContext(ctx); leased {
		return jobdb.ErrConfigurationForbidden
	}
	return jobdb.AuthorizeTenantConfigurationAction(ctx, tenant, action)
}

type CellChange struct {
	Name             string
	Value            json.RawMessage
	Remove           bool
	ExpectedRevision string
}

func ValidateChange(change CellChange, limits jobdb.ConfigurationLimits) error {
	if change.ExpectedRevision == "" {
		return jobdb.ErrConfigurationConditionRequired
	}
	if !configuration.ValidateRevision(change.ExpectedRevision) || change.Name == "" || !utf8.ValidString(change.Name) {
		return jobdb.ErrInvalidConfigurationRequest
	}
	if len(change.Name)+len(change.Value) > limits.WithDefaults().MaxRequestBytes {
		return jobdb.ErrConfigurationTooLarge
	}
	if change.Remove {
		if len(change.Value) != 0 {
			return jobdb.ErrInvalidConfigurationRequest
		}
		return nil
	}
	if err := configuration.ValidateName(change.Name, limits); err != nil {
		return err
	}
	return configuration.ValidateValue(change.Value, limits)
}

func ValidateWriteSnapshot(snapshot jobdb.ConfigurationSnapshot, limits jobdb.ConfigurationLimits) error {
	err := configuration.ValidateSnapshot(snapshot, limits)
	if errors.Is(err, jobdb.ErrConfigurationReadTooLarge) {
		return jobdb.ErrConfigurationTooLarge
	}
	return err
}

func Apply(current jobdb.ConfigurationSnapshot, change CellChange, limits jobdb.ConfigurationLimits) (jobdb.ConfigurationSnapshot, error) {
	if current.Revision != change.ExpectedRevision {
		return jobdb.ConfigurationSnapshot{}, jobdb.ErrConfigurationRevisionMismatch
	}
	previous, exists := current.Values[change.Name]
	if change.Remove && !exists {
		return current, nil
	}
	if !change.Remove && exists {
		previousDigest, err := clientpayload.DigestWithLimit(previous, len(previous))
		if err != nil {
			return jobdb.ConfigurationSnapshot{}, jobdb.ErrConfigurationFailed
		}
		nextDigest, _ := clientpayload.DigestWithLimit(change.Value, len(change.Value))
		if previousDigest == nextDigest {
			return current, nil
		}
	}
	next := configuration.Clone(current)
	next.Revision = "cfg-" + ksuid.New().String()
	if change.Remove {
		delete(next.Values, change.Name)
		return next, nil
	}
	var compact bytes.Buffer
	if err := json.Compact(&compact, change.Value); err != nil {
		return jobdb.ConfigurationSnapshot{}, jobdb.ErrInvalidConfigurationRequest
	}
	next.Values[change.Name] = compact.Bytes()
	return next, ValidateWriteSnapshot(next, limits)
}
