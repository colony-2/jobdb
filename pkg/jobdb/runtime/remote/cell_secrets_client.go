package remote

import (
	"bytes"
	"context"
	"net/http"
	"net/url"
	"strings"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/internal/secretsutil"
)

var _ jobdb.CellSecretAdmin = (*Runtime)(nil)

func (r *Runtime) ListCellSecretOverrides(ctx context.Context, key jobdb.CellKey) ([]jobdb.CellSecretOverride, error) {
	var inventory secretsutil.CellAdminInventory
	if err := r.cellAdminRequest(ctx, key, "", http.MethodGet, nil, false, "", &inventory); err != nil {
		return nil, err
	}
	if inventory.Overrides == nil {
		return nil, jobdb.ErrSecretResolutionFailed
	}
	var previous string
	for _, item := range inventory.Overrides {
		if !validCellAdminMetadata(item, key) || item.Name <= previous {
			return nil, jobdb.ErrSecretResolutionFailed
		}
		previous = item.Name
	}
	return inventory.Overrides, nil
}

func (r *Runtime) SetCellSecretOverride(ctx context.Context, input jobdb.SetCellSecretOverrideRequest) (jobdb.CellSecretOverride, error) {
	raw, err := secretsutil.CellAdminWrite(input, jobdb.SecretLimits{}.WithDefaults().MaxResponseBytes)
	if err != nil {
		return jobdb.CellSecretOverride{}, err
	}
	var item jobdb.CellSecretOverride
	if err := r.cellAdminRequest(ctx, input.CellKey, input.Name, http.MethodPut, raw, input.IfAbsent, input.ExpectedRevision, &item); err != nil {
		return jobdb.CellSecretOverride{}, err
	}
	if !validCellAdminMetadata(item, input.CellKey) || item.Name != input.Name {
		return jobdb.CellSecretOverride{}, jobdb.ErrSecretResolutionFailed
	}
	return item, nil
}

func (r *Runtime) RemoveCellSecretOverride(ctx context.Context, input jobdb.RemoveCellSecretOverrideRequest) error {
	if err := secretsutil.CellAdminName(input.Name, input.ExpectedRevision, jobdb.SecretLimits{}.WithDefaults().MaxResponseBytes); err != nil {
		return err
	}
	return r.cellAdminRequest(ctx, input.CellKey, input.Name, http.MethodDelete, nil, false, input.ExpectedRevision, nil)
}

func validCellAdminMetadata(item jobdb.CellSecretOverride, key jobdb.CellKey) bool {
	return item.ProjectID == key.TenantID && item.CellID == key.CellID && secretsutil.CellAdminSegment(item.Name) && secretsutil.CellAdminRevision(item.Revision)
}

func cellAdminPathSegment(segment string) string {
	if segment == "." {
		return "%2E"
	}
	if segment == ".." {
		return "%2E%2E"
	}
	return url.PathEscape(segment)
}

func (r *Runtime) cellAdminRequest(ctx context.Context, key jobdb.CellKey, name, method string, body []byte, ifAbsent bool, revision string, result any) error {
	limits := jobdb.SecretLimits{}.WithDefaults()
	if !secretsutil.CellAdminSegment(key.TenantID) || !secretsutil.CellAdminSegment(key.CellID) {
		return jobdb.ErrInvalidSecretRequest
	}
	if err := secretsutil.CellAdminBound(int64(len(key.TenantID))+int64(len(key.CellID)), limits.MaxResponseBytes); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, limits.LookupTimeout)
	defer cancel()
	target := strings.TrimRight(r.raw.Server, "/") + "/v1/projects/" + cellAdminPathSegment(key.TenantID) + "/cells/" + cellAdminPathSegment(key.CellID) + "/secret-overrides"
	if method != http.MethodGet {
		target += "/" + cellAdminPathSegment(name)
	}
	req, err := http.NewRequestWithContext(ctx, method, target, bytes.NewReader(body))
	if err != nil {
		return jobdb.ErrInvalidSecretRequest
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if ifAbsent {
		req.Header.Set("If-None-Match", "*")
	}
	if revision != "" {
		req.Header.Set("If-Match", `"`+revision+`"`)
	}
	resp, err := r.delegations.restricted.Do(req)
	if err != nil {
		return secretsutil.SafeError(err)
	}
	defer resp.Body.Close()
	switch resp.StatusCode {
	case http.StatusOK:
		if result == nil || secretsutil.ReadJSON(resp.Body, limits.MaxResponseBytes, result) != nil {
			return jobdb.ErrSecretResolutionFailed
		}
		if item, ok := result.(*jobdb.CellSecretOverride); ok && (len(resp.Header.Values("ETag")) != 1 || resp.Header.Get("ETag") != `"`+item.Revision+`"`) {
			return jobdb.ErrSecretResolutionFailed
		}
		return nil
	case http.StatusNoContent:
		if result == nil {
			return nil
		}
	case http.StatusUnauthorized, http.StatusForbidden:
		return jobdb.ErrCellSecretAdminDenied
	case http.StatusNotFound:
		return jobdb.ErrCellNotFound
	case http.StatusPreconditionFailed:
		return jobdb.ErrCellSecretPreconditionFailed
	case http.StatusNotImplemented:
		return jobdb.ErrCellSecretAdminUnsupported
	case http.StatusRequestTimeout:
		return jobdb.ErrSecretsUnavailable
	case http.StatusBadRequest, http.StatusRequestEntityTooLarge, http.StatusServiceUnavailable:
		return secretsutil.StatusError(resp.StatusCode)
	}
	return jobdb.ErrSecretResolutionFailed
}
