package remote

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/configuration"
	"github.com/colony-2/jobdb/pkg/jobdb/internal/leaseauth"
	"github.com/colony-2/jobdb/pkg/jobdb/internal/runtimeapi"
)

func isConfigurationPath(path string) bool {
	p := strings.Split(path, "/")
	if len(p) < 5 || p[1] != "v1" || p[2] != "tenants" && p[2] != "projects" {
		return false
	}
	return (len(p) == 5 || len(p) == 6) && p[4] == "configuration" ||
		(len(p) == 7 || len(p) == 8) && p[4] == "cells" && p[6] == "configuration" ||
		isNamedCellConfigurationPath(p) ||
		len(p) == 9 && p[4] == "jobs" && p[6] == "leases" && p[8] == "configuration"
}

func isNamedCellConfigurationPath(parts []string) bool {
	return len(parts) == 8 && parts[4] == "cells" && parts[5] == "by-name" && parts[7] == "configuration"
}
func (s *proxyServer) configurationLimits() jobdb.ConfigurationLimits {
	if r, ok := s.runtime.(interface {
		ConfigurationLimits() jobdb.ConfigurationLimits
	}); ok {
		return r.ConfigurationLimits().WithDefaults()
	}
	return (jobdb.ConfigurationLimits{}).WithDefaults()
}

// Validate before the generated handler decodes the body. This bounds memory,
// rejects duplicate keys and enforces absent-versus-null JSON values.
func (s *proxyServer) prepareConfigurationRequest(w http.ResponseWriter, r *http.Request) bool {
	w.Header().Set("Cache-Control", "no-store")
	fail := func(err error) bool { configuration.WriteError(w, err); return false }
	parts := strings.Split(r.URL.EscapedPath(), "/")
	namedCell := isNamedCellConfigurationPath(parts)
	if parts[4] == "cells" {
		bearer := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
		for _, auth := range r.Header.Values("Authorization") {
			fields := strings.Fields(auth)
			if len(fields) == 2 && strings.EqualFold(fields[0], "Bearer") && (isDelegationToken(fields[1]) || strings.HasPrefix(fields[1], ownerTokenPrefix)) {
				return fail(jobdb.ErrConfigurationForbidden)
			}
		}
		if len(r.Header.Values("X-JobDB-Lease-Token")) != 0 || isDelegationToken(bearer) || strings.HasPrefix(bearer, ownerTokenPrefix) {
			return fail(jobdb.ErrConfigurationForbidden)
		}
	}
	if namedCell {
		if r.Method != http.MethodGet || r.URL.ForceQuery || r.URL.RawQuery != "" && r.URL.RawQuery != "view=local" {
			return fail(jobdb.ErrInvalidConfigurationRequest)
		}
	} else if len(r.URL.Query()) != 0 {
		return fail(jobdb.ErrInvalidConfigurationRequest)
	}
	if len(r.Header.Values("If-Match")) > 1 {
		return fail(jobdb.ErrInvalidConfigurationRequest)
	}
	if r.Method == http.MethodGet {
		if len(parts) == 9 && (len(r.Header.Values("X-JobDB-Lease-Token")) != 1 || r.Header.Get("X-JobDB-Lease-Token") == "") {
			return fail(jobdb.ErrExecutionLeaseLost)
		}
		if r.Body != nil {
			b, e := io.ReadAll(io.LimitReader(r.Body, 1))
			if e != nil || len(b) > 0 {
				return fail(jobdb.ErrInvalidConfigurationRequest)
			}
		}
		return true
	}
	if r.Body == nil {
		return fail(jobdb.ErrInvalidConfigurationRequest)
	}
	var body any
	switch {
	case strings.HasSuffix(r.URL.EscapedPath(), "/set"):
		body = &runtimeapi.SetConfigurationBody{}
	case strings.HasSuffix(r.URL.EscapedPath(), "/remove"):
		body = &runtimeapi.RemoveConfigurationBody{}
	default:
		return fail(jobdb.ErrInvalidConfigurationRequest)
	}
	if err := configuration.ReadJSON(r.Body, s.configurationLimits().MaxRequestBytes, body); err != nil {
		return fail(err)
	}
	if b, ok := body.(*runtimeapi.SetConfigurationBody); ok && len(b.Value) == 0 {
		return fail(jobdb.ErrInvalidConfigurationRequest)
	}
	raw, err := json.Marshal(body)
	if err != nil {
		return fail(jobdb.ErrInvalidConfigurationRequest)
	}
	r.Body = io.NopCloser(bytes.NewReader(raw))
	return true
}

type configurationResponse struct {
	snapshot *jobdb.ConfigurationSnapshot
	revision string
	err      error
}

func (r configurationResponse) write(w http.ResponseWriter) error {
	if r.err != nil {
		configuration.WriteError(w, r.err)
		return nil
	}
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("ETag", configuration.ETag(r.revision))
	if r.snapshot == nil {
		w.WriteHeader(http.StatusNoContent)
		return nil
	}
	raw, err := json.Marshal(r.snapshot)
	if err != nil {
		configuration.WriteError(w, jobdb.ErrConfigurationFailed)
		return nil
	}
	w.Header().Set("Content-Type", "application/json")
	_, err = w.Write(raw)
	return err
}
func (r configurationResponse) VisitGetConfigurationWithLeaseResponse(w http.ResponseWriter) error {
	return r.write(w)
}
func (r configurationResponse) VisitGetTenantConfigurationResponse(w http.ResponseWriter) error {
	return r.write(w)
}
func (r configurationResponse) VisitSetTenantConfigurationValueResponse(w http.ResponseWriter) error {
	return r.writeTenantMutation(w)
}
func (r configurationResponse) VisitRemoveTenantConfigurationValueResponse(w http.ResponseWriter) error {
	return r.writeTenantMutation(w)
}
func (r configurationResponse) writeTenantMutation(w http.ResponseWriter) error {
	switch safe := configuration.SafeError(r.err); safe {
	case nil,
		jobdb.ErrInvalidConfigurationRequest,
		jobdb.ErrConfigurationTooLarge,
		jobdb.ErrConfigurationReadTooLarge,
		jobdb.ErrConfigurationRevisionMismatch,
		jobdb.ErrConfigurationUnavailable,
		jobdb.ErrExecutionLeaseLost:
		r.err = safe
	default:
		r.err = jobdb.ErrConfigurationFailed
	}
	return r.write(w)
}
func (s *proxyServer) GetConfigurationWithLease(ctx context.Context, req runtimeapi.GetConfigurationWithLeaseRequestObject) (runtimeapi.GetConfigurationWithLeaseResponseObject, error) {
	key := jobdb.JobKey{TenantId: req.TenantId, JobId: req.JobId}
	if isDelegationToken(req.Params.XJobDBLeaseToken) {
		return configurationResponse{err: jobdb.ErrConfigurationForbidden}, nil
	}
	claims, err := s.validatedLeaseClaims(ctx, req.Params.XJobDBLeaseToken, key, req.LeaseId)
	if err != nil {
		return configurationResponse{err: jobdb.ErrExecutionLeaseLost}, nil
	}
	result, err := s.runtime.GetConfiguration(leaseauth.WithClaims(ctx, claims.leaseAuthClaims()), jobdb.GetConfigurationRequest{JobKey: key, LeaseID: req.LeaseId, LeaseToken: req.Params.XJobDBLeaseToken})
	if err == nil {
		err = configuration.ValidateSnapshot(result, s.configurationLimits())
	}
	if err == nil {
		_, err = s.validatedLeaseClaims(ctx, req.Params.XJobDBLeaseToken, key, req.LeaseId)
	}
	return configurationResponse{snapshot: &result, revision: result.Revision, err: err}, nil
}
func (s *proxyServer) GetTenantConfiguration(ctx context.Context, req runtimeapi.GetTenantConfigurationRequestObject) (runtimeapi.GetTenantConfigurationResponseObject, error) {
	result, err := s.configurationAdmin.GetTenantConfiguration(ctx, req.TenantId)
	if err == nil {
		err = configuration.ValidateSnapshot(result, s.configurationLimits())
	}
	return configurationResponse{snapshot: &result, revision: result.Revision, err: err}, nil
}
func expectedConfigurationRevision(etag *string) (*string, error) {
	if etag == nil {
		return nil, nil
	}
	revision, err := configuration.ParseETag(*etag)
	return &revision, err
}
func (s *proxyServer) SetTenantConfigurationValue(ctx context.Context, req runtimeapi.SetTenantConfigurationValueRequestObject) (runtimeapi.SetTenantConfigurationValueResponseObject, error) {
	if req.Body == nil || len(req.Body.Value) == 0 {
		return configurationResponse{err: jobdb.ErrInvalidConfigurationRequest}, nil
	}
	expected, err := expectedConfigurationRevision(req.Params.IfMatch)
	if err != nil {
		return configurationResponse{err: err}, nil
	}
	revision, err := s.configurationAdmin.SetTenantConfigurationValue(ctx, jobdb.SetTenantConfigurationValueRequest{TenantID: req.TenantId, Name: req.Body.Name, Value: req.Body.Value, ExpectedRevision: expected})
	return configurationResponse{revision: revision, err: err}, nil
}
func (s *proxyServer) RemoveTenantConfigurationValue(ctx context.Context, req runtimeapi.RemoveTenantConfigurationValueRequestObject) (runtimeapi.RemoveTenantConfigurationValueResponseObject, error) {
	if req.Body == nil {
		return configurationResponse{err: jobdb.ErrInvalidConfigurationRequest}, nil
	}
	expected, err := expectedConfigurationRevision(req.Params.IfMatch)
	if err != nil {
		return configurationResponse{err: err}, nil
	}
	revision, err := s.configurationAdmin.RemoveTenantConfigurationValue(ctx, jobdb.RemoveTenantConfigurationValueRequest{TenantID: req.TenantId, Name: req.Body.Name, ExpectedRevision: expected})
	return configurationResponse{revision: revision, err: err}, nil
}
