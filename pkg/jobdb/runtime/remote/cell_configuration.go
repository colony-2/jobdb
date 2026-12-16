package remote

import (
	"context"
	"net/http"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/configuration"
	"github.com/colony-2/jobdb/pkg/jobdb/internal/runtimeapi"
)

var _ jobdb.CellConfigurationAdmin = (*Runtime)(nil)

type namedCellConfigurationReader interface {
	GetNamedCellConfiguration(context.Context, string, string, bool) (jobdb.ConfigurationSnapshot, error)
}

func (result configurationResponse) VisitGetNamedCellConfigurationResponse(writer http.ResponseWriter) error {
	return result.write(writer)
}

func (s *proxyServer) GetNamedCellConfiguration(ctx context.Context, req runtimeapi.GetNamedCellConfigurationRequestObject) (runtimeapi.GetNamedCellConfigurationResponseObject, error) {
	if err := jobdb.AuthorizeTenantConfigurationAction(ctx, req.TenantId, jobdb.TenantConfigurationRead); err != nil {
		return configurationResponse{err: err}, nil
	}
	if configuration.ValidateTenant(req.TenantId) != nil || jobdb.ValidateCellName(req.CellName) != nil {
		return configurationResponse{err: jobdb.ErrInvalidConfigurationRequest}, nil
	}
	reader, ok := s.runtime.(namedCellConfigurationReader)
	if !ok {
		return configurationResponse{err: jobdb.ErrScopedConfigurationUnsupported}, nil
	}
	result, err := reader.GetNamedCellConfiguration(ctx, req.TenantId, req.CellName, req.Params.View != nil)
	if err == nil {
		err = configuration.ValidateSnapshot(result, s.configurationLimits())
	}
	return configurationResponse{snapshot: &result, revision: result.Revision, err: err}, nil
}

// GetNamedCellConfiguration reads one local or effective snapshot through the admin API.
func (r *Runtime) GetNamedCellConfiguration(ctx context.Context, tenant, name string, localOnly bool) (jobdb.ConfigurationSnapshot, error) {
	if configuration.ValidateTenant(tenant) != nil || jobdb.ValidateCellName(name) != nil {
		return jobdb.ConfigurationSnapshot{}, jobdb.ErrInvalidConfigurationRequest
	}
	params := &runtimeapi.GetNamedCellConfigurationParams{}
	if localOnly {
		local := runtimeapi.GetNamedCellConfigurationParamsViewLocal
		params.View = &local
	}
	req, err := runtimeapi.NewGetNamedCellConfigurationRequest(r.raw.Server, tenant, name, params)
	if err != nil {
		return jobdb.ConfigurationSnapshot{}, configuration.SafeError(err)
	}
	snapshot, _, err := r.configurationRequest(ctx, req, true)
	return snapshot, err
}

func (r configurationResponse) VisitGetCellConfigurationResponse(w http.ResponseWriter) error {
	return r.write(w)
}
func (r configurationResponse) VisitSetCellConfigurationValueResponse(w http.ResponseWriter) error {
	return r.write(w)
}
func (r configurationResponse) VisitRemoveCellConfigurationValueResponse(w http.ResponseWriter) error {
	return r.write(w)
}
func (s *proxyServer) GetCellConfiguration(ctx context.Context, req runtimeapi.GetCellConfigurationRequestObject) (runtimeapi.GetCellConfigurationResponseObject, error) {
	if err := jobdb.AuthorizeTenantConfigurationAction(ctx, req.TenantId, jobdb.TenantConfigurationRead); err != nil {
		return configurationResponse{err: err}, nil
	}
	admin, ok := s.runtime.(jobdb.CellConfigurationAdmin)
	if !ok {
		return configurationResponse{err: jobdb.ErrScopedConfigurationUnsupported}, nil
	}
	result, err := admin.GetCellConfiguration(ctx, jobdb.CellKey{TenantID: req.TenantId, CellID: req.CellId})
	if err == nil {
		err = configuration.ValidateSnapshot(result, s.configurationLimits())
	}
	return configurationResponse{snapshot: &result, revision: result.Revision, err: err}, nil
}

func expectedCellConfigurationRevision(header *string) (string, error) {
	if header == nil {
		return "", jobdb.ErrConfigurationConditionRequired
	}
	return configuration.ParseETag(*header)
}

func (s *proxyServer) SetCellConfigurationValue(ctx context.Context, req runtimeapi.SetCellConfigurationValueRequestObject) (runtimeapi.SetCellConfigurationValueResponseObject, error) {
	if err := jobdb.AuthorizeTenantConfigurationAction(ctx, req.TenantId, jobdb.TenantConfigurationSet); err != nil {
		return configurationResponse{err: err}, nil
	}
	admin, ok := s.runtime.(jobdb.CellConfigurationAdmin)
	if !ok {
		return configurationResponse{err: jobdb.ErrScopedConfigurationUnsupported}, nil
	}
	if req.Body == nil || len(req.Body.Value) == 0 {
		return configurationResponse{err: jobdb.ErrInvalidConfigurationRequest}, nil
	}
	expected, err := expectedCellConfigurationRevision(req.Params.IfMatch)
	if err != nil {
		return configurationResponse{err: err}, nil
	}
	rev, err := admin.SetCellConfigurationValue(ctx, jobdb.SetCellConfigurationValueRequest{CellKey: jobdb.CellKey{TenantID: req.TenantId, CellID: req.CellId}, Name: req.Body.Name, Value: req.Body.Value, ExpectedRevision: expected})
	return configurationResponse{revision: rev, err: err}, nil
}

func (s *proxyServer) RemoveCellConfigurationValue(ctx context.Context, req runtimeapi.RemoveCellConfigurationValueRequestObject) (runtimeapi.RemoveCellConfigurationValueResponseObject, error) {
	if err := jobdb.AuthorizeTenantConfigurationAction(ctx, req.TenantId, jobdb.TenantConfigurationRemove); err != nil {
		return configurationResponse{err: err}, nil
	}
	admin, ok := s.runtime.(jobdb.CellConfigurationAdmin)
	if !ok {
		return configurationResponse{err: jobdb.ErrScopedConfigurationUnsupported}, nil
	}
	if req.Body == nil {
		return configurationResponse{err: jobdb.ErrInvalidConfigurationRequest}, nil
	}
	expected, err := expectedCellConfigurationRevision(req.Params.IfMatch)
	if err != nil {
		return configurationResponse{err: err}, nil
	}
	rev, err := admin.RemoveCellConfigurationValue(ctx, jobdb.RemoveCellConfigurationValueRequest{CellKey: jobdb.CellKey{TenantID: req.TenantId, CellID: req.CellId}, Name: req.Body.Name, ExpectedRevision: expected})
	return configurationResponse{revision: rev, err: err}, nil
}

func (r *Runtime) GetCellConfiguration(ctx context.Context, key jobdb.CellKey) (jobdb.ConfigurationSnapshot, error) {
	req, err := runtimeapi.NewGetCellConfigurationRequest(r.raw.Server, key.TenantID, key.CellID)
	if err != nil {
		return jobdb.ConfigurationSnapshot{}, configuration.SafeError(err)
	}
	result, _, err := r.configurationRequest(ctx, req, true)
	return result, err
}

func (r *Runtime) SetCellConfigurationValue(ctx context.Context, in jobdb.SetCellConfigurationValueRequest) (string, error) {
	if err := configuration.ValidateValue(in.Value, r.configurationLimits); err != nil {
		return "", err
	}
	tag, err := configurationETag(&in.ExpectedRevision)
	if in.ExpectedRevision == "" {
		return "", jobdb.ErrConfigurationConditionRequired
	}
	if err != nil {
		return "", err
	}
	req, err := runtimeapi.NewSetCellConfigurationValueRequest(r.raw.Server, in.TenantID, in.CellID, &runtimeapi.SetCellConfigurationValueParams{IfMatch: tag}, runtimeapi.SetConfigurationBody{Name: in.Name, Value: in.Value})
	if err != nil {
		return "", configuration.SafeError(err)
	}
	_, revision, err := r.configurationRequest(ctx, req, false)
	return revision, err
}

func (r *Runtime) RemoveCellConfigurationValue(ctx context.Context, in jobdb.RemoveCellConfigurationValueRequest) (string, error) {
	if in.ExpectedRevision == "" {
		return "", jobdb.ErrConfigurationConditionRequired
	}
	tag, err := configurationETag(&in.ExpectedRevision)
	if err != nil {
		return "", err
	}
	req, err := runtimeapi.NewRemoveCellConfigurationValueRequest(r.raw.Server, in.TenantID, in.CellID, &runtimeapi.RemoveCellConfigurationValueParams{IfMatch: tag}, runtimeapi.RemoveConfigurationBody{Name: in.Name})
	if err != nil {
		return "", configuration.SafeError(err)
	}
	_, revision, err := r.configurationRequest(ctx, req, false)
	return revision, err
}
