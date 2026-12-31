package remote

import (
	"context"
	"net/http"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/configuration"
	"github.com/colony-2/jobdb/pkg/jobdb/internal/runtimeapi"
)

type namedCellConfigurationReader interface {
	GetNamedCellConfiguration(context.Context, string, string, bool) (jobdb.ConfigurationSnapshot, error)
}

func (result configurationResponse) VisitGetNamedCellConfigurationResponse(writer http.ResponseWriter) error {
	return result.write(writer)
}

func (s *proxyServer) GetNamedCellConfiguration(ctx context.Context, req runtimeapi.GetNamedCellConfigurationRequestObject) (runtimeapi.GetNamedCellConfigurationResponseObject, error) {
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
