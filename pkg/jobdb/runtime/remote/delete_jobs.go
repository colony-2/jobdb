package remote

import (
	"context"
	"net/http"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/internal/runtimeapi"
)

func (s *proxyServer) DeleteJobs(ctx context.Context, request runtimeapi.DeleteJobsRequestObject) (runtimeapi.DeleteJobsResponseObject, error) {
	if request.Body == nil {
		return nil, badRequest("request body is required")
	}
	filter, err := metadataFilterFromAPI(request.Body.MetadataPredicates)
	if err != nil {
		return nil, badRequest(err.Error())
	}
	req := jobdb.DeleteJobsRequest{TenantID: request.TenantId, CreatedBefore: request.Body.CreatedBefore, MetadataFilter: filter, All: boolValue(request.Body.All), DryRun: boolValue(request.Body.DryRun)}
	if request.Body.JobIds != nil {
		req.JobIDs = *request.Body.JobIds
	}
	if err := req.Validate(); err != nil {
		return nil, badRequest(err.Error())
	}
	admin, ok := s.runtime.(jobdb.JobDeletionRuntime)
	if !ok {
		return nil, &httpStatusError{status: http.StatusNotImplemented, err: jobdb.ErrJobDeletionUnsupported}
	}
	result, err := admin.DeleteJobs(ctx, req)
	if err != nil {
		return nil, err
	}
	return runtimeapi.DeleteJobs200JSONResponse{MatchedCount: result.MatchedCount, DeletedCount: result.DeletedCount}, nil
}
