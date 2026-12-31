package remote

import (
	"bytes"
	"context"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/internal/runtimeapi"
)

func (s *proxyServer) ClearCrashConcern(ctx context.Context, request runtimeapi.ClearCrashConcernRequestObject) (runtimeapi.ClearCrashConcernResponseObject, error) {
	raw, _ := ctx.Value(requestBodyKey{}).([]byte)
	if request.Body == nil || bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
		return nil, badRequest("request body is required")
	}
	req := jobdb.ClearCrashConcernRequest{JobKey: jobdb.JobKey{TenantId: request.TenantId, JobId: request.JobId}, WorkerID: stringValue(request.Body.WorkerId), Reason: stringValue(request.Body.Reason)}
	if err := req.Validate(); err != nil {
		return nil, badRequest(err.Error())
	}
	if err := s.runtime.ClearCrashConcern(ctx, req); err != nil {
		return nil, err
	}
	return runtimeapi.ClearCrashConcern204Response{}, nil
}
