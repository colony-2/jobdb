package remote

import (
	"context"
	"net/http"
	"strings"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/internal/jobmetadataedit"
	"github.com/colony-2/jobdb/pkg/jobdb/internal/leaseauth"
	"github.com/colony-2/jobdb/pkg/jobdb/internal/runtimeapi"
)

func (s *proxyServer) EditJobMetadata(ctx context.Context, req runtimeapi.EditJobMetadataRequestObject) (runtimeapi.EditJobMetadataResponseObject, error) {
	if req.Body == nil {
		return nil, jobdb.ErrInvalidJobMetadata
	}
	writer, ok := s.runtime.(jobdb.JobMetadataRuntime)
	if !ok {
		return nil, jobdb.ErrJobMetadataUnsupported
	}
	entry, err := writer.EditJobMetadata(ctx, jobdb.JobKey{TenantId: req.TenantId, JobId: req.JobId}, *req.Body)
	return runtimeapi.EditJobMetadata200JSONResponse(entry), err
}

func (s *proxyServer) EditJobMetadataWithLease(ctx context.Context, req runtimeapi.EditJobMetadataWithLeaseRequestObject) (runtimeapi.EditJobMetadataWithLeaseResponseObject, error) {
	if req.Body == nil {
		return nil, jobdb.ErrInvalidJobMetadata
	}
	key := jobdb.JobKey{TenantId: req.TenantId, JobId: req.JobId}
	if isDelegationToken(req.Params.XJobDBLeaseToken) {
		return nil, delegationDenied()
	}
	claims, err := s.validatedLeaseClaims(ctx, req.Params.XJobDBLeaseToken, key, req.LeaseId)
	if err != nil {
		return nil, err
	}
	writer, ok := s.runtime.(jobmetadataedit.LeaseWriter)
	if !ok {
		return nil, jobdb.ErrJobMetadataUnsupported
	}
	entry, err := writer.EditJobMetadataWithVerifiedLease(leaseauth.WithClaims(ctx, claims.leaseAuthClaims()), key, *req.Body)
	return runtimeapi.EditJobMetadataWithLease200JSONResponse(entry), err
}

func metadataEditPath(request *http.Request) (edit, leaseBound bool) {
	if request.Method != http.MethodPatch {
		return false, false
	}
	parts := strings.Split(request.URL.EscapedPath(), "/")
	if (len(parts) != 7 && len(parts) != 9) || parts[1] != "v1" || (parts[2] != "tenants" && parts[2] != "projects") || parts[4] != "jobs" || parts[len(parts)-1] != "extended-metadata" {
		return false, false
	}
	if len(parts) == 7 {
		return true, false
	}
	return parts[6] == "leases", true
}
