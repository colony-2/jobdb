package remote

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/internal/runtimeapi"
	"github.com/colony-2/jobdb/pkg/jobdb/provider/waitstate"
)

func nonNilStrings(s []string) []string {
	if s == nil {
		return []string{}
	}
	return s
}
func dependenciesFromAPI(d *[]runtimeapi.Dependency) []jobdb.Dependency {
	if d == nil {
		return nil
	}
	return *d
}

func (s *proxyServer) GetDependencyWait(ctx context.Context, req runtimeapi.GetDependencyWaitRequestObject) (runtimeapi.GetDependencyWaitResponseObject, error) {
	key := jobdb.DependencyWaitKey{JobKey: jobdb.JobKey{TenantId: req.TenantId, JobId: req.JobId}, WaitID: req.WaitId}
	if err := jobdb.AuthorizeDependencyRead(ctx, key.JobKey); err != nil {
		return nil, err
	}
	out, err := s.runtime.GetDependencyWait(ctx, key)
	if err != nil {
		return nil, err
	}
	return runtimeapi.GetDependencyWait200JSONResponse(waitstate.Redact(ctx, out)), nil
}

var goalErrors = []struct {
	err    error
	code   string
	status int
}{
	{jobdb.ErrInvalidJobRecord, "invalid_job_record", 500},
	{jobdb.ErrJobRecordOperationUnsupported, "job_record_operation_unsupported", 501},
	{jobdb.ErrJobGoalSemanticsUnsupported, "job_goal_semantics_unsupported", 501},
	{jobdb.ErrPrimaryGoalSelectionUnsupported, "primary_goal_selection_unsupported", 501},
	{jobdb.ErrPrimaryGoalSelectionForbidden, "primary_goal_selection_forbidden", 403},
	{jobdb.ErrSubmissionReceiptUnavailable, "submission_receipt_unavailable", 503},
	{jobdb.ErrJobNotFound, "job_not_found", 404},
	{jobdb.ErrGoalNotFound, "goal_not_found", 404},
	{jobdb.ErrGoalConflict, "goal_conflict", 409},
	{jobdb.ErrInvalidDependency, "invalid_dependency", 400},
	{jobdb.ErrDependencyWaitNotFound, "dependency_wait_not_found", 404},
	{jobdb.ErrDependencyWaitConflict, "dependency_wait_conflict", 409},
	{jobdb.ErrDependencyCycle, "dependency_cycle", 409},
}

func writeGoalError(w http.ResponseWriter, err error) bool {
	for _, entry := range goalErrors {
		if errors.Is(err, entry.err) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(entry.status)
			_ = json.NewEncoder(w).Encode(map[string]string{"code": entry.code, "message": err.Error()})
			return true
		}
	}
	return false
}

func (s *proxyServer) ListDependencyWaits(ctx context.Context, req runtimeapi.ListDependencyWaitsRequestObject) (runtimeapi.ListDependencyWaitsResponseObject, error) {
	if req.Body == nil {
		return nil, badRequest("body is required")
	}
	request := *req.Body
	request.TenantId = req.TenantId
	if err := request.Validate(); err != nil {
		return nil, err
	}
	if err := waitstate.AuthorizeQuery(ctx, request); err != nil {
		return nil, err
	}
	out, err := s.runtime.ListDependencyWaits(ctx, request)
	return runtimeapi.ListDependencyWaits200JSONResponse(out), err
}
