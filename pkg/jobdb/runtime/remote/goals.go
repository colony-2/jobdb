package remote

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/internal/runtimeapi"
	"github.com/colony-2/jobdb/pkg/jobdb/internal/waitstate"
)

func nonNilStrings(s []string) []string {
	if s == nil {
		return []string{}
	}
	return s
}
func dependenciesToAPI(d []jobdb.Dependency) *[]runtimeapi.Dependency {
	if len(d) == 0 {
		return nil
	}
	return &d
}
func dependenciesFromAPI(d *[]runtimeapi.Dependency) []jobdb.Dependency {
	if d == nil {
		return nil
	}
	return *d
}

func (r *Runtime) GetDependencyWait(ctx context.Context, k jobdb.DependencyWaitKey) (jobdb.DependencyWaitInfo, error) {
	resp, err := r.client.GetDependencyWaitWithResponse(ctx, k.JobKey.TenantId, k.JobKey.JobId, k.WaitID)
	if err != nil {
		return jobdb.DependencyWaitInfo{}, jobdb.ClassifyRuntimeIO(err, "get_dependency_wait", &k.JobKey, nil)
	}
	if resp.StatusCode() != 200 || resp.JSON200 == nil {
		return jobdb.DependencyWaitInfo{}, responseErrorAt("get dependency wait", resp.StatusCode(), resp.Body, nil, &k.JobKey, nil)
	}
	out := *resp.JSON200
	if out.JobKey != k.JobKey || out.WaitID != k.WaitID || out.Dependencies == nil {
		return out, fmt.Errorf("server response missing required dependency wait fields")
	}
	switch out.State {
	case jobdb.DependencyPending, jobdb.DependencySatisfied, jobdb.DependencyFailed, jobdb.DependencyTimedOut, jobdb.DependencyCancelled:
	default:
		return out, fmt.Errorf("unsupported dependency wait state %q", out.State)
	}
	return out, nil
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

// Only an agreed status/code pair can bypass generic 5xx infrastructure
// classification. Unknown or mismatched envelopes retain the safe fallback.
func goalResponseErrorAt(status int, body []byte) error {
	var payload struct{ Code string }
	if json.Unmarshal(body, &payload) != nil {
		return nil
	}
	for _, entry := range goalErrors {
		if entry.status == status && entry.code == payload.Code {
			return goalResponseError(body)
		}
	}
	return nil
}

func goalResponseError(body []byte) error {
	var payload struct {
		Code    string
		Message string
	}
	if json.Unmarshal(body, &payload) != nil {
		return nil
	}
	for _, entry := range goalErrors {
		if entry.code == payload.Code {
			if payload.Message == "" || payload.Message == entry.err.Error() {
				return entry.err
			}
			return goalMessageError{message: payload.Message, cause: entry.err}
		}
	}
	return nil
}

func (r *Runtime) ListDependencyWaits(ctx context.Context, req jobdb.ListDependencyWaitsRequest) (jobdb.ListDependencyWaitsResponse, error) {
	if err := req.Validate(); err != nil {
		return jobdb.ListDependencyWaitsResponse{}, err
	}
	resp, err := r.client.ListDependencyWaitsWithResponse(ctx, req.TenantId, req)
	if err != nil {
		return jobdb.ListDependencyWaitsResponse{}, err
	}
	if resp.StatusCode() != 200 || resp.JSON200 == nil {
		return jobdb.ListDependencyWaitsResponse{}, responseError("list dependency waits", resp.StatusCode(), resp.Body, nil)
	}
	return *resp.JSON200, nil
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

// goalMessageError preserves wire detail without adding the sentinel text again.
type goalMessageError struct {
	message string
	cause   error
}

func (e goalMessageError) Error() string { return e.message }
func (e goalMessageError) Unwrap() error { return e.cause }
