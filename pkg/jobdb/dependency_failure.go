package jobdb

import (
	"encoding/json"
	"strings"
)

const (
	dependencyFailureAttr = "_jobdb_dependency_failure"
	dependencyFailureCode = "job_dependency_failed"
)

type DependencyFailure struct {
	Code    string `json:"code"`
	JobID   string `json:"jobId"`
	Message string `json:"message"`
}

type DependencyFailedError struct{ Failure DependencyFailure }

func (err *DependencyFailedError) Error() string      { return err.Failure.Message }
func (err *DependencyFailedError) NonRetryable() bool { return true }
func (err *DependencyFailedError) Unwrap() error {
	return &AppError{Payload: AppErrorPayload{Message: err.Error(), Level: "error", Attrs: map[string]interface{}{dependencyFailureAttr: err.Failure}}}
}

// DependencyFailureFromAppError recognizes the exact-job failure envelope only.
func DependencyFailureFromAppError(payload AppErrorPayload) (error, bool) {
	if _, historical := payload.Attrs["_jobdb_goal_failure"]; historical {
		return nil, false
	}
	value, found := payload.Attrs[dependencyFailureAttr]
	if !found {
		return nil, false
	}
	raw, err := json.Marshal(value)
	if err != nil {
		return nil, false
	}
	var fields map[string]json.RawMessage
	if json.Unmarshal(raw, &fields) != nil || len(fields) != 3 {
		return nil, false
	}
	var failure DependencyFailure
	if json.Unmarshal(fields["code"], &failure.Code) != nil ||
		json.Unmarshal(fields["jobId"], &failure.JobID) != nil ||
		json.Unmarshal(fields["message"], &failure.Message) != nil ||
		failure.Code != dependencyFailureCode || strings.TrimSpace(failure.JobID) == "" || strings.TrimSpace(failure.Message) == "" {
		return nil, false
	}
	return &DependencyFailedError{Failure: failure}, true
}
