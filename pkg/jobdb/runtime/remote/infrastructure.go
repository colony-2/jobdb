package remote

import (
	"encoding/json"
	"errors"
	"net/http"
	"unicode/utf8"

	"github.com/colony-2/jobdb/pkg/jobdb"
)

type infrastructureEnvelope struct {
	Code           string              `json:"code"`
	Message        string              `json:"message"`
	Infrastructure *infrastructureWire `json:"infrastructure,omitempty"`
}
type infrastructureWire struct {
	Reason         jobdb.ExecutionInfrastructureReason `json:"reason"`
	Operation      string                              `json:"operation"`
	TenantID       *string                             `json:"tenantId"`
	JobID          *string                             `json:"jobId"`
	Ordinal        *int64                              `json:"ordinal"`
	Cause          jobdb.RemoteExecutionCause          `json:"cause"`
	CauseTruncated bool                                `json:"causeTruncated"`
}

func boundedUTF8(s string, n int) (string, bool) {
	if len(s) <= n && utf8.ValidString(s) {
		return s, false
	}
	if len(s) > n {
		s = s[:n]
	}
	for !utf8.ValidString(s) && len(s) > 0 {
		s = s[:len(s)-1]
	}
	return s, true
}
func writeInfrastructureError(w http.ResponseWriter, err error) bool {
	if !jobdb.IsExecutionInfrastructureError(err) {
		return false
	}
	err = jobdb.ClassifyExecutionInfrastructure(err, jobdb.ExecutionInfrastructureDeterminism, "execution", nil, nil)
	var e *jobdb.ExecutionInfrastructureError
	errors.As(err, &e)
	operation, truncated := boundedUTF8(e.Operation, 128)
	// Backend messages can contain payloads and credentials. Publish only a safe
	// reason descriptor; the original typed cause is retained on the server.
	message, code := "runtime operation failed", "runtime_io"
	switch e.Reason {
	case jobdb.ExecutionInfrastructureDurableDecode:
		message, code = "stored execution record could not be decoded", "decode_error"
	case jobdb.ExecutionInfrastructureDeterminism:
		message, code = "workflow was not deterministic", "determinism"
	}
	detail := &infrastructureWire{Reason: e.Reason, Operation: operation, Ordinal: e.Ordinal, Cause: jobdb.RemoteExecutionCause{Code: code, Message: message}, CauseTruncated: truncated}
	if e.JobKey != nil {
		if len(e.JobKey.TenantId) <= 4096 && len(e.JobKey.JobId) <= 4096 {
			detail.TenantID = &e.JobKey.TenantId
			detail.JobID = &e.JobKey.JobId
		} else {
			detail.CauseTruncated = true
		}
	}
	raw, _ := json.Marshal(infrastructureEnvelope{Code: "execution_infrastructure_error", Message: message, Infrastructure: detail})
	// Escaped Unicode identities can expand substantially. Omit unknown-safe
	// identity rather than emit a misleading shortened identity or oversized body.
	if len(raw) > 16<<10 {
		detail.TenantID = nil
		detail.JobID = nil
		detail.CauseTruncated = true
		raw, _ = json.Marshal(infrastructureEnvelope{Code: "execution_infrastructure_error", Message: message, Infrastructure: detail})
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(500)
	_, _ = w.Write(raw)
	return true
}
