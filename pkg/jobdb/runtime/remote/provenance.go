package remote

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb"
)

func isProvenancePath(path string) bool {
	p := strings.Split(path, "/")
	return len(p) == 7 && p[1] == "v1" && p[2] == "tenants" && p[4] == "jobs" && p[6] == "execution-provenance"
}
func (s *proxyServer) serveProvenance(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	if r.Method != http.MethodGet {
		w.WriteHeader(405)
		return
	}
	// The entire operation, including credential validation, has one budget.
	ctx, cancel := context.WithTimeout(r.Context(), 1500*time.Millisecond)
	defer cancel()
	p := strings.Split(r.URL.EscapedPath(), "/")
	tenant, e1 := url.PathUnescape(p[3])
	job, e2 := url.PathUnescape(p[5])
	if e1 != nil || e2 != nil {
		http.Error(w, "invalid request", 400)
		return
	}
	key := jobdb.JobKey{TenantId: tenant, JobId: job}
	if len(r.Header.Values("X-JobDB-Lease-Token")) > 1 {
		http.Error(w, "invalid lease credential", 401)
		return
	}
	token := r.Header.Get("X-JobDB-Lease-Token")
	if token == "" {
		if v := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer "); isDelegationToken(v) {
			token = v
		}
	}
	if token != "" {
		// This job route is optional but never grants broader access than chapters.
		// A delegated subset of ordinals cannot authorize an all-history summary.
		var leaseID string
		if isDelegationToken(token) {
			c, err := s.tokens.parseDelegation(token)
			if err != nil {
				writeProvenanceCredentialError(w, err)
				return
			}
			leaseID = c.Parent.LeaseID
		} else {
			c, err := s.tokens.parse(token)
			if err != nil {
				http.Error(w, "invalid lease credential", 401)
				return
			}
			leaseID = c.LeaseID
		}
		_, policy, err := s.readLeaseClaims(ctx, token, key, leaseID)
		if err != nil {
			writeProvenanceCredentialError(w, err)
			return
		}
		if policy == nil || !policy.Any {
			writeDelegationError(w, delegationDenied())
			return
		}
	}
	out, err := jobdb.ReadExecutionProvenance(ctx, s.runtime, jobdb.ReadExecutionProvenanceRequest{JobKey: key, Consumer: r.URL.Query().Get("consumer")})
	if err != nil {
		switch {
		case errors.Is(err, jobdb.ErrExecutionProvenanceUnsupported):
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(501)
			_, _ = w.Write([]byte(`{"code":"execution_provenance_unsupported","message":"execution provenance unsupported"}`))
		case errors.Is(err, jobdb.ErrInvalidExecutionProvenanceRequest):
			http.Error(w, "invalid request", 400)
		case errors.Is(err, jobdb.ErrJobNotFound):
			http.Error(w, "not found", 404)
		case errors.Is(err, jobdb.ErrCellForbidden), errors.Is(err, jobdb.ErrLeasePermissionDenied):
			http.Error(w, "forbidden", 403)
		default:
			if !writeInfrastructureError(w, err) {
				http.Error(w, "provenance unavailable", 500)
			}
		}
		return
	}
	raw, _ := json.Marshal(out)
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(raw)
}

func writeProvenanceCredentialError(w http.ResponseWriter, err error) {
	if writeDelegationError(w, err) {
		return
	}
	status := http.StatusUnauthorized
	if errors.Is(err, jobdb.ErrExecutionLeaseLost) {
		status = http.StatusConflict
	}
	http.Error(w, "invalid lease credential", status)
}
