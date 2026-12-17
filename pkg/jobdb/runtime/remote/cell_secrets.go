package remote

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/internal/secretsutil"
)

func cellSecretAdminHandler(runtime jobdb.ConsumerRuntime, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		parts := strings.SplitN(req.URL.EscapedPath(), "/", 8)
		if len(parts) < 7 || parts[1] != "v1" || parts[2] != "projects" || parts[4] != "cells" || parts[6] != "secret-overrides" {
			next.ServeHTTP(w, req)
			return
		}
		w.Header().Set("Cache-Control", "no-store")
		project, projectErr := url.PathUnescape(parts[3])
		operation := jobdb.CellSecretEdit
		if req.Method == http.MethodGet {
			operation = jobdb.CellSecretInventory
		}
		if projectErr != nil || hasCellSecretLeaseCredential(req) || jobdb.CheckCellSecretAdministration(req.Context(), project, operation) != nil {
			writeCellAdminError(w, jobdb.ErrCellSecretAdminDenied)
			return
		}
		collection := len(parts) == 7
		if collection && req.Method != http.MethodGet || !collection && req.Method != http.MethodPut && req.Method != http.MethodDelete {
			if collection {
				w.Header().Set("Allow", "GET")
			} else {
				w.Header().Set("Allow", "PUT, DELETE")
			}
			writeCellAdminStatus(w, http.StatusMethodNotAllowed, "method_not_allowed")
			return
		}
		cell, cellErr := url.PathUnescape(parts[5])
		if cellErr != nil || !secretsutil.CellAdminSegment(project) || !secretsutil.CellAdminSegment(cell) {
			writeCellAdminError(w, jobdb.ErrInvalidSecretRequest)
			return
		}
		key := jobdb.CellKey{TenantID: project, CellID: cell}
		admin, ok := runtime.(jobdb.CellSecretAdmin)
		if !ok {
			writeCellAdminError(w, jobdb.ErrCellSecretAdminUnsupported)
			return
		}
		limits := jobdb.SecretLimits{}.WithDefaults()
		if provider, ok := runtime.(interface{ SecretResolutionLimits() jobdb.SecretLimits }); ok {
			limits = provider.SecretResolutionLimits().WithDefaults()
		}
		ctx, cancel := context.WithTimeout(req.Context(), limits.LookupTimeout)
		defer cancel()
		absent, revision, err := cellAdminConditions(req)
		if err != nil {
			writeCellAdminError(w, err)
			return
		}
		if collection {
			items, err := admin.ListCellSecretOverrides(ctx, key)
			if err != nil {
				writeCellAdminError(w, err)
				return
			}
			if items == nil {
				items = []jobdb.CellSecretOverride{}
			}
			writeCellAdminJSON(w, secretsutil.CellAdminInventory{Overrides: items}, limits.MaxResponseBytes, "")
			return
		}
		name, err := url.PathUnescape(parts[7])
		if err != nil || strings.Contains(parts[7], "/") {
			writeCellAdminError(w, jobdb.ErrInvalidSecretRequest)
			return
		}
		if err := secretsutil.CellAdminName(name, revision, limits.MaxResponseBytes); err != nil {
			writeCellAdminError(w, err)
			return
		}
		if req.Method == http.MethodDelete {
			if err := admin.RemoveCellSecretOverride(ctx, jobdb.RemoveCellSecretOverrideRequest{CellKey: key, Name: name, ExpectedRevision: revision}); err != nil {
				writeCellAdminError(w, err)
				return
			}
			w.WriteHeader(http.StatusNoContent)
			return
		}
		var body strictCellSecretValue
		if req.Body == nil {
			writeCellAdminError(w, jobdb.ErrInvalidSecretRequest)
			return
		}
		deadline, _ := ctx.Deadline()
		controller := http.NewResponseController(w)
		if err := controller.SetReadDeadline(deadline); err != nil {
			writeCellAdminError(w, jobdb.ErrSecretsUnavailable)
			return
		}
		err = secretsutil.ReadJSON(req.Body, limits.MaxResponseBytes, &body)
		if !time.Now().Before(deadline) {
			writeCellAdminStatus(w, http.StatusRequestTimeout, "cell_secret_request_timeout")
			return
		}
		if err != nil {
			writeCellAdminError(w, err)
			return
		}
		item, err := admin.SetCellSecretOverride(ctx, jobdb.SetCellSecretOverrideRequest{CellKey: key, Name: name, Value: body.value, IfAbsent: absent, ExpectedRevision: revision})
		if err != nil {
			writeCellAdminError(w, err)
			return
		}
		writeCellAdminJSON(w, item, limits.MaxResponseBytes, `"`+item.Revision+`"`)
	})
}

func hasCellSecretLeaseCredential(req *http.Request) bool {
	if len(req.Header.Values("X-JobDB-Lease-Token")) != 0 {
		return true
	}
	for _, value := range req.Header.Values("Authorization") {
		fields := strings.Fields(value)
		if len(fields) >= 2 && strings.EqualFold(fields[0], "Bearer") && (isDelegationToken(fields[1]) || strings.HasPrefix(fields[1], ownerTokenPrefix)) {
			return true
		}
	}
	return false
}

func cellAdminConditions(req *http.Request) (bool, string, error) {
	none, match := req.Header.Values("If-None-Match"), req.Header.Values("If-Match")
	invalid := jobdb.ErrInvalidSecretRequest
	if len(none) > 1 || len(match) > 1 || len(none) != 0 && len(match) != 0 {
		return false, "", invalid
	}
	if len(none) == 1 {
		if req.Method != http.MethodPut || strings.TrimSpace(none[0]) != "*" {
			return false, "", invalid
		}
		return true, "", nil
	}
	if len(match) == 1 {
		tag := strings.TrimSpace(match[0])
		if req.Method == http.MethodGet || len(tag) < 3 || tag[0] != '"' || tag[len(tag)-1] != '"' || !secretsutil.CellAdminRevision(tag[1:len(tag)-1]) {
			return false, "", invalid
		}
		return false, tag[1 : len(tag)-1], nil
	}
	return false, "", nil
}

type strictCellSecretValue struct{ value string }

func (body *strictCellSecretValue) UnmarshalJSON(raw []byte) error {
	dec := json.NewDecoder(bytes.NewReader(raw))
	start, err := dec.Token()
	if err != nil || start != json.Delim('{') {
		return jobdb.ErrInvalidSecretRequest
	}
	key, err := dec.Token()
	if err != nil || key != "value" {
		return jobdb.ErrInvalidSecretRequest
	}
	var value *string
	if err := dec.Decode(&value); err != nil || value == nil || dec.More() {
		return jobdb.ErrInvalidSecretRequest
	}
	end, err := dec.Token()
	if err != nil || end != json.Delim('}') {
		return jobdb.ErrInvalidSecretRequest
	}
	body.value = *value
	return nil
}

func writeCellAdminJSON(w http.ResponseWriter, value any, limit int64, etag string) {
	raw, err := json.Marshal(value)
	if err != nil {
		writeCellAdminError(w, jobdb.ErrSecretResolutionFailed)
		return
	}
	if err := secretsutil.CellAdminBound(int64(len(raw)), limit); err != nil {
		writeCellAdminError(w, err)
		return
	}
	if etag != "" {
		w.Header().Set("ETag", etag)
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(raw)
}

func writeCellAdminStatus(w http.ResponseWriter, status int, code string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]string{"code": code, "message": code})
}

func writeCellAdminError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, jobdb.ErrCellSecretAdminDenied):
		writeCellAdminStatus(w, 403, "cell_secret_admin_denied")
	case errors.Is(err, jobdb.ErrCellNotFound), errors.Is(err, jobdb.ErrProjectNotFound):
		writeCellAdminStatus(w, 404, "cell_not_found")
	case errors.Is(err, jobdb.ErrCellSecretPreconditionFailed):
		writeCellAdminStatus(w, 412, "cell_secret_precondition_failed")
	case errors.Is(err, jobdb.ErrCellSecretAdminUnsupported):
		writeCellAdminStatus(w, 501, "cell_secret_admin_unsupported")
	default:
		secretsutil.WriteError(w, err)
	}
}
