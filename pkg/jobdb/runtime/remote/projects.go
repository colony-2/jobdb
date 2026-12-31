package remote

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/projectcatalog"
)

func projectError(w http.ResponseWriter, err error) {
	code, status := "project_unavailable", http.StatusServiceUnavailable
	switch {
	case errors.Is(err, jobdb.ErrProjectAccessDenied):
		code, status = "project_access_denied", 403
	case errors.Is(err, jobdb.ErrInvalidProject):
		code, status = "invalid_project", 400
	case errors.Is(err, jobdb.ErrProjectNotFound):
		code, status = "project_not_found", 404
	case errors.Is(err, jobdb.ErrProjectConflict):
		code, status = "project_conflict", 409
	case errors.Is(err, jobdb.ErrProjectPreconditionRequired):
		code, status = "project_precondition_required", 428
	case errors.Is(err, jobdb.ErrProjectRevisionMismatch):
		code, status = "project_revision_mismatch", 412
	}
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]string{"code": code, "message": code})
}
func projectCatalogHandler(runtime any, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path := r.URL.EscapedPath()
		collection := path == "/v1/projects"
		parts := strings.Split(path, "/")
		single := len(parts) == 4 && parts[1] == "v1" && parts[2] == "projects" && parts[3] != ""
		if !collection && !single {
			next.ServeHTTP(w, r)
			return
		}
		w.Header().Set("Cache-Control", "no-store")
		// An execution credential never supplies catalog authority, including through
		// an embedding's broad development administration middleware.
		if r.Header.Get("X-JobDB-Lease-Token") != "" || isDelegationToken(strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")) {
			projectError(w, jobdb.ErrProjectAccessDenied)
			return
		}
		if e := jobdb.RequireProjectAdministration(r.Context()); e != nil {
			projectError(w, e)
			return
		}
		catalog, ok := runtime.(jobdb.ProjectCatalog)
		if !ok || catalog == nil {
			projectError(w, jobdb.ErrProjectUnavailable)
			return
		}
		var result any
		status := 200
		var err error
		switch {
		case collection && r.Method == http.MethodPost:
			var q jobdb.CreateProjectRequest
			q, err = projectcatalog.DecodeCreate(r.Body)
			if err == nil {
				var receipt jobdb.ProjectCreation
				receipt, err = catalog.CreateProject(r.Context(), q)
				if err == nil {
					w.Header().Set("Content-Type", "application/json")
					w.Header().Set("ETag", receipt.ETag)
					w.Header().Set("Location", receipt.Location)
					w.WriteHeader(receipt.Status)
					_, _ = w.Write(receipt.Body)
					return
				}
			}
		case collection && r.Method == http.MethodGet:
			q := jobdb.ListProjectsRequest{Name: r.URL.Query().Get("name"), PageToken: r.URL.Query().Get("pageToken")}
			if v := r.URL.Query().Get("pageSize"); v != "" {
				q.PageSize, err = strconv.Atoi(v)
				if err != nil {
					err = jobdb.ErrInvalidProject
				}
			}
			if err == nil {
				result, err = catalog.ListProjects(r.Context(), q)
			}
		case single && (r.Method == http.MethodGet || r.Method == http.MethodDelete):
			var id string
			id, err = url.PathUnescape(parts[3])
			if err != nil || strings.Contains(id, "/") {
				err = jobdb.ErrInvalidProject
			} else if r.Method == http.MethodGet {
				var p jobdb.Project
				p, err = catalog.GetProject(r.Context(), id)
				if err == nil {
					result = p
					w.Header().Set("ETag", strconv.Quote(p.Revision))
				}
			} else {
				if len(r.Header.Values("If-Match")) > 1 {
					err = jobdb.ErrInvalidProject
				} else {
					err = catalog.DeleteProject(r.Context(), jobdb.DeleteProjectRequest{ID: id, IfMatch: r.Header.Get("If-Match")})
					status = 204
				}
			}
		default:
			w.Header().Set("Allow", "GET, POST, DELETE")
			w.WriteHeader(405)
			return
		}
		if err != nil {
			projectError(w, err)
			return
		}
		if status == 204 {
			w.WriteHeader(status)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_ = json.NewEncoder(w).Encode(result)
	})
}
func isProjectError(err error) bool {
	for _, e := range []error{jobdb.ErrInvalidProject, jobdb.ErrProjectNotFound, jobdb.ErrProjectUnavailable, jobdb.ErrProjectConflict, jobdb.ErrProjectAccessDenied, jobdb.ErrProjectPreconditionRequired, jobdb.ErrProjectRevisionMismatch} {
		if errors.Is(err, e) {
			return true
		}
	}
	return false
}
