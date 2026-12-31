package remote

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/celltest"
	"github.com/colony-2/jobdb/pkg/jobdb/runtime/toy"
	"github.com/stretchr/testify/require"
)

func TestCellValidationRouteScope(t *testing.T) {
	for _, path := range []string{
		"/cells",
		"/v1/tenants/t/cells-other",
		"/v1/tenants/cells-example/jobs/query",
		"/v1/tenants/cells/jobs/query",
		"/v1/tenants/t/jobs/cells-example/lease",
		"/v1/tenants/t/jobs/cells/lease",
		"/v1/tenants/t/jobs/cells/leases/l/jobs",
		"/v1/tenants/t/jobs/j/leases/cells/jobs",
		"/v1/tenants/t%2Fcells/jobs/query",
		"/v1/tenants/t/jobs/j%2Fcells/lease",
	} {
		t.Run(path, func(t *testing.T) {
			const body = `{"optional":null}`
			req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
			w := httptest.NewRecorder()
			require.True(t, prepareCellRequest(w, req), w.Body.String())
			got, err := io.ReadAll(req.Body)
			require.NoError(t, err)
			require.Equal(t, body, string(got))
		})
	}
	for _, tc := range []struct{ method, path string }{
		{http.MethodPost, "/v1/tenants/cells-example/cells"},
		{http.MethodPatch, "/v1/tenants/cells/cells/id"},
		{http.MethodPost, "/v1/tenants/cells/jobs/cells/leases/l/cells/resolve"},
		{http.MethodPost, "/v1/tenants/cells/jobs/cells/leases/l/cells"},
		{http.MethodPost, "/v1/tenants/t%2Fcells/cells"},
	} {
		t.Run(tc.path, func(t *testing.T) {
			req := httptest.NewRequest(tc.method, tc.path, strings.NewReader(`{"name":null}`))
			w := httptest.NewRecorder()
			require.False(t, prepareCellRequest(w, req))
			require.Equal(t, http.StatusBadRequest, w.Code)
		})
	}
}

func TestCellHTTPPatchValidation(t *testing.T) {
	rt := toy.New(toy.WithProjects(celltest.UnrestrictedProjects{}))
	ctx := celltest.Context(context.Background())
	c, err := rt.CreateCell(ctx, jobdb.CreateCellRequest{TenantID: "t", Name: "root", Repo: "github.com/org/root"})
	require.NoError(t, err)
	handler := celltest.Handler(NewServer(rt))
	path := "/v1/tenants/t/cells/" + c.ID
	for _, tc := range []struct {
		name, body, etag string
		status           int
	}{
		{"missing precondition", `{"description":"new"}`, "", 428},
		{"weak precondition", `{"description":"new"}`, `W/"x"`, 400},
		{"stale precondition", `{"description":"new"}`, `"stale"`, 412},
		{"null metadata", `{"metadata":null}`, fmt.Sprintf("%q", c.Revision), 400},
		{"unknown field", `{"unknown":1}`, fmt.Sprintf("%q", c.Revision), 400},
		{"empty patch", `{}`, fmt.Sprintf("%q", c.Revision), 400},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPatch, path, strings.NewReader(tc.body))
			req.Header.Set("Content-Type", "application/json")
			if tc.etag != "" {
				req.Header.Set("If-Match", tc.etag)
			}
			w := httptest.NewRecorder()
			handler.ServeHTTP(w, req)
			require.Equal(t, tc.status, w.Code, w.Body.String())
			got, err := rt.GetCell(ctx, jobdb.CellKey{TenantID: "t", CellID: c.ID})
			require.NoError(t, err)
			require.Equal(t, c, got)
		})
	}
	req := httptest.NewRequest(http.MethodPatch, path, strings.NewReader(`{"metadata":{"nested":[null,true,{"n":2}]}}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("If-Match", fmt.Sprintf("%q", c.Revision))
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, req)
	require.Equal(t, 200, w.Code, w.Body.String())
	require.NotEmpty(t, w.Header().Get("ETag"))
	require.Equal(t, "no-store", w.Header().Get("Cache-Control"))
}

func TestCellHTTPRequiresAuthority(t *testing.T) {
	handler := NewServer(toy.New(toy.WithProjects(celltest.UnrestrictedProjects{})))
	for _, method := range []string{http.MethodGet, http.MethodPatch} {
		req := httptest.NewRequest(method, "/v1/tenants/t/cells/missing", strings.NewReader(`{"description":"new"}`))
		req.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, req)
		require.Equal(t, 403, w.Code, w.Body.String())
	}
}

func TestCellArchiveRoutesRemoved(t *testing.T) {
	backend := toy.New(toy.WithProjects(celltest.UnrestrictedProjects{}))
	ctx := celltest.Context(context.Background())
	handler := celltest.Handler(NewServer(backend))
	const scope = "test"
	first, err := backend.CreateCell(ctx, jobdb.CreateCellRequest{TenantID: scope, Name: "one", Repo: "example.test/one"})
	require.NoError(t, err)
	second, err := backend.CreateCell(ctx, jobdb.CreateCellRequest{TenantID: scope, Name: "two", Repo: "example.test/two"})
	require.NoError(t, err)
	key := jobdb.CellKey{TenantID: scope, CellID: first.ID}
	for _, family := range []string{"tenants", "projects"} {
		t.Run(family, func(t *testing.T) {
			base := "/v1/" + family + "/" + scope + "/cells"
			for _, action := range []string{"archive", "unarchive"} {
				request := httptest.NewRequest(http.MethodPost, base+"/"+first.ID+"/"+action, nil)
				request.Header.Set("If-Match", fmt.Sprintf("%q", first.Revision))
				response := httptest.NewRecorder()
				handler.ServeHTTP(response, request)
				require.Equal(t, http.StatusNotFound, response.Code, response.Body.String())
				stored, err := backend.GetCell(ctx, key)
				require.NoError(t, err)
				require.Equal(t, first, stored)
			}
			list := func(path string) (string, string) {
				t.Helper()
				response := httptest.NewRecorder()
				handler.ServeHTTP(response, httptest.NewRequest(http.MethodGet, path, nil))
				require.Equal(t, http.StatusOK, response.Code, response.Body.String())
				var page struct {
					Cells []map[string]json.RawMessage `json:"cells"`
					Next  string                       `json:"nextPageToken"`
				}
				require.NoError(t, json.Unmarshal(response.Body.Bytes(), &page))
				require.Len(t, page.Cells, 1)
				require.NotContains(t, page.Cells[0], "archivedAt")
				require.JSONEq(t, `"ACTIVE"`, string(page.Cells[0]["state"]))
				var id string
				require.NoError(t, json.Unmarshal(page.Cells[0]["id"], &id))
				return id, page.Next
			}
			query := base + "?state=ACTIVE&pageSize=1"
			firstID, next := list(query)
			require.NotEmpty(t, next)
			secondID, next := list(query + "&pageToken=" + next)
			require.Empty(t, next)
			require.ElementsMatch(t, []string{first.ID, second.ID}, []string{firstID, secondID})
		})
	}
}

func TestCellRetirementKeepsHistory(t *testing.T) {
	backend := toy.New(toy.WithProjects(celltest.UnrestrictedProjects{}))
	ctx := celltest.Context(context.Background())
	handler := NewServer(backend)
	create := jobdb.CreateCellRequest{TenantID: "test", Name: "one", Repo: "example.test/one"}
	cell, err := backend.CreateCell(ctx, create)
	require.NoError(t, err)
	submit := jobdb.SubmitJobRequest{Job: jobdb.SubmitJob{
		TenantId: create.TenantID, Cell: create.Name, CellRepo: create.Repo, JobType: "work",
		JobID: "history", Data: jobdb.NewTaskDataOrPanic("in"),
	}}
	historical, err := backend.SubmitJob(ctx, submit)
	require.NoError(t, err)
	retire := func(etag string, authorized bool) *httptest.ResponseRecorder {
		request := httptest.NewRequest(http.MethodPost, "/v1/tenants/test/cells/"+cell.ID+"/retire", nil)
		if etag != "" {
			request.Header.Set("If-Match", etag)
		}
		response := httptest.NewRecorder()
		if authorized {
			celltest.Handler(handler).ServeHTTP(response, request)
		} else {
			handler.ServeHTTP(response, request)
		}
		return response
	}
	etag := fmt.Sprintf("%q", cell.Revision)
	for _, failure := range []struct {
		etag       string
		authorized bool
		want       *jobdb.CellError
	}{
		{etag, false, jobdb.ErrCellForbidden},
		{"", true, jobdb.ErrCellPreconditionRequired},
		{`"stale"`, true, jobdb.ErrCellPrecondition},
		{etag, true, jobdb.ErrCellBusy},
	} {
		response := retire(failure.etag, failure.authorized)
		require.Equal(t, failure.want.Status, response.Code, response.Body.String())
		require.Contains(t, response.Body.String(), failure.want.Code)
	}
	goalComplete(t, backend, historical, true)
	response := retire(etag, true)
	require.Equal(t, http.StatusOK, response.Code, response.Body.String())
	var retired jobdb.Cell
	require.NoError(t, json.Unmarshal(response.Body.Bytes(), &retired))
	require.Equal(t, cell.ID, retired.ID)
	require.Equal(t, jobdb.CellRetired, retired.State)
	require.NotContains(t, response.Body.String(), `"archivedAt"`)
	_, err = backend.GetChapter(ctx, jobdb.ChapterRef{JobKey: historical.JobKey, Ordinal: 1})
	require.NoError(t, err)
	submit.Job.JobID = "new"
	_, err = backend.SubmitJob(ctx, submit)
	require.ErrorIs(t, err, jobdb.ErrCellRetired)
}
