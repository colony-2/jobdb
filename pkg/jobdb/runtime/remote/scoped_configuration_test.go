package remote_test

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/celltest"
	"github.com/colony-2/jobdb/pkg/jobdb/configuration"
	"github.com/colony-2/jobdb/pkg/jobdb/runtime/remote"
	"github.com/stretchr/testify/require"
)

func TestNamedCellConfigurationHTTP(t *testing.T) {
	for _, backend := range []string{"sqlite", "toy"} {
		t.Run(backend, func(t *testing.T) {
			const tenant = "demo"
			const sentinel = `"do-not-disclose-config-value"`
			runtime := configurationBackend(t, backend)
			admin := runtime.(jobdb.ConfigurationAdmin)
			local := runtime.(jobdb.CellConfigurationAdmin)
			ctx := celltest.Context(t.Context())
			cell := scopedCell(t, runtime, ctx, tenant, "build")
			foreign := scopedCell(t, runtime, ctx, "foreign", "build")
			scopedCell(t, runtime, ctx, "foreign", "foreign-only")
			key := jobdb.CellKey{TenantID: tenant, CellID: cell.ID}
			for cellKey, value := range map[jobdb.CellKey]string{key: sentinel, {TenantID: "foreign", CellID: foreign.ID}: `"foreign"`} {
				snapshot, err := local.GetCellConfiguration(ctx, cellKey)
				require.NoError(t, err)
				_, err = local.SetCellConfigurationValue(ctx, jobdb.SetCellConfigurationValueRequest{CellKey: cellKey, Name: "local", Value: json.RawMessage(value), ExpectedRevision: snapshot.Revision})
				require.NoError(t, err)
			}
			_, err := admin.SetTenantConfigurationValue(ctx, jobdb.SetTenantConfigurationValueRequest{TenantID: tenant, Name: "inherited", Value: json.RawMessage(`true`)})
			require.NoError(t, err)
			handler := remote.NewServer(runtime)
			get := func(path, header, token string) *httptest.ResponseRecorder {
				request := httptest.NewRequest(http.MethodGet, path, nil)
				if header != "" {
					request.Header.Set(header, token)
				}
				response := httptest.NewRecorder()
				handler.ServeHTTP(response, request)
				return response
			}
			path := "/v1/projects/demo/cells/by-name/build/configuration"
			response := get(path, "", "")
			require.Equal(t, 200, response.Code, response.Body.String())
			var named jobdb.ConfigurationSnapshot
			require.NoError(t, json.Unmarshal(response.Body.Bytes(), &named))
			job, err := runtime.SubmitJob(ctx, scopedJob(tenant, "named-config-job", "build"))
			require.NoError(t, err)
			lease := scopedLease(t, runtime, ctx, job.JobKey, "worker", "")
			require.Equal(t, named, func() jobdb.ConfigurationSnapshot {
				snapshot, err := lease.GetConfiguration(ctx)
				require.NoError(t, err)
				return snapshot
			}())
			chapter := jobdb.Chapter{Ordinal: 1, TaskType: "recipe", CreatedAt: time.Now().UTC(), Body: jobdb.JobAttemptOutcomeChapter{Outcome: jobdb.ApplicationOutputOutcome{Output: jobdb.ApplicationOutputBytes{Data: json.RawMessage(`"done"`)}}}}
			require.NoError(t, lease.Complete(ctx, jobdb.CompleteExecutionRequest{Status: "success", Chapter: &chapter}))
			name := "build-next"
			registry := runtime.(jobdb.CellRuntime)
			renamed, err := registry.UpdateCell(ctx, jobdb.UpdateCellRequest{CellKey: key, IfMatch: `"` + cell.Revision + `"`, Name: &name})
			require.NoError(t, err)
			_, err = registry.RetireCell(ctx, jobdb.RetireCellRequest{CellKey: key, IfMatch: `"` + renamed.Revision + `"`})
			require.NoError(t, err)
			for _, api := range []string{"projects", "tenants"} {
				for _, name := range []string{"build", "build-next"} {
					for _, query := range []string{"", "?view=local"} {
						path := "/v1/" + api + "/demo/cells/by-name/" + name + "/configuration" + query
						response := get(path, "", "")
						require.Equal(t, 200, response.Code, response.Body.String())
						require.Equal(t, "no-store", response.Header().Get("Cache-Control"))
						var snapshot jobdb.ConfigurationSnapshot
						require.NoError(t, json.Unmarshal(response.Body.Bytes(), &snapshot))
						require.Equal(t, configuration.ETag(snapshot.Revision), response.Header().Get("ETag"))
						if query == "" {
							require.Equal(t, named, snapshot)
						} else {
							require.Equal(t, map[string]json.RawMessage{"local": json.RawMessage(sentinel)}, snapshot.Values)
						}
						for _, denial := range []struct{ header, token string }{
							{"X-JobDB-Lease-Token", "jdb-o2.placeholder"}, {"Authorization", "bearer jdb-o2.placeholder"},
							{"Authorization", "Bearer jdb-m2.placeholder"},
						} {
							denied := get(path, denial.header, denial.token)
							require.Equal(t, 403, denied.Code, denied.Body.String())
							require.NotContains(t, denied.Body.String(), sentinel)
						}
					}
				}
			}
			for _, query := range []string{"", "?view=local"} {
				for _, name := range []string{"Build", "unknown", "foreign-only"} {
					missing := "/v1/projects/demo/cells/by-name/" + name + "/configuration" + query
					require.Equal(t, 404, get(missing, "", "").Code)
				}
			}
			foreignRead := get("/v1/projects/foreign/cells/by-name/build/configuration", "", "")
			require.Equal(t, 200, foreignRead.Code)
			require.Contains(t, foreignRead.Body.String(), `"local":"foreign"`)
			require.Equal(t, 403, get("/v1/projects/demo/cells", "", "").Code)
			for _, query := range []string{"?view=", "?view=effective", "?view=local&view=local", "?view=%6cocal", "?unknown=true", "?view=local;bad"} {
				require.Equal(t, 400, get(path+query, "", "").Code)
			}
			configurationService(t, runtime).Limits.MaxEntries = 1
			require.Equal(t, 200, get(path+"?view=local", "", "").Code)
			require.Equal(t, 200, get("/v1/projects/demo/configuration", "", "").Code)
			response = get(path, "", "")
			require.Equal(t, 500, response.Code)
			require.Contains(t, response.Body.String(), "configuration_read_too_large")
			require.NotContains(t, response.Body.String(), sentinel)

			service := configurationService(t, runtime)
			service.Store = configurationReadStore{Store: service.Store, read: func(context.Context) error { return io.ErrUnexpectedEOF }}
			require.Equal(t, 200, get(path+"?view=local", "", "").Code)
			require.Equal(t, 501, get(path, "", "").Code)
		})
	}
}

func scopedJob(tenant, id, cell string) jobdb.SubmitJobRequest {
	return jobdb.SubmitJobRequest{Job: jobdb.SubmitJob{TenantId: tenant, JobID: id, JobType: "recipe", Cell: cell, Data: jobdb.NewTaskDataOrPanic("input")}}
}

func scopedCell(t *testing.T, runtime jobdb.WorkflowRuntime, ctx context.Context, tenant, name string) jobdb.Cell {
	t.Helper()
	cell, err := runtime.(jobdb.CellRuntime).CreateCell(ctx, jobdb.CreateCellRequest{TenantID: tenant, Name: name, Repo: "example.test/" + name})
	require.NoError(t, err)
	return cell
}

func scopedLease(t *testing.T, runtime jobdb.WorkflowRuntime, ctx context.Context, key jobdb.JobKey, worker, task string) jobdb.ExecutionLease {
	t.Helper()
	lease, err := runtime.GetJobLease(ctx, jobdb.GetJobLeaseRequest{JobKey: key, WorkerID: worker, Routes: []jobdb.Route{{JobType: "recipe", TaskType: task}}, LeaseDuration: time.Minute})
	require.NoError(t, err)
	require.NotNil(t, lease)
	return lease
}

type configurationProjectAdmission struct {
	celltest.UnrestrictedProjects
	denyWrites atomic.Bool
}

func (projects *configurationProjectAdmission) AdmitWrite(context.Context, string) error {
	if projects.denyWrites.Load() {
		return jobdb.ErrProjectUnavailable
	}
	return nil
}

func TestScopedConfigurationCellAdministrationHTTP(t *testing.T) {
	for _, backend := range []string{"sqlite", "toy"} {
		for _, route := range []string{"tenants", "projects"} {
			t.Run(backend+"/"+route, func(t *testing.T) {
				const tenant = "demo"
				projects := &configurationProjectAdmission{}
				runtime := configurationBackendWithProjects(t, backend, projects)
				ctx := celltest.Context(t.Context())
				owner := scopedCell(t, runtime, ctx, tenant, "build")
				sibling := scopedCell(t, runtime, ctx, tenant, "task-route")
				foreign := scopedCell(t, runtime, ctx, "foreign", "build")
				handler := celltest.Handler(remote.NewServer(runtime))
				path := func(project, cellID string) string {
					return "/v1/" + route + "/" + project + "/cells/" + cellID + "/configuration"
				}
				call := func(method, target, body, etag, header, credential string, status int) *httptest.ResponseRecorder {
					request := httptest.NewRequest(method, target, strings.NewReader(body))
					if body != "" {
						request.Header.Set("Content-Type", "application/json")
					}
					if etag != "" {
						request.Header.Set("If-Match", etag)
					}
					if header != "" {
						request.Header.Set(header, credential)
					}
					response := httptest.NewRecorder()
					handler.ServeHTTP(response, request)
					require.Equal(t, status, response.Code, "%s %s: %s", method, target, response.Body.String())
					require.Equal(t, "no-store", response.Header().Get("Cache-Control"))
					return response
				}
				get := func(target string) jobdb.ConfigurationSnapshot {
					response := call(http.MethodGet, target, "", "", "", "", http.StatusOK)
					var snapshot jobdb.ConfigurationSnapshot
					require.NoError(t, json.Unmarshal(response.Body.Bytes(), &snapshot))
					require.Equal(t, configuration.ETag(snapshot.Revision), response.Header().Get("ETag"))
					return snapshot
				}
				ownerPath, siblingPath := path(tenant, owner.ID), path(tenant, sibling.ID)
				foreignPath, mismatchedPath := path("foreign", foreign.ID), path(tenant, foreign.ID)
				const setBody, removeBody = `{"name":"key","value":1}`, `{"name":"key"}`
				call(http.MethodPost, siblingPath+"/set", setBody, configuration.ETag(get(siblingPath).Revision), "", "", http.StatusNoContent)
				siblingBefore, foreignBefore := get(siblingPath), get(foreignPath)
				foreignTag := configuration.ETag(foreignBefore.Revision)
				call(http.MethodGet, mismatchedPath, "", "", "", "", http.StatusNotFound)
				call(http.MethodPost, mismatchedPath+"/set", setBody, foreignTag, "", "", http.StatusNotFound)
				call(http.MethodPost, mismatchedPath+"/remove", removeBody, foreignTag, "", "", http.StatusNotFound)
				require.Equal(t, foreignBefore, get(foreignPath))

				initialTag := configuration.ETag(get(ownerPath).Revision)
				call(http.MethodPost, ownerPath+"/set", `{"name":"key","value":null}`, "", "", "", http.StatusPreconditionRequired)
				call(http.MethodPost, ownerPath+"/set", `{"name":"key","value":null}`, "W/"+initialTag, "", "", http.StatusBadRequest)
				call(http.MethodPost, ownerPath+"/set", `{"name":"key","value":null,"value":true}`, initialTag, "", "", http.StatusBadRequest)
				for _, operation := range []struct{ method, suffix, body string }{
					{http.MethodGet, "", ""},
					{http.MethodPost, "/set", setBody},
					{http.MethodPost, "/remove", removeBody},
				} {
					for _, credential := range []struct{ header, value string }{
						{"X-JobDB-Lease-Token", "jdb-o2.placeholder"},
						{"Authorization", "bearer jdb-o2.placeholder"},
						{"Authorization", "Bearer jdb-m2.placeholder"},
					} {
						call(operation.method, ownerPath+operation.suffix, operation.body, initialTag, credential.header, credential.value, http.StatusForbidden)
					}
				}
				call(http.MethodPost, ownerPath+"/set", setBody, initialTag, "", "", http.StatusNoContent)
				before := get(ownerPath)
				require.JSONEq(t, "1", string(before.Values["key"]))
				require.Equal(t, siblingBefore, get(siblingPath))
				tag := configuration.ETag(before.Revision)
				call(http.MethodPost, ownerPath+"/remove", removeBody, initialTag, "", "", http.StatusPreconditionFailed)
				projects.denyWrites.Store(true)
				call(http.MethodPost, ownerPath+"/set", `{"name":"key","value":2}`, tag, "", "", http.StatusServiceUnavailable)
				call(http.MethodPost, ownerPath+"/remove", removeBody, tag, "", "", http.StatusServiceUnavailable)
				require.Equal(t, before, get(ownerPath))
				projects.denyWrites.Store(false)
				call(http.MethodPost, ownerPath+"/remove", removeBody, tag, "", "", http.StatusNoContent)
				require.Empty(t, get(ownerPath).Values)
				require.Equal(t, siblingBefore, get(siblingPath))
			})
		}
	}
}
