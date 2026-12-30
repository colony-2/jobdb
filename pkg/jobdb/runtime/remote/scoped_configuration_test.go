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

func TestScopedConfigurationCellConformance(t *testing.T) {
	for _, backend := range []string{"toy", "sqlite"} {
		for _, transport := range []string{"embedded", "tenants", "projects"} {
			t.Run(backend+"/"+transport, func(t *testing.T) {
				const tenant = "scoped-tenant"
				const otherTenant = "other-tenant"
				ctx := celltest.Context(t.Context())
				runtime := configurationBackend(t, backend)
				owner := scopedCell(t, runtime, ctx, tenant, "owning")
				other := scopedCell(t, runtime, ctx, tenant, "task-route")
				foreign := scopedCell(t, runtime, ctx, otherTenant, "owning")
				var server *httptest.Server
				if transport != "embedded" {
					server = httptest.NewServer(celltest.Handler(remote.NewServer(runtime)))
					t.Cleanup(server.Close)
					ownerPath := "/v1/" + transport + "/" + tenant + "/cells/" + owner.ID + "/configuration"
					for _, input := range []struct {
						body, tag string
						status    int
					}{
						{`{"name":"x","value":null}`, "", 428},
						{`{"name":"x","value":null}`, `W/"cfg"`, 400},
						{`{"name":"x","value":null,"value":true}`, `"cfg"`, 400},
					} {
						request, err := http.NewRequest(http.MethodPost, server.URL+ownerPath+"/set", strings.NewReader(input.body))
						require.NoError(t, err)
						request.Header.Set("Content-Type", "application/json")
						if input.tag != "" {
							request.Header.Set("If-Match", input.tag)
						}
						response, err := server.Client().Do(request)
						require.NoError(t, err)
						response.Body.Close()
						require.Equal(t, input.status, response.StatusCode)
						require.Equal(t, "no-store", response.Header.Get("Cache-Control"))
					}
					for _, operation := range []struct{ method, suffix, body string }{
						{http.MethodGet, "", ""},
						{http.MethodPost, "/set", `{"name":"x","value":1}`},
						{http.MethodPost, "/remove", `{"name":"x"}`},
					} {
						for _, credential := range []struct{ header, value string }{
							{"X-JobDB-Lease-Token", "jdb-o2.placeholder"},
							{"Authorization", "bearer jdb-o2.placeholder"},
							{"Authorization", "Bearer jdb-m2.placeholder"},
						} {
							request, err := http.NewRequest(operation.method, server.URL+ownerPath+operation.suffix, strings.NewReader(operation.body))
							require.NoError(t, err)
							request.Header.Set(credential.header, credential.value)
							response, err := server.Client().Do(request)
							require.NoError(t, err)
							response.Body.Close()
							require.Equal(t, http.StatusForbidden, response.StatusCode)
						}
					}
					newRuntime := remote.New
					if transport == "projects" {
						newRuntime = remote.NewProjectRuntime
					}
					client, err := newRuntime(server.URL, server.Client())
					require.NoError(t, err)
					runtime = client
				}
				admin := runtime.(jobdb.CellConfigurationAdmin)
				tenantAdmin := runtime.(jobdb.ConfigurationAdmin)
				ownerKey := jobdb.CellKey{TenantID: tenant, CellID: owner.ID}
				otherKey := jobdb.CellKey{TenantID: tenant, CellID: other.ID}
				foreignKey := jobdb.CellKey{TenantID: otherTenant, CellID: foreign.ID}
				foreignBefore, err := admin.GetCellConfiguration(ctx, foreignKey)
				require.NoError(t, err)
				mismatchedKey := jobdb.CellKey{TenantID: tenant, CellID: foreign.ID}
				_, err = admin.GetCellConfiguration(ctx, mismatchedKey)
				require.ErrorIs(t, err, jobdb.ErrCellNotFound)
				_, err = admin.SetCellConfigurationValue(ctx, jobdb.SetCellConfigurationValueRequest{CellKey: mismatchedKey, Name: "x", Value: json.RawMessage(`1`), ExpectedRevision: foreignBefore.Revision})
				require.ErrorIs(t, err, jobdb.ErrCellNotFound)
				_, err = admin.RemoveCellConfigurationValue(ctx, jobdb.RemoveCellConfigurationValueRequest{CellKey: mismatchedKey, Name: "x", ExpectedRevision: foreignBefore.Revision})
				require.ErrorIs(t, err, jobdb.ErrCellNotFound)
				foreignAfter, err := admin.GetCellConfiguration(ctx, foreignKey)
				require.NoError(t, err)
				require.Equal(t, foreignBefore, foreignAfter)
				local, err := admin.GetCellConfiguration(ctx, ownerKey)
				require.NoError(t, err)
				otherLocal, err := admin.GetCellConfiguration(ctx, otherKey)
				require.NoError(t, err)
				_, err = admin.SetCellConfigurationValue(ctx, jobdb.SetCellConfigurationValueRequest{CellKey: otherKey, Name: "foreign", Value: json.RawMessage(`true`), ExpectedRevision: otherLocal.Revision})
				require.NoError(t, err)
				siblingBefore, err := admin.GetCellConfiguration(ctx, otherKey)
				require.NoError(t, err)
				values := []string{`false`, `0`, `""`, `[]`, `{}`, `null`}
				for index := range values {
					name := string(rune('a' + index))
					_, err := tenantAdmin.SetTenantConfigurationValue(ctx, jobdb.SetTenantConfigurationValueRequest{TenantID: tenant, Name: name, Value: json.RawMessage(`"tenant"`)})
					require.NoError(t, err)
				}
				tenantSnapshot, err := tenantAdmin.GetTenantConfiguration(ctx, tenant)
				require.NoError(t, err)
				renamed := "renamed"
				renamedOwner, err := runtime.(jobdb.CellRuntime).UpdateCell(ctx, jobdb.UpdateCellRequest{CellKey: ownerKey, IfMatch: `"` + owner.Revision + `"`, Name: &renamed})
				require.NoError(t, err)
				job, err := runtime.SubmitJob(ctx, scopedJob(tenant, "owning-job", "owning"))
				require.NoError(t, err)
				lease := scopedLease(t, runtime, ctx, job.JobKey, "first", "")
				before, err := lease.GetConfiguration(context.Background())
				require.NoError(t, err)
				require.Equal(t, tenantSnapshot, before)
				path := "/v1/" + transport + "/" + tenant + "/jobs/" + job.JobKey.JobId + "/leases/"
				if server != nil {
					token := lease.(interface{ LeaseToken() string }).LeaseToken()
					checkLeaseConfigurationHTTP(t, server, path+lease.LeaseID()+"/configuration", token, http.StatusOK, &before)
					checkLeaseConfigurationHTTP(t, server, path+lease.LeaseID()+"/configuration", "forged", http.StatusConflict, nil)
					checkLeaseConfigurationHTTP(t, server, path+"wrong-lease/configuration", token, http.StatusConflict, nil)
					checkLeaseConfigurationHTTP(t, server, path+lease.LeaseID()+"/effective-configuration", token, http.StatusNotFound, nil)
				}
				current := local.Revision
				for index, value := range values {
					name := string(rune('a' + index))
					current, err = admin.SetCellConfigurationValue(ctx, jobdb.SetCellConfigurationValueRequest{CellKey: ownerKey, Name: name, ExpectedRevision: current, Value: json.RawMessage(value)})
					require.NoError(t, err)
				}
				_, err = admin.RemoveCellConfigurationValue(ctx, jobdb.RemoveCellConfigurationValueRequest{CellKey: ownerKey, Name: "a", ExpectedRevision: local.Revision})
				require.ErrorIs(t, err, jobdb.ErrConfigurationRevisionMismatch)
				renamedAgain := "renamed-again"
				_, err = runtime.(jobdb.CellRuntime).UpdateCell(ctx, jobdb.UpdateCellRequest{CellKey: ownerKey, IfMatch: `"` + renamedOwner.Revision + `"`, Name: &renamedAgain})
				require.NoError(t, err)
				snapshot, err := lease.GetConfiguration(context.Background())
				require.NoError(t, err)
				require.NotEqual(t, before.Revision, snapshot.Revision)
				tenantOnly, err := tenantAdmin.GetTenantConfiguration(ctx, tenant)
				require.NoError(t, err)
				require.Equal(t, tenantSnapshot, tenantOnly)
				for index, value := range values {
					name := string(rune('a' + index))
					require.Equal(t, value, string(snapshot.Values[name]))
				}
				require.NotContains(t, snapshot.Values, "foreign")
				if server != nil {
					token := lease.(interface{ LeaseToken() string }).LeaseToken()
					checkLeaseConfigurationHTTP(t, server, path+lease.LeaseID()+"/configuration", token, http.StatusOK, &snapshot)
					delegated, err := runtime.(jobdb.LeaseDelegator).CreateDelegation(ctx, lease, jobdb.CreateDelegationRequest{Permissions: jobdb.DelegationPermissions{Read: &jobdb.DelegationChapters{Any: true}}})
					require.NoError(t, err)
					_, err = delegated.GetConfiguration(ctx)
					require.ErrorIs(t, err, jobdb.ErrLeasePermissionDenied)
					checkLeaseConfigurationHTTP(t, server, path+lease.LeaseID()+"/configuration", delegated.(interface{ LeaseToken() string }).LeaseToken(), http.StatusForbidden, nil)
				}
				_, err = tenantAdmin.SetTenantConfigurationValue(ctx, jobdb.SetTenantConfigurationValueRequest{TenantID: tenant, Name: "a", Value: json.RawMessage(`"current"`)})
				require.NoError(t, err)
				current, err = admin.RemoveCellConfigurationValue(ctx, jobdb.RemoveCellConfigurationValueRequest{CellKey: ownerKey, Name: "a", ExpectedRevision: current})
				require.NoError(t, err)
				_, err = tenantAdmin.RemoveTenantConfigurationValue(ctx, jobdb.RemoveTenantConfigurationValueRequest{TenantID: tenant, Name: "f"})
				require.NoError(t, err)
				current, err = admin.RemoveCellConfigurationValue(ctx, jobdb.RemoveCellConfigurationValueRequest{CellKey: ownerKey, Name: "f", ExpectedRevision: current})
				require.NoError(t, err)
				chapter, err := runtime.GetChapter(ctx, jobdb.ChapterRef{JobKey: job.JobKey, Ordinal: 0})
				require.NoError(t, err)
				require.NoError(t, lease.Reschedule(ctx, jobdb.RescheduleExecutionRequest{NextRoute: jobdb.Route{JobType: "recipe", TaskType: "task-route"}, TaskWait: &jobdb.TaskWait{InputOrdinal: 0, OutputOrdinal: 1, InputHash: chapter.InputHash, ResumeJobType: "recipe"}}))
				_, err = lease.GetConfiguration(ctx)
				require.ErrorIs(t, err, jobdb.ErrExecutionLeaseLost)
				lease = scopedLease(t, runtime, ctx, job.JobKey, "next", "task-route")
				previousRevision := snapshot.Revision
				snapshot, err = lease.GetConfiguration(context.Background())
				require.NoError(t, err)
				require.NotEqual(t, previousRevision, snapshot.Revision)
				require.Equal(t, `"current"`, string(snapshot.Values["a"]))
				require.Equal(t, `0`, string(snapshot.Values["b"]))
				require.NotContains(t, snapshot.Values, "f")
				require.NotContains(t, snapshot.Values, "foreign")
				siblingAfter, err := admin.GetCellConfiguration(ctx, otherKey)
				require.NoError(t, err)
				require.Equal(t, siblingBefore, siblingAfter)
				for _, name := range []string{"b", "c", "d", "e"} {
					current, err = admin.RemoveCellConfigurationValue(ctx, jobdb.RemoveCellConfigurationValueRequest{CellKey: ownerKey, Name: name, ExpectedRevision: current})
					require.NoError(t, err)
				}
				tenantOnly, err = tenantAdmin.GetTenantConfiguration(ctx, tenant)
				require.NoError(t, err)
				fallback, err := lease.GetConfiguration(context.Background())
				require.NoError(t, err)
				require.Equal(t, tenantOnly, fallback)
				if server != nil {
					token := lease.(interface{ LeaseToken() string }).LeaseToken()
					checkLeaseConfigurationHTTP(t, server, path+lease.LeaseID()+"/configuration", token, http.StatusOK, &fallback)
				}
			})
		}
	}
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

func TestScopedConfigurationProjectWriteAdmission(t *testing.T) {
	for _, backend := range []string{"sqlite", "toy"} {
		t.Run(backend, func(t *testing.T) {
			projects := &configurationProjectAdmission{}
			runtime := configurationBackendWithProjects(t, backend, projects)
			const tenant = "demo"
			cell := scopedCell(t, runtime, celltest.Context(t.Context()), tenant, "build")
			key := jobdb.CellKey{TenantID: tenant, CellID: cell.ID}
			server := httptest.NewServer(remote.NewServer(runtime))
			defer server.Close()
			client, err := remote.New(server.URL, server.Client())
			require.NoError(t, err)
			empty, err := client.GetCellConfiguration(t.Context(), key)
			require.NoError(t, err)
			_, err = client.SetCellConfigurationValue(t.Context(), jobdb.SetCellConfigurationValueRequest{CellKey: key, Name: "key", Value: json.RawMessage(`1`), ExpectedRevision: empty.Revision})
			require.NoError(t, err)
			before, err := client.GetCellConfiguration(t.Context(), key)
			require.NoError(t, err)
			projects.denyWrites.Store(true)
			_, err = client.SetCellConfigurationValue(t.Context(), jobdb.SetCellConfigurationValueRequest{CellKey: key, Name: "key", Value: json.RawMessage(`2`), ExpectedRevision: before.Revision})
			require.ErrorIs(t, err, jobdb.ErrConfigurationUnavailable)
			_, err = client.RemoveCellConfigurationValue(t.Context(), jobdb.RemoveCellConfigurationValueRequest{CellKey: key, Name: "key", ExpectedRevision: before.Revision})
			require.ErrorIs(t, err, jobdb.ErrConfigurationUnavailable)
			after, err := client.GetCellConfiguration(t.Context(), key)
			require.NoError(t, err)
			require.Equal(t, before, after)
		})
	}
}

func checkLeaseConfigurationHTTP(t *testing.T, server *httptest.Server, path, token string, status int, expected *jobdb.ConfigurationSnapshot) {
	t.Helper()
	req, err := http.NewRequest(http.MethodGet, server.URL+path, nil)
	require.NoError(t, err)
	req.Header.Set("X-JobDB-Lease-Token", token)
	res, err := server.Client().Do(req)
	require.NoError(t, err)
	defer res.Body.Close()
	require.Equal(t, status, res.StatusCode, path)
	if expected != nil {
		var snapshot jobdb.ConfigurationSnapshot
		require.NoError(t, json.NewDecoder(res.Body).Decode(&snapshot))
		require.Equal(t, *expected, snapshot)
		require.Equal(t, `"`+expected.Revision+`"`, res.Header.Get("ETag"))
		require.Equal(t, "no-store", res.Header.Get("Cache-Control"))
	}
}
