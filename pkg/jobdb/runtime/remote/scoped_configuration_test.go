package remote_test

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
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
			base := celltest.Context(t.Context())
			ctx := jobdb.WithTenantConfigurationPolicy(base, func(string, jobdb.TenantConfigurationAction) bool { return true })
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
			core := remote.NewServer(runtime)
			handler := http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
				if identity := request.Header.Get("X-Verified-Tenant"); identity != "" {
					request = request.WithContext(jobdb.WithTenantConfigurationPolicy(request.Context(), func(id string, action jobdb.TenantConfigurationAction) bool {
						return id == identity && action == jobdb.TenantConfigurationRead
					}))
				}
				core.ServeHTTP(w, request)
			})
			get := func(path, identity, header, token string) *httptest.ResponseRecorder {
				request := httptest.NewRequest(http.MethodGet, path, nil)
				request.Header.Set("X-Verified-Tenant", identity)
				if header != "" {
					request.Header.Set(header, token)
				}
				response := httptest.NewRecorder()
				handler.ServeHTTP(response, request)
				return response
			}
			path := "/v1/projects/demo/cells/by-name/build/configuration"
			response := get(path, tenant, "", "")
			require.Equal(t, 200, response.Code, response.Body.String())
			var named jobdb.ConfigurationSnapshot
			require.NoError(t, json.Unmarshal(response.Body.Bytes(), &named))
			job, err := runtime.SubmitJob(base, scopedJob(tenant, "named-config-job", "build"))
			require.NoError(t, err)
			lease := scopedLease(t, runtime, base, job.JobKey, "worker", "")
			require.Equal(t, named, func() jobdb.ConfigurationSnapshot {
				snapshot, err := lease.GetConfiguration(base)
				require.NoError(t, err)
				return snapshot
			}())
			chapter := jobdb.Chapter{Ordinal: 1, TaskType: "recipe", CreatedAt: time.Now().UTC(), Body: jobdb.JobAttemptOutcomeChapter{Outcome: jobdb.ApplicationOutputOutcome{Output: jobdb.ApplicationOutputBytes{Data: json.RawMessage(`"done"`)}}}}
			require.NoError(t, lease.Complete(base, jobdb.CompleteExecutionRequest{Status: "success", Chapter: &chapter}))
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
						response := get(path, tenant, "", "")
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
						for _, denial := range []struct{ identity, header, token string }{
							{}, {"foreign", "", ""}, {"", "Authorization", "Bearer mere-bearer"},
							{tenant, "X-JobDB-Lease-Token", "jdb-o2.placeholder"}, {tenant, "Authorization", "bearer jdb-o2.placeholder"},
							{tenant, "Authorization", "Bearer jdb-m2.placeholder"},
						} {
							denied := get(path, denial.identity, denial.header, denial.token)
							require.Equal(t, 403, denied.Code, denied.Body.String())
							require.NotContains(t, denied.Body.String(), sentinel)
						}
					}
				}
			}
			for _, query := range []string{"", "?view=local"} {
				for _, name := range []string{"Build", "unknown", "foreign-only"} {
					missing := "/v1/projects/demo/cells/by-name/" + name + "/configuration" + query
					require.Equal(t, 404, get(missing, tenant, "", "").Code)
					require.Equal(t, 403, get(missing, "", "", "").Code)
				}
			}
			foreignRead := get("/v1/projects/foreign/cells/by-name/build/configuration", "foreign", "", "")
			require.Equal(t, 200, foreignRead.Code)
			require.Contains(t, foreignRead.Body.String(), `"local":"foreign"`)
			require.Equal(t, 403, get("/v1/projects/demo/cells", tenant, "", "").Code)
			for _, query := range []string{"?view=", "?view=effective", "?view=local&view=local", "?view=%6cocal", "?unknown=true", "?view=local;bad"} {
				require.Equal(t, 400, get(path+query, tenant, "", "").Code)
			}
			configurationService(t, runtime).Limits.MaxEntries = 1
			require.Equal(t, 200, get(path+"?view=local", tenant, "", "").Code)
			require.Equal(t, 200, get("/v1/projects/demo/configuration", tenant, "", "").Code)
			response = get(path, tenant, "", "")
			require.Equal(t, 500, response.Code)
			require.Contains(t, response.Body.String(), "configuration_read_too_large")
			require.NotContains(t, response.Body.String(), sentinel)

			service := configurationService(t, runtime)
			service.Store = configurationReadStore{Store: service.Store, read: func(context.Context) error { return io.ErrUnexpectedEOF }}
			require.Equal(t, 200, get(path+"?view=local", tenant, "", "").Code)
			require.Equal(t, 501, get(path, tenant, "", "").Code)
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

type scopedPolicyTransport struct{ http.RoundTripper }

func (transport scopedPolicyTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	request := req.Clone(req.Context())
	if strings.Contains(request.URL.EscapedPath(), "/cells/") {
		request.Header.Set("X-Test-Identity", "tenant-config")
	}
	return transport.RoundTripper.RoundTrip(request)
}

func TestScopedConfigurationCellConformance(t *testing.T) {
	for _, backend := range []string{"toy", "sqlite"} {
		for _, transport := range []string{"embedded", "tenants", "projects"} {
			t.Run(backend+"/"+transport, func(t *testing.T) {
				const tenant = "scoped-tenant"
				const otherTenant = "other-tenant"
				base := celltest.Context(context.Background())
				policy := func(id string, action jobdb.TenantConfigurationAction) bool { return id == tenant }
				ctx := jobdb.WithTenantConfigurationPolicy(base, policy)
				runtime := configurationBackend(t, backend)
				owner := scopedCell(t, runtime, base, tenant, "owning")
				other := scopedCell(t, runtime, base, tenant, "task-route")
				foreign := scopedCell(t, runtime, base, otherTenant, "owning")
				var server *httptest.Server
				if transport != "embedded" {
					core := remote.NewServer(runtime)
					server = httptest.NewServer(celltest.Handler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
						if r.Header.Get("X-Test-Identity") == "tenant-config" {
							r = r.WithContext(jobdb.WithTenantConfigurationPolicy(r.Context(), policy))
						}
						core.ServeHTTP(w, r)
					})))
					t.Cleanup(server.Close)
					unauthorized, err := remote.New(server.URL, nil)
					require.NoError(t, err)
					_, err = unauthorized.GetCellConfiguration(base, jobdb.CellKey{TenantID: tenant, CellID: owner.ID})
					require.ErrorIs(t, err, jobdb.ErrConfigurationForbidden)
					ownerPath := "/v1/projects/" + tenant + "/cells/" + owner.ID + "/configuration"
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
						request.Header.Set("X-Test-Identity", "tenant-config")
						if input.tag != "" {
							request.Header.Set("If-Match", input.tag)
						}
						response, err := server.Client().Do(request)
						require.NoError(t, err)
						response.Body.Close()
						require.Equal(t, input.status, response.StatusCode)
						require.Equal(t, "no-store", response.Header.Get("Cache-Control"))
					}
					authorized := *server.Client()
					authorized.Transport = scopedPolicyTransport{authorized.Transport}
					newRuntime := remote.New
					if transport == "projects" {
						newRuntime = remote.NewProjectRuntime
					}
					client, err := newRuntime(server.URL, &authorized)
					require.NoError(t, err)
					runtime = client
				}
				admin := runtime.(jobdb.CellConfigurationAdmin)
				tenantAdmin := runtime.(jobdb.ConfigurationAdmin)
				ownerKey := jobdb.CellKey{TenantID: tenant, CellID: owner.ID}
				otherKey := jobdb.CellKey{TenantID: tenant, CellID: other.ID}
				if transport == "embedded" {
					_, err := admin.GetCellConfiguration(base, ownerKey)
					require.ErrorIs(t, err, jobdb.ErrConfigurationForbidden)
					readOnly := jobdb.WithTenantConfigurationPolicy(base, func(id string, action jobdb.TenantConfigurationAction) bool {
						return id == tenant && action == jobdb.TenantConfigurationRead
					})
					_, err = admin.SetCellConfigurationValue(readOnly, jobdb.SetCellConfigurationValueRequest{CellKey: ownerKey, Name: "x", Value: json.RawMessage(`1`)})
					require.ErrorIs(t, err, jobdb.ErrConfigurationForbidden)
					_, err = admin.RemoveCellConfigurationValue(readOnly, jobdb.RemoveCellConfigurationValueRequest{CellKey: ownerKey, Name: "x"})
					require.ErrorIs(t, err, jobdb.ErrConfigurationForbidden)
				}
				_, err := admin.GetCellConfiguration(ctx, jobdb.CellKey{TenantID: otherTenant, CellID: foreign.ID})
				require.ErrorIs(t, err, jobdb.ErrConfigurationForbidden)
				_, err = admin.GetCellConfiguration(ctx, jobdb.CellKey{TenantID: tenant, CellID: foreign.ID})
				require.ErrorIs(t, err, jobdb.ErrCellNotFound)
				local, err := admin.GetCellConfiguration(ctx, ownerKey)
				require.NoError(t, err)
				otherLocal, err := admin.GetCellConfiguration(ctx, otherKey)
				require.NoError(t, err)
				_, err = admin.SetCellConfigurationValue(ctx, jobdb.SetCellConfigurationValueRequest{CellKey: otherKey, Name: "foreign", Value: json.RawMessage(`true`), ExpectedRevision: otherLocal.Revision})
				require.NoError(t, err)
				values := []string{`false`, `0`, `""`, `[]`, `{}`, `null`}
				for index := range values {
					name := string(rune('a' + index))
					_, err := tenantAdmin.SetTenantConfigurationValue(ctx, jobdb.SetTenantConfigurationValueRequest{TenantID: tenant, Name: name, Value: json.RawMessage(`"tenant"`)})
					require.NoError(t, err)
				}
				tenantSnapshot, err := tenantAdmin.GetTenantConfiguration(base, tenant)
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
				tenantOnly, err := tenantAdmin.GetTenantConfiguration(base, tenant)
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
				for _, name := range []string{"b", "c", "d", "e"} {
					current, err = admin.RemoveCellConfigurationValue(ctx, jobdb.RemoveCellConfigurationValueRequest{CellKey: ownerKey, Name: name, ExpectedRevision: current})
					require.NoError(t, err)
				}
				tenantOnly, err = tenantAdmin.GetTenantConfiguration(base, tenant)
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
