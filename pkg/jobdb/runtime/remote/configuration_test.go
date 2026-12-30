package remote_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/celltest"
	"github.com/colony-2/jobdb/pkg/jobdb/configuration"
	"github.com/colony-2/jobdb/pkg/jobdb/projectcatalog"
	"github.com/colony-2/jobdb/pkg/jobdb/runtime/remote"
	"github.com/colony-2/jobdb/pkg/jobdb/runtime/sqlite"
	"github.com/colony-2/jobdb/pkg/jobdb/runtime/toy"
	"github.com/colony-2/jobdb/pkg/jobdb/runtimetest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func configurationBackend(t *testing.T, kind string) jobdb.WorkflowRuntime {
	t.Helper()
	return configurationBackendWithProjects(t, kind, celltest.UnrestrictedProjects{})
}

func configurationBackendWithProjects(t *testing.T, kind string, projects jobdb.ProjectControl) jobdb.WorkflowRuntime {
	t.Helper()
	if kind == "toy" {
		return toy.New(toy.WithProjects(projects))
	}
	r, err := sqlite.NewFromConfig(celltest.Context(context.Background()), sqlite.Config{Projects: projects, DBPath: filepath.Join(t.TempDir(), "jobs.db")})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, r.Close(celltest.Context(context.Background()))) })
	return r
}

type configurationReadStore struct {
	configuration.Store
	read func(context.Context) error
}

func (store configurationReadStore) Read(ctx context.Context, tenant string) (jobdb.ConfigurationSnapshot, error) {
	if err := store.read(ctx); err != nil {
		return jobdb.ConfigurationSnapshot{}, err
	}
	return store.Store.Read(ctx, tenant)
}

func configurationService(t *testing.T, runtime jobdb.WorkflowRuntime) *configuration.Service {
	t.Helper()
	switch runtime := runtime.(type) {
	case *toy.Runtime:
		return runtime.Service
	case *sqlite.Runtime:
		return runtime.Service
	default:
		t.Fatalf("unexpected runtime: %T", runtime)
		return nil
	}
}

func TestConfigurationBlockedReadDoesNotHoldScheduler(t *testing.T) {
	for _, backend := range []string{"toy", "sqlite"} {
		t.Run(backend, func(t *testing.T) {
			ctx := celltest.Context(context.Background())
			runtime := configurationBackend(t, backend)
			service := configurationService(t, runtime)
			service.Limits.ReadTimeout = 30 * time.Second
			const tenant = "tenant"
			cell := scopedCell(t, runtime, ctx, tenant, "owner")
			job, err := runtime.SubmitJob(ctx, scopedJob(tenant, "reading", cell.Name))
			require.NoError(t, err)
			other, err := runtime.SubmitJob(ctx, scopedJob(tenant, "other", cell.Name))
			require.NoError(t, err)
			lease := scopedLease(t, runtime, ctx, job.JobKey, "reader", "")
			_, err = service.SetTenantConfigurationValue(ctx, jobdb.SetTenantConfigurationValueRequest{TenantID: tenant, Name: "mode", Value: json.RawMessage(`"tenant value"`)})
			require.NoError(t, err)

			entered, release := make(chan struct{}), make(chan struct{})
			unblock := sync.OnceFunc(func() { close(release) })
			var work sync.WaitGroup
			t.Cleanup(func() {
				unblock()
				work.Wait()
			})
			service.Store = configurationReadStore{Store: service.Store, read: func(ctx context.Context) error {
				close(entered)
				select {
				case <-release:
					return nil
				case <-ctx.Done():
					return ctx.Err()
				}
			}}
			type readResult struct {
				snapshot jobdb.ConfigurationSnapshot
				err      error
			}
			read := make(chan readResult, 1)
			work.Go(func() {
				snapshot, err := lease.GetConfiguration(ctx)
				read <- readResult{snapshot: snapshot, err: err}
			})
			select {
			case <-entered:
			case result := <-read:
				t.Fatalf("read did not reach the tenant store: %+v", result)
			case <-time.After(5 * time.Second):
				t.Fatal("read did not reach the tenant store")
			}

			waitForScheduler := func(name string, operation func() error) {
				t.Helper()
				done := make(chan error, 1)
				work.Go(func() { done <- operation() })
				select {
				case err := <-done:
					require.NoError(t, err, name)
				case result := <-read:
					t.Fatalf("configuration read returned before %s while the store was blocked: %+v", name, result)
				case <-time.After(5 * time.Second):
					t.Fatalf("%s stalled while the configuration store was blocked", name)
				}
			}
			waitForScheduler("unrelated lease acquisition", func() error {
				otherLease, err := runtime.GetJobLease(ctx, jobdb.GetJobLeaseRequest{JobKey: other.JobKey, WorkerID: "unrelated", Routes: []jobdb.Route{{JobType: "recipe"}}, LeaseDuration: time.Minute})
				if err == nil && otherLease == nil {
					return fmt.Errorf("unrelated job did not acquire a lease")
				}
				return err
			})
			waitForScheduler("cancellation of the reading job", func() error {
				return runtime.CancelJob(ctx, jobdb.CancelJobRequest{JobKey: job.JobKey, WorkerID: "operator"})
			})
			unblock()
			select {
			case result := <-read:
				require.ErrorIs(t, result.err, jobdb.ErrExecutionLeaseLost)
				require.Zero(t, result.snapshot)
			case <-time.After(5 * time.Second):
				t.Fatal("configuration read did not finish after unblocking the store")
			}
		})
	}
}

func TestConfigurationLeaseReadDeadline(t *testing.T) {
	for _, backend := range []string{"toy", "sqlite"} {
		for _, transport := range []string{"embedded", "tenants", "projects"} {
			for _, scenario := range []struct {
				name                string
				lease, storeTimeout time.Duration
				wait                bool
				want                error
				status              int
				code                string
			}{
				{"lease-expiry", 500 * time.Millisecond, 1500 * time.Millisecond, true, jobdb.ErrExecutionLeaseLost, http.StatusConflict, "execution_lease_lost"},
				{"store-timeout", 5 * time.Second, 75 * time.Millisecond, true, jobdb.ErrConfigurationUnavailable, http.StatusServiceUnavailable, "configuration_unavailable"},
				{"store-unavailable", 5 * time.Second, 1500 * time.Millisecond, false, jobdb.ErrConfigurationUnavailable, http.StatusServiceUnavailable, "configuration_unavailable"},
			} {
				t.Run(backend+"/"+transport+"/"+scenario.name, func(t *testing.T) {
					base := configurationBackend(t, backend)
					service := configurationService(t, base)
					service.Limits.ReadTimeout = scenario.storeTimeout
					deadlineSeen := make(chan time.Time, 1)
					service.Store = configurationReadStore{Store: service.Store, read: func(ctx context.Context) error {
						deadline, _ := ctx.Deadline()
						deadlineSeen <- deadline
						if scenario.wait {
							<-ctx.Done()
						}
						return jobdb.ErrConfigurationUnavailable
					}}
					ctx := celltest.Context(context.Background())
					cell := scopedCell(t, base, ctx, "tenant", "owner")
					job, err := base.SubmitJob(ctx, scopedJob("tenant", "read", cell.Name))
					require.NoError(t, err)
					runtime := base
					var server *httptest.Server
					if transport != "embedded" {
						server = httptest.NewServer(celltest.Handler(remote.NewServer(base)))
						t.Cleanup(server.Close)
						newClient := remote.New
						if transport == "projects" {
							newClient = remote.NewProjectRuntime
						}
						runtime, err = newClient(server.URL, server.Client())
						require.NoError(t, err)
					}
					lease, err := runtime.GetJobLease(ctx, jobdb.GetJobLeaseRequest{JobKey: job.JobKey, WorkerID: "reader", Routes: []jobdb.Route{{JobType: "recipe"}}, LeaseDuration: scenario.lease})
					require.NoError(t, err)
					require.NotNil(t, lease)
					expiry := lease.(jobdb.RenewableExecutionLease).LeaseExpiry()
					if server == nil {
						snapshot, err := lease.GetConfiguration(context.Background())
						assert.ErrorIs(t, err, scenario.want)
						assert.Zero(t, snapshot)
					} else {
						path := "/v1/" + transport + "/tenant/jobs/" + job.JobKey.JobId + "/leases/" + lease.LeaseID() + "/configuration"
						req, err := http.NewRequest(http.MethodGet, server.URL+path, nil)
						require.NoError(t, err)
						req.Header.Set("X-JobDB-Lease-Token", lease.(interface{ LeaseToken() string }).LeaseToken())
						resp, err := server.Client().Do(req)
						require.NoError(t, err)
						defer resp.Body.Close()
						var body struct{ Code string }
						require.NoError(t, json.NewDecoder(resp.Body).Decode(&body))
						assert.Equal(t, scenario.status, resp.StatusCode)
						assert.Equal(t, scenario.code, body.Code)
						assert.Empty(t, resp.Header.Get("ETag"))
					}
					select {
					case deadline := <-deadlineSeen:
						require.False(t, deadline.IsZero())
						assert.False(t, deadline.After(expiry), "store deadline %s exceeds lease expiry %s", deadline, expiry)
					default:
						t.Fatal("read did not reach the tenant store")
					}
					if scenario.want == jobdb.ErrConfigurationUnavailable {
						require.True(t, time.Now().Before(expiry), "lease expired before store failure was returned")
					}
				})
			}
		}
	}
}

func TestConfigurationConformance(t *testing.T) {
	for _, backend := range []string{"toy", "sqlite"} {
		for _, transport := range []string{"embedded", "http"} {
			t.Run(backend+"/"+transport, func(t *testing.T) {
				rt := configurationBackend(t, backend)
				if transport == "http" {
					server := httptest.NewServer(celltest.Handler(remote.NewServer(rt)))
					t.Cleanup(server.Close)
					client, err := remote.New(server.URL, nil)
					require.NoError(t, err)
					rt = client
				}
				runtimetest.RunConfigurationConformance(t, rt)
			})
		}
	}
}
func TestConfigurationTenantWriteCatalogErrorsHTTP(t *testing.T) {
	ctx := celltest.Context(context.Background())
	installed := &projectcatalog.Service{Store: &projectcatalog.MemoryStore{}}
	admin := jobdb.WithProjectAdministration(ctx, func(context.Context) error { return nil })
	require.NoError(t, installed.Install(admin, projectcatalog.Installation{Manifest: projectcatalog.InstallationDigest([]byte("no external participants"))}))
	const tenant = "missing-project"
	for _, catalog := range []struct {
		name     string
		projects *projectcatalog.Service
		want     error
	}{
		{"missing-project", installed, jobdb.ErrProjectNotFound},
		{"uninstalled-catalog", &projectcatalog.Service{Store: &projectcatalog.MemoryStore{}}, jobdb.ErrProjectUnavailable},
	} {
		t.Run(catalog.name, func(t *testing.T) {
			runtime := toy.New(toy.WithProjects(catalog.projects))
			server := httptest.NewServer(celltest.Handler(remote.NewServer(runtime)))
			t.Cleanup(server.Close)
			for _, route := range []struct {
				name      string
				newClient func(string, *http.Client, ...remote.Option) (*remote.Runtime, error)
			}{
				{"tenants", remote.New},
				{"projects", remote.NewProjectRuntime},
			} {
				t.Run(route.name, func(t *testing.T) {
					client, err := route.newClient(server.URL, server.Client())
					require.NoError(t, err)
					for _, operation := range []struct {
						name, body string
						write      func(jobdb.ConfigurationAdmin) (string, error)
					}{
						{"set", `{"name":"x","value":1}`, func(config jobdb.ConfigurationAdmin) (string, error) {
							return config.SetTenantConfigurationValue(ctx, jobdb.SetTenantConfigurationValueRequest{TenantID: tenant, Name: "x", Value: json.RawMessage(`1`)})
						}},
						{"remove", `{"name":"x"}`, func(config jobdb.ConfigurationAdmin) (string, error) {
							return config.RemoveTenantConfigurationValue(ctx, jobdb.RemoveTenantConfigurationValueRequest{TenantID: tenant, Name: "x"})
						}},
					} {
						t.Run(operation.name, func(t *testing.T) {
							_, err := operation.write(runtime)
							require.ErrorIs(t, err, catalog.want)
							path := "/v1/" + route.name + "/" + tenant + "/configuration/" + operation.name
							res, err := server.Client().Post(server.URL+path, "application/json", strings.NewReader(operation.body))
							require.NoError(t, err)
							defer res.Body.Close()
							var response struct {
								Code    string `json:"code"`
								Message string `json:"message"`
							}
							require.NoError(t, json.NewDecoder(res.Body).Decode(&response))
							assert.Equal(t, http.StatusInternalServerError, res.StatusCode)
							assert.Equal(t, "configuration_failed", response.Code)
							assert.Equal(t, jobdb.ErrConfigurationFailed.Error(), response.Message)
							assert.Equal(t, "no-store", res.Header.Get("Cache-Control"))
							assert.Empty(t, res.Header.Get("ETag"))
							revision, err := operation.write(client)
							assert.Empty(t, revision)
							assert.ErrorIs(t, err, jobdb.ErrConfigurationFailed)
						})
					}
				})
			}
		})
	}
}
func TestConfigurationHTTPValidation(t *testing.T) {
	rt := toy.New(toy.WithConfigurationLimits(jobdb.ConfigurationLimits{MaxRequestBytes: 256, MaxValueBytes: 64}), toy.WithProjects(celltest.UnrestrictedProjects{}))
	server := httptest.NewServer(celltest.Handler(remote.NewServer(rt)))
	defer server.Close()
	post := func(path, body, tag string) (int, http.Header, string) {
		req, err := http.NewRequest(http.MethodPost, server.URL+path, strings.NewReader(body))
		require.NoError(t, err)
		req.Header.Set("Content-Type", "application/json")
		if tag != "" {
			req.Header.Set("If-Match", tag)
		}
		res, err := http.DefaultClient.Do(req)
		require.NoError(t, err)
		defer res.Body.Close()
		b, err := io.ReadAll(res.Body)
		require.NoError(t, err)
		require.Equal(t, "no-store", res.Header.Get("Cache-Control"))
		return res.StatusCode, res.Header, string(b)
	}
	path := "/v1/tenants/a/configuration/set"
	for _, body := range []string{`{}`, `{"name":"x"}`, `{"name":"x","value":1,"extra":2}`, `{"name":"x","value":1,"value":2}`, `{"name":"x","value":{"a":1,"a":2}}`, `{"name":null,"value":1}`, `null`, `[]`, `{"name":"x","value":"\ud800"}`} {
		status, _, response := post(path, body, "")
		require.Equal(t, 400, status, response)
	}
	status, _, _ := post(path, `{"name":"x","value":"`+strings.Repeat("v", 260)+`"}`, "")
	require.Equal(t, 413, status)
	for _, tag := range []string{"*", `W/"cfg-0"`, `"cfg-0", "cfg-1"`, `""`} {
		status, _, _ := post(path, `{"name":"x","value":1}`, tag)
		require.Equal(t, 400, status)
	}
	status, headers, _ := post(path, `{"name":"x","value":null}`, `"cfg-0"`)
	require.Equal(t, 204, status)
	require.NotEmpty(t, headers.Get("ETag"))
	status, _, _ = post(path, `{"name":"x","value":2}`, `"cfg-0"`)
	require.Equal(t, 412, status)
	snap, err := rt.GetTenantConfiguration(celltest.Context(context.Background()), "a")
	require.NoError(t, err)
	require.Equal(t, "null", string(snap.Values["x"]))
	// An opaque tenant named "leases" must not be mistaken for a lease route.
	public, e := http.Get(server.URL + "/v1/tenants/leases/configuration")
	require.NoError(t, e)
	require.Equal(t, http.StatusOK, public.StatusCode)
	public.Body.Close()
	// Missing token, forged token, another job, and another tenant all share lease-lost semantics.
	client, err := remote.New(server.URL, nil)
	require.NoError(t, err)
	job, err := celltest.Submit(client, celltest.Context(context.Background()), jobdb.SubmitJobRequest{Job: jobdb.SubmitJob{Cell: "test", CellRepo: "example.test/test", TenantId: "a", JobType: "job", Data: jobdb.NewTaskDataOrPanic(nil)}})
	require.NoError(t, err)
	lease, err := client.GetJobLease(celltest.Context(context.Background()), jobdb.GetJobLeaseRequest{JobKey: job.JobKey, WorkerID: "w", Routes: []jobdb.Route{{JobType: "job"}}, LeaseDuration: time.Minute})
	require.NoError(t, err)
	token := lease.(interface{ LeaseToken() string }).LeaseToken()
	for _, test := range []struct{ tenant, job, token string }{{"a", job.JobKey.JobId, ""}, {"a", job.JobKey.JobId, "forged"}, {"b", job.JobKey.JobId, token}, {"a", "missing", token}} {
		url := fmt.Sprintf("%s/v1/tenants/%s/jobs/%s/leases/%s/configuration", server.URL, test.tenant, test.job, lease.LeaseID())
		req, err := http.NewRequest(http.MethodGet, url, nil)
		require.NoError(t, err)
		req.Header.Set("X-JobDB-Lease-Token", test.token)
		res, err := http.DefaultClient.Do(req)
		require.NoError(t, err)
		body, _ := io.ReadAll(res.Body)
		res.Body.Close()
		require.Equal(t, 409, res.StatusCode, string(body))
		require.Equal(t, "no-store", res.Header.Get("Cache-Control"))
	}
}
func TestConfigurationRemoteNeverCachesAndSanitizesFailures(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(celltest.Handler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := calls.Add(1)
		if n == 2 {
			w.WriteHeader(503)
			fmt.Fprint(w, "private database details")
			return
		}
		w.Header().Set("ETag", fmt.Sprintf(`"cfg-%d"`, n))
		fmt.Fprintf(w, `{"revision":"cfg-%d","values":{"n":%d}}`, n, n)
	})))
	defer server.Close()
	client, err := remote.New(server.URL, nil)
	require.NoError(t, err)
	first, err := client.GetTenantConfiguration(celltest.Context(context.Background()), "a")
	require.NoError(t, err)
	failed, err := client.GetTenantConfiguration(celltest.Context(context.Background()), "a")
	require.ErrorIs(t, err, jobdb.ErrConfigurationUnavailable)
	require.Empty(t, failed.Values)
	require.NotContains(t, err.Error(), "private")
	third, err := client.GetTenantConfiguration(celltest.Context(context.Background()), "a")
	require.NoError(t, err)
	require.NotEqual(t, first.Revision, third.Revision)
	require.EqualValues(t, 3, calls.Load())
	for _, body := range []string{`{"revision":"cfg-1"}`, `{"revision":"cfg-1","values":null}`, `{"revision":"cfg-1","values":{},"extra":1}`, `{"revision":"cfg-1","values":{"n":1,"n":2}}`} {
		bad := httptest.NewServer(celltest.Handler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.Header().Set("ETag", `"cfg-1"`); fmt.Fprint(w, body) })))
		c, e := remote.New(bad.URL, nil)
		require.NoError(t, e)
		_, e = c.GetTenantConfiguration(celltest.Context(context.Background()), "a")
		bad.Close()
		require.ErrorIs(t, e, jobdb.ErrConfigurationFailed)
	}
}
func TestConfigurationSQLitePersistsAndLimitsRecover(t *testing.T) {
	path := filepath.Join(t.TempDir(), "jobs.db")
	ctx := celltest.Context(context.Background())
	r, err := sqlite.NewFromConfig(ctx, sqlite.Config{Projects: celltest.UnrestrictedProjects{}, DBPath: path})
	require.NoError(t, err)
	rev, err := r.SetTenantConfigurationValue(ctx, jobdb.SetTenantConfigurationValueRequest{TenantID: "a", Name: "x", Value: json.RawMessage(`"stored-value"`)})
	require.NoError(t, err)
	require.NoError(t, r.Close(ctx))
	r, err = sqlite.NewFromConfig(ctx, sqlite.Config{Projects: celltest.UnrestrictedProjects{}, DBPath: path, ConfigurationLimits: jobdb.ConfigurationLimits{MaxValueBytes: 2}})
	require.NoError(t, err)
	defer r.Close(ctx)
	_, err = r.GetTenantConfiguration(ctx, "a")
	require.ErrorIs(t, err, jobdb.ErrConfigurationReadTooLarge)
	deleted, err := r.RemoveTenantConfigurationValue(ctx, jobdb.RemoveTenantConfigurationValueRequest{TenantID: "a", Name: "x", ExpectedRevision: &rev})
	require.NoError(t, err)
	got, err := r.GetTenantConfiguration(ctx, "a")
	require.NoError(t, err)
	require.Empty(t, got.Values)
	require.Equal(t, deleted, got.Revision)
}
