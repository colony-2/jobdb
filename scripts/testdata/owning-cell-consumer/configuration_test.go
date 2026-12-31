package owningcell_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/celltest"
	"github.com/colony-2/jobdb/pkg/jobdb/configuration"
	runtimecore "github.com/colony-2/jobdb/pkg/jobdb/runtime/core"
	"github.com/colony-2/jobdb/pkg/jobdb/runtime/remote"
	"github.com/stretchr/testify/require"
)

const (
	tenant       = "tenant"
	tenantMarker = "tenant-value-sentinel"
	cellMarker   = "cell-value-sentinel"
)

var (
	jobKey  = jobdb.JobKey{TenantId: tenant, JobId: "owning-job"}
	owner   = jobdb.CellKey{TenantID: tenant, CellID: "owner-id"}
	sibling = jobdb.CellKey{TenantID: tenant, CellID: "sibling-id"}
	modes   = []string{"direct/job", "direct/task", "consumer-default/tenants", "consumer-default/projects", "consumer-options/tenants", "consumer-options/projects"}
)

type fixtureScheduler struct {
	runtimecore.Scheduler
	mu   sync.Mutex
	row  runtimecore.StoredJob
	live runtimecore.LeaseIdentity
	task bool
}

func (store *fixtureScheduler) GetJob(_ context.Context, key jobdb.JobKey) (runtimecore.StoredJob, error) {
	store.mu.Lock()
	defer store.mu.Unlock()
	if key != jobKey {
		return runtimecore.StoredJob{}, jobdb.ErrJobNotFound
	}
	return store.row, nil
}

func (store *fixtureScheduler) AcquireJobLease(_ context.Context, req runtimecore.JobLeaseRequest) (*runtimecore.LeaseSnapshot, error) {
	store.mu.Lock()
	defer store.mu.Unlock()
	if req.JobKey != jobKey || store.live.LeaseID != "" {
		return nil, fmt.Errorf("unexpected claim: %+v", req)
	}
	store.live = runtimecore.LeaseIdentity{JobKey: req.JobKey, LeaseID: "issued-lease", WorkerID: req.WorkerID, ExpiresAt: req.Now.Add(req.LeaseDuration)}
	lease := &runtimecore.LeaseSnapshot{
		Identity: store.live, RouteJobType: "route-type", JobType: "route-type", WorkKind: runtimecore.WorkKindJob,
		Cell:     jobdb.ResolvedCell{CellID: sibling.CellID, Cell: "old-name", CellRepo: "github.com/example/sibling"},
		Duration: req.LeaseDuration,
	}
	if store.task {
		if len(req.Selector.Tasks) != 1 || req.Selector.Tasks[0].TaskType != "task-type" {
			return nil, errors.New("task route not selected")
		}
		lease.WorkKind = runtimecore.WorkKindTask
		lease.TaskWork = &runtimecore.TaskWork{TaskType: "task-type", ResumeJobType: "route-type", InputOrdinal: 1, OutputOrdinal: 2}
	}
	return lease, nil
}

func (store *fixtureScheduler) ValidateLease(_ context.Context, identity runtimecore.LeaseIdentity) (runtimecore.LeaseSnapshot, error) {
	store.mu.Lock()
	defer store.mu.Unlock()
	if identity.JobKey != store.live.JobKey || identity.LeaseID != store.live.LeaseID || identity.WorkerID != store.live.WorkerID {
		return runtimecore.LeaseSnapshot{}, jobdb.ErrExecutionLeaseLost
	}
	return runtimecore.LeaseSnapshot{Identity: store.live}, nil
}

func (store *fixtureScheduler) invalidate(reason string) {
	store.mu.Lock()
	defer store.mu.Unlock()
	switch reason {
	case "wrong_job":
		store.row.JobKey.JobId = "wrong-job"
	case "wrong_lease":
		store.live.LeaseID = "different-lease"
	case "wrong_worker":
		store.live.WorkerID = "other-worker"
	case "expire":
		store.live.ExpiresAt = time.Now().Add(-time.Second)
	case "cancel":
		store.row.CancelRequested = true
	case "archive":
		store.row.Store = jobdb.JobStoreArchived
	case "replace":
		store.live.LeaseID, store.live.WorkerID = "replacement", "replacement-worker"
	default:
		panic("unrecognized invalidation")
	}
}

type readGate struct{ entered, release chan struct{} }

func (gate *readGate) wait() {
	if gate != nil {
		close(gate.entered)
		<-gate.release
	}
}

type tenantAdapter struct {
	*configuration.MemoryStore
	reads   atomic.Int32
	gate    *readGate
	failure error
}

func (store *tenantAdapter) Read(ctx context.Context, tenantID string) (jobdb.ConfigurationSnapshot, error) {
	store.reads.Add(1)
	if store.failure != nil {
		return jobdb.ConfigurationSnapshot{}, store.failure
	}
	snapshot, err := store.MemoryStore.Read(ctx, tenantID)
	store.gate.wait()
	return snapshot, err
}

type cellAdapter struct {
	mu      sync.Mutex
	rows    map[jobdb.CellKey]jobdb.ConfigurationSnapshot
	keys    []jobdb.CellKey
	gate    *readGate
	failure error
}

var _ runtimecore.CellConfigurationReader = (*cellAdapter)(nil)

func (store *cellAdapter) ReadCellConfiguration(_ context.Context, key jobdb.CellKey) (jobdb.ConfigurationSnapshot, error) {
	store.mu.Lock()
	store.keys = append(store.keys, key)
	snapshot, failure := store.rows[key], store.failure
	if snapshot.Values != nil {
		snapshot = configuration.Clone(snapshot)
	}
	store.mu.Unlock()
	store.gate.wait()
	return snapshot, failure
}

func snapshot(revision string, entries map[string]string) jobdb.ConfigurationSnapshot {
	values := make(map[string]json.RawMessage, len(entries))
	for name, raw := range entries {
		values[name] = json.RawMessage(raw)
	}
	return jobdb.ConfigurationSnapshot{Revision: revision, Values: values}
}

type fixture struct {
	scheduler   *fixtureScheduler
	tenant      *tenantAdapter
	cell        *cellAdapter
	lease       jobdb.ExecutionLease
	server      *httptest.Server
	path, token string
}

func newFixture(t *testing.T, mode string, limits jobdb.ConfigurationLimits, noReader bool) *fixture {
	t.Helper()
	projects := celltest.UnrestrictedProjects{}
	limits.ReadTimeout = 15 * time.Second
	state := &fixture{
		scheduler: &fixtureScheduler{row: runtimecore.StoredJob{JobKey: jobKey, Store: jobdb.JobStoreActive, Cell: jobdb.ResolvedCell{CellID: owner.CellID, Cell: "old-name"}}, task: mode == "direct/task"},
		tenant:    &tenantAdapter{MemoryStore: &configuration.MemoryStore{Projects: projects}},
		cell: &cellAdapter{rows: map[jobdb.CellKey]jobdb.ConfigurationSnapshot{
			owner:   snapshot("cell-1", map[string]string{"local": fmt.Sprintf("%q", cellMarker)}),
			sibling: snapshot("sibling-1", map[string]string{"intruder": `"sibling"`}),
			{TenantID: "foreign", CellID: owner.CellID}: snapshot("other-1", map[string]string{"intruder": `"foreign"`}),
			{TenantID: tenant, CellID: "old-name"}:      snapshot("alias-1", map[string]string{"intruder": `"name"`}),
			{TenantID: tenant, CellID: "route-type"}:    snapshot("route-1", map[string]string{"intruder": `"route"`}),
		}},
	}
	cfg := runtimecore.Config{Scheduler: state.scheduler, Configurations: state.tenant, Projects: projects,
		ConfigurationLimits: limits,
		Chapters:            &struct{ runtimecore.ChapterProvider }{}, Schemas: &struct{ runtimecore.SchemaStore }{},
	}
	if !noReader {
		cfg.CellConfigurations = state.cell
	}
	core, err := runtimecore.NewRuntime(cfg)
	require.NoError(t, err)
	route := jobdb.Route{JobType: "route-type"}
	if state.scheduler.task {
		route.TaskType = "task-type"
	}
	if strings.HasPrefix(mode, "direct/") {
		state.lease, err = core.GetJobLease(t.Context(), jobdb.GetJobLeaseRequest{JobKey: jobKey, WorkerID: "worker", Routes: []jobdb.Route{route}, LeaseDuration: time.Minute})
		require.NoError(t, err)
		require.NotNil(t, state.lease)
		require.Equal(t, route, state.lease.Route())
		require.Equal(t, sibling.CellID, state.lease.Job().CellID)
	} else {
		var handler http.Handler
		if strings.HasPrefix(mode, "consumer-options/") {
			handler, err = remote.NewConsumerServerWithOptions(core, remote.ServerOptions{LeaseTokenSigningKey: []byte(strings.Repeat("test-key", 4)), LeaseTokenAudience: "fixture"})
			require.NoError(t, err)
		} else {
			handler = remote.NewConsumerServer(core)
		}
		state.server = httptest.NewServer(handler)
		t.Cleanup(state.server.Close)
		_, scope, _ := strings.Cut(mode, "/")
		jobPath := "/v1/" + scope + "/" + tenant + "/jobs/" + jobKey.JobId
		body, err := json.Marshal(map[string]any{"workerId": "worker", "routes": []jobdb.Route{route}, "leaseDuration": "1m"})
		require.NoError(t, err)
		request, err := http.NewRequestWithContext(t.Context(), http.MethodPost, state.server.URL+jobPath+"/lease", bytes.NewReader(body))
		require.NoError(t, err)
		request.Header.Set("Content-Type", "application/json")
		response, err := state.server.Client().Do(request)
		require.NoError(t, err)
		defer response.Body.Close()
		var result struct {
			Lease *struct {
				ID    string      `json:"leaseId"`
				Token string      `json:"leaseToken"`
				Route jobdb.Route `json:"route"`
				Job   struct {
					CellID string `json:"cellId"`
				} `json:"job"`
			} `json:"lease"`
		}
		require.Equal(t, http.StatusOK, response.StatusCode)
		require.NoError(t, json.NewDecoder(response.Body).Decode(&result))
		require.NotNil(t, result.Lease)
		require.Equal(t, route, result.Lease.Route)
		require.Equal(t, sibling.CellID, result.Lease.Job.CellID)
		state.token = result.Lease.Token
		require.NotEmpty(t, state.token)
		require.NotEmpty(t, result.Lease.ID)
		state.path = jobPath + "/leases/" + result.Lease.ID + "/configuration"
	}
	state.updateTenant(t, tenant, snapshot("tenant-1", map[string]string{"base": fmt.Sprintf("%q", tenantMarker)}))
	state.updateTenant(t, "foreign", snapshot("foreign-1", map[string]string{"intruder": `"foreign tenant"`}))
	return state
}

func (state *fixture) updateTenant(t *testing.T, id string, next jobdb.ConfigurationSnapshot) {
	t.Helper()
	_, err := state.tenant.Update(t.Context(), id, func(jobdb.ConfigurationSnapshot) (jobdb.ConfigurationSnapshot, error) { return next, nil })
	require.NoError(t, err)
}

func (state *fixture) setRetainedCell(cell jobdb.ResolvedCell) {
	state.scheduler.mu.Lock()
	defer state.scheduler.mu.Unlock()
	state.scheduler.row.Cell = cell
}

func (state *fixture) setLocal(layer jobdb.ConfigurationSnapshot) {
	state.cell.mu.Lock()
	defer state.cell.mu.Unlock()
	state.cell.rows[owner] = layer
}

type result struct {
	snapshot jobdb.ConfigurationSnapshot
	err      error
	status   int
	headers  http.Header
	body     []byte
}

func (state *fixture) get(ctx context.Context) result {
	if state.server == nil {
		snapshot, err := state.lease.GetConfiguration(ctx)
		return result{snapshot: snapshot, err: err}
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, state.server.URL+state.path, nil)
	if err != nil {
		return result{err: err}
	}
	request.Header.Set("X-JobDB-Lease-Token", state.token)
	response, err := state.server.Client().Do(request)
	if err != nil {
		return result{err: err}
	}
	defer response.Body.Close()
	body, err := io.ReadAll(response.Body)
	return result{status: response.StatusCode, headers: response.Header, body: body, err: err}
}

func (outcome result) success(t *testing.T) jobdb.ConfigurationSnapshot {
	t.Helper()
	require.NoError(t, outcome.err)
	if outcome.status == 0 {
		return outcome.snapshot
	}
	require.Equal(t, http.StatusOK, outcome.status, string(outcome.body))
	var decoded jobdb.ConfigurationSnapshot
	require.NoError(t, json.Unmarshal(outcome.body, &decoded))
	require.NotEmpty(t, decoded.Revision)
	require.Equal(t, `"`+decoded.Revision+`"`, outcome.headers.Get("ETag"))
	require.Equal(t, "no-store", outcome.headers.Get("Cache-Control"))
	return decoded
}

func (outcome result) failure(t *testing.T, expected error, status int, code string, cause error) {
	t.Helper()
	if outcome.status == 0 {
		require.ErrorIs(t, outcome.err, expected)
		require.Equal(t, jobdb.ConfigurationSnapshot{}, outcome.snapshot)
		if cause != nil {
			require.NotErrorIs(t, outcome.err, cause)
			require.NotContains(t, outcome.err.Error(), cause.Error())
		}
		return
	}
	require.NoError(t, outcome.err)
	require.Equal(t, status, outcome.status, string(outcome.body))
	require.Equal(t, "no-store", outcome.headers.Get("Cache-Control"))
	require.Empty(t, outcome.headers.Values("ETag"))
	var payload map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(outcome.body, &payload))
	require.JSONEq(t, fmt.Sprintf("%q", code), string(payload["code"]))
	require.NotContains(t, payload, "values")
	require.NotContains(t, payload, "revision")
	require.NotContains(t, string(outcome.body), tenantMarker)
	require.NotContains(t, string(outcome.body), cellMarker)
	if cause != nil {
		require.NotContains(t, string(outcome.body), cause.Error())
	}
}

func (state *fixture) checkKeys(t *testing.T, count int) {
	t.Helper()
	state.cell.mu.Lock()
	defer state.cell.mu.Unlock()
	require.Len(t, state.cell.keys, count)
	for _, key := range state.cell.keys {
		require.Equal(t, owner, key)
	}
}

func TestOwningCellAdapterSnapshot(t *testing.T) {
	for _, mode := range modes {
		t.Run(mode, func(t *testing.T) {
			for _, scenario := range []string{"rename", "isolation", "key_presence", "removal", "fallback_no_reader", "fallback_no_retained_id", "fallback_empty"} {
				t.Run(scenario, func(t *testing.T) {
					state := newFixture(t, mode, jobdb.ConfigurationLimits{}, scenario == "fallback_no_reader")
					read := func() jobdb.ConfigurationSnapshot { return state.get(t.Context()).success(t) }
					getTenant := func() jobdb.ConfigurationSnapshot {
						current, err := state.tenant.MemoryStore.Read(t.Context(), tenant)
						require.NoError(t, err)
						return current
					}
					switch scenario {
					case "rename":
						before := read()
						require.JSONEq(t, fmt.Sprintf("%q", cellMarker), string(before.Values["local"]))
						state.setRetainedCell(jobdb.ResolvedCell{CellID: owner.CellID, Cell: "renamed"})
						require.Equal(t, before, read())
						state.checkKeys(t, 2)
					case "isolation":
						got := read()
						require.Len(t, got.Values, 2)
						require.JSONEq(t, fmt.Sprintf("%q", tenantMarker), string(got.Values["base"]))
						require.JSONEq(t, fmt.Sprintf("%q", cellMarker), string(got.Values["local"]))
						state.checkKeys(t, 1)
					case "key_presence":
						local := map[string]string{"false": `false`, "zero": `0`, "string": `""`, "array": `[]`, "object": `{}`, "null": `null`}
						base := map[string]string{"base": `"keep"`}
						for name := range local {
							base[name] = `"not-an-override"`
						}
						state.updateTenant(t, tenant, snapshot("tenant-presence", base))
						state.setLocal(snapshot("cell-presence", local))
						got := read()
						require.Len(t, got.Values, len(local)+1)
						require.JSONEq(t, `"keep"`, string(got.Values["base"]))
						for name, raw := range local {
							require.JSONEq(t, raw, string(got.Values[name]))
						}
						state.checkKeys(t, 1)
					case "removal":
						local := map[string]string{"shared": `"local"`, "keep": `true`}
						state.updateTenant(t, tenant, snapshot("tenant-before", map[string]string{"shared": `"before"`}))
						state.setLocal(snapshot("cell-before", local))
						before := read()
						require.Equal(t, before, read())
						require.NotEqual(t, "tenant-before", before.Revision)
						state.updateTenant(t, tenant, snapshot("tenant-current", map[string]string{"shared": `"current"`}))
						updated := read()
						require.NotEqual(t, before.Revision, updated.Revision)
						require.JSONEq(t, `"local"`, string(updated.Values["shared"]))
						state.setLocal(snapshot("cell-next", local))
						sameValues := read()
						require.Equal(t, updated.Values, sameValues.Values)
						require.NotEqual(t, updated.Revision, sameValues.Revision)
						delete(local, "shared")
						state.setLocal(snapshot("cell-after", local))
						removed := read()
						require.NotEqual(t, sameValues.Revision, removed.Revision)
						require.JSONEq(t, `"current"`, string(removed.Values["shared"]))
						state.checkKeys(t, 5)
					case "fallback_no_reader", "fallback_no_retained_id":
						if scenario == "fallback_no_retained_id" {
							state.setRetainedCell(jobdb.ResolvedCell{Cell: "old-name"})
						}
						require.Equal(t, getTenant(), read())
						state.checkKeys(t, 0)
					case "fallback_empty":
						state.setLocal(jobdb.ConfigurationSnapshot{})
						require.Equal(t, getTenant(), read())
						state.setLocal(snapshot("empty-local", nil))
						require.Equal(t, getTenant(), read())
						state.checkKeys(t, 2)
					}
				})
			}
		})
	}
}

func TestOwningCellAdapterReadErrors(t *testing.T) {
	cases := []struct {
		name   string
		want   error
		status int
		code   string
	}{
		{"combined_entries", jobdb.ErrConfigurationReadTooLarge, 500, "configuration_read_too_large"},
		{"combined_bytes", jobdb.ErrConfigurationReadTooLarge, 500, "configuration_read_too_large"},
		{"tenant_failure", jobdb.ErrConfigurationFailed, 500, "configuration_failed"},
		{"cell_failure", jobdb.ErrConfigurationFailed, 500, "configuration_failed"},
		{"tenant_unavailable", jobdb.ErrConfigurationUnavailable, 503, "configuration_unavailable"},
		{"cell_unavailable", jobdb.ErrConfigurationUnavailable, 503, "configuration_unavailable"},
		{"cell_invalid_revision", jobdb.ErrConfigurationFailed, 500, "configuration_failed"},
		{"cell_invalid_json", jobdb.ErrConfigurationFailed, 500, "configuration_failed"},
	}
	for _, mode := range modes {
		t.Run(mode, func(t *testing.T) {
			for _, scenario := range cases {
				t.Run(scenario.name, func(t *testing.T) {
					var limits jobdb.ConfigurationLimits
					if scenario.name == "combined_entries" {
						limits.MaxEntries = 1
					}
					if scenario.name == "combined_bytes" {
						limits.MaxSnapshotBytes = 195
					}
					state := newFixture(t, mode, limits, false)
					var cause error
					cellReads := 1
					switch scenario.name {
					case "combined_entries", "combined_bytes":
						if scenario.name == "combined_bytes" {
							state.updateTenant(t, tenant, snapshot("tenant-1", map[string]string{"base": fmt.Sprintf("%q", strings.Repeat(tenantMarker, 3))}))
							state.setLocal(snapshot("cell-1", map[string]string{"local": fmt.Sprintf("%q", strings.Repeat(cellMarker, 3))}))
						}
						base, err := state.tenant.MemoryStore.Read(t.Context(), tenant)
						require.NoError(t, err)
						require.NoError(t, configuration.ValidateSnapshot(base, limits))
						require.NoError(t, configuration.ValidateSnapshot(state.cell.rows[owner], limits))
					case "cell_invalid_revision":
						state.setLocal(snapshot("invalid revision", map[string]string{"local": `true`}))
					case "cell_invalid_json":
						state.setLocal(snapshot("cell-1", map[string]string{"local": `{`}))
					default:
						cause = errors.New("private-backend-cause-" + scenario.name)
						failure := cause
						if scenario.want == jobdb.ErrConfigurationUnavailable {
							failure = fmt.Errorf("%w: %w", jobdb.ErrConfigurationUnavailable, cause)
						}
						if strings.HasPrefix(scenario.name, "tenant_") {
							state.tenant.failure = failure
							cellReads = 0
						} else {
							state.cell.failure = failure
						}
					}
					state.get(t.Context()).failure(t, scenario.want, scenario.status, scenario.code, cause)
					require.EqualValues(t, 1, state.tenant.reads.Load())
					state.checkKeys(t, cellReads)
				})
			}
		})
	}
}

func TestOwningCellAdapterDeniedBeforeStorage(t *testing.T) {
	for _, mode := range modes {
		t.Run(mode, func(t *testing.T) {
			cases := []string{"wrong_job", "wrong_lease", "wrong_worker", "expire", "cancel", "archive", "replace"}
			if !strings.HasPrefix(mode, "direct/") {
				cases = append(cases, "forged_token", "wrong_scope_token")
			}
			for _, scenario := range cases {
				t.Run(scenario, func(t *testing.T) {
					state := newFixture(t, mode, jobdb.ConfigurationLimits{}, false)
					switch scenario {
					case "forged_token":
						state.token = "forged"
					case "wrong_scope_token":
						state.path = strings.Replace(state.path, "/"+tenant+"/jobs/", "/foreign/jobs/", 1)
					default:
						state.scheduler.invalidate(scenario)
					}
					state.get(t.Context()).failure(t, jobdb.ErrExecutionLeaseLost, 409, "execution_lease_lost", nil)
					require.Zero(t, state.tenant.reads.Load())
					state.checkKeys(t, 0)
				})
			}
		})
	}
}

func TestOwningCellAdapterLeaseLossInFlight(t *testing.T) {
	for _, mode := range modes {
		t.Run(mode, func(t *testing.T) {
			for _, layer := range []string{"tenant", "cell"} {
				t.Run(layer, func(t *testing.T) {
					for _, reason := range []string{"cancel", "archive", "replace", "expire"} {
						t.Run(reason, func(t *testing.T) {
							state := newFixture(t, mode, jobdb.ConfigurationLimits{}, false)
							gate := &readGate{entered: make(chan struct{}), release: make(chan struct{})}
							unblock := sync.OnceFunc(func() { close(gate.release) })
							defer unblock()
							if layer == "tenant" {
								state.tenant.gate = gate
							} else {
								state.cell.gate = gate
							}
							ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
							defer cancel()
							done := make(chan result, 1)
							go func() { done <- state.get(ctx) }()
							select {
							case <-gate.entered:
							case early := <-done:
								t.Fatalf("request finished before %s read: %+v", layer, early)
							case <-ctx.Done():
								t.Fatalf("request did not enter %s read", layer)
							}
							invalidated := make(chan struct{})
							go func() { state.scheduler.invalidate(reason); close(invalidated) }()
							select {
							case <-invalidated:
							case <-ctx.Done():
								t.Fatal("lease invalidation blocked on storage")
							}
							unblock()
							select {
							case got := <-done:
								got.failure(t, jobdb.ErrExecutionLeaseLost, 409, "execution_lease_lost", nil)
							case <-ctx.Done():
								t.Fatal("request did not finish after storage returned")
							}
						})
					}
				})
			}
		})
	}
}
