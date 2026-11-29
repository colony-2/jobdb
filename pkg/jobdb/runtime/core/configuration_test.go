package runtimecore_test

import (
	"context"
	"encoding/json"
	"sync"
	"testing"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/celltest"
	"github.com/colony-2/jobdb/pkg/jobdb/configuration"
	"github.com/colony-2/jobdb/pkg/jobdb/internal/leaseauth"
	runtimecore "github.com/colony-2/jobdb/pkg/jobdb/runtime/core"
	"github.com/stretchr/testify/require"
)

type interceptedConfigurationStore struct {
	configuration.Store
	read func(context.Context, string) (jobdb.ConfigurationSnapshot, error)
}

func (s interceptedConfigurationStore) Read(ctx context.Context, tenant string) (jobdb.ConfigurationSnapshot, error) {
	return s.read(ctx, tenant)
}
func TestCoreConfigurationRequiresStoreAndLiveLease(t *testing.T) {
	ctx := context.Background()
	key := jobdb.JobKey{TenantId: "tenant", JobId: "job"}
	scheduler := &secretScheduler{row: runtimecore.StoredJob{JobKey: key, Store: jobdb.JobStoreActive, Lease: &runtimecore.LeaseIdentity{JobKey: key, LeaseID: "lease", WorkerID: "worker", ExpiresAt: time.Now().Add(time.Minute)}}}
	cfg := runtimecore.Config{Projects: celltest.UnrestrictedProjects{}, Scheduler: scheduler, Chapters: &readTestChapters{}, Schemas: readTestSchemas{}}
	_, err := runtimecore.NewRuntime(cfg)
	require.ErrorContains(t, err, "configuration store is required")
	backing := &configuration.MemoryStore{Projects: celltest.UnrestrictedProjects{}}
	calls := 0
	store := interceptedConfigurationStore{Store: backing}
	store.read = func(ctx context.Context, tenant string) (jobdb.ConfigurationSnapshot, error) {
		calls++
		if calls == 3 {
			scheduler.row.CancelRequested = true
		}
		return backing.Read(ctx, tenant)
	}
	cfg.Configurations = store
	rt, err := runtimecore.NewRuntime(cfg)
	require.NoError(t, err)
	_, err = rt.SetTenantConfigurationValue(ctx, jobdb.SetTenantConfigurationValueRequest{TenantID: "tenant", Name: "key", Value: json.RawMessage(`1`)})
	require.NoError(t, err)
	req := jobdb.GetConfigurationRequest{JobKey: key, LeaseID: "lease", LeaseToken: "untrusted"}
	_, err = rt.GetConfiguration(ctx, req)
	require.ErrorIs(t, err, jobdb.ErrExecutionLeaseLost)
	require.Zero(t, calls)
	claims := leaseauth.Claims{TenantID: key.TenantId, JobID: key.JobId, LeaseID: "lease", WorkerID: "worker", ExpiresAt: time.Now().Add(time.Minute)}
	authorized := leaseauth.WithClaims(ctx, claims)
	first, err := rt.GetConfiguration(authorized, req)
	require.NoError(t, err)
	require.Equal(t, 1, calls)
	lease, err := rt.GetJobLease(ctx, jobdb.GetJobLeaseRequest{JobKey: key, WorkerID: "worker", Routes: []jobdb.Route{{JobType: "job"}}})
	require.NoError(t, err)
	second, err := lease.GetConfiguration(ctx)
	require.NoError(t, err)
	require.Equal(t, first, second)
	require.Equal(t, 2, calls)
	discarded, err := lease.GetConfiguration(ctx)
	require.ErrorIs(t, err, jobdb.ErrExecutionLeaseLost)
	require.Empty(t, discarded.Values)
	require.Equal(t, 3, calls)
	_, err = lease.GetConfiguration(ctx)
	require.ErrorIs(t, err, jobdb.ErrExecutionLeaseLost)
	require.Equal(t, 3, calls)
}
func TestCoreConfigurationTokenExpiryAndDeadlineDiscardResults(t *testing.T) {
	ctx := context.Background()
	key := jobdb.JobKey{TenantId: "tenant", JobId: "job"}
	scheduler := &secretScheduler{row: runtimecore.StoredJob{JobKey: key, Store: jobdb.JobStoreActive, Lease: &runtimecore.LeaseIdentity{JobKey: key, LeaseID: "lease", WorkerID: "worker", ExpiresAt: time.Now().Add(time.Minute)}}}
	store := interceptedConfigurationStore{Store: &configuration.MemoryStore{Projects: celltest.UnrestrictedProjects{}}, read: func(ctx context.Context, _ string) (jobdb.ConfigurationSnapshot, error) {
		<-ctx.Done()
		return configuration.Empty(), nil
	}}
	rt, err := runtimecore.NewRuntime(runtimecore.Config{Projects: celltest.UnrestrictedProjects{}, Scheduler: scheduler, Chapters: &readTestChapters{}, Schemas: readTestSchemas{}, Configurations: store, ConfigurationLimits: jobdb.ConfigurationLimits{ReadTimeout: 20 * time.Millisecond}})
	require.NoError(t, err)
	req := jobdb.GetConfigurationRequest{JobKey: key, LeaseID: "lease"}
	claims := leaseauth.Claims{TenantID: "tenant", JobID: "job", LeaseID: "lease", WorkerID: "worker", ExpiresAt: time.Now().Add(time.Minute)}
	result, err := rt.GetConfiguration(leaseauth.WithClaims(ctx, claims), req)
	require.ErrorIs(t, err, jobdb.ErrConfigurationUnavailable)
	require.Empty(t, result.Revision)
	claims.ExpiresAt = time.Now().Add(5 * time.Millisecond)
	result, err = rt.GetConfiguration(leaseauth.WithClaims(ctx, claims), req)
	require.ErrorIs(t, err, jobdb.ErrExecutionLeaseLost)
	require.Empty(t, result.Revision)
}

type cellConfigurationReadFunc func(context.Context, jobdb.CellKey) (jobdb.ConfigurationSnapshot, error)

func (read cellConfigurationReadFunc) ReadCellConfiguration(ctx context.Context, key jobdb.CellKey) (jobdb.ConfigurationSnapshot, error) {
	return read(ctx, key)
}

type configurationScheduler struct {
	runtimecore.Scheduler
	mu      sync.Mutex
	row     runtimecore.StoredJob
	missing bool
	issued  runtimecore.LeaseIdentity
	live    runtimecore.LeaseIdentity
}

func (scheduler *configurationScheduler) GetJob(context.Context, jobdb.JobKey) (runtimecore.StoredJob, error) {
	scheduler.mu.Lock()
	defer scheduler.mu.Unlock()
	if scheduler.missing {
		return runtimecore.StoredJob{}, jobdb.ErrJobNotFound
	}
	return scheduler.row, nil
}

func (scheduler *configurationScheduler) ValidateLease(_ context.Context, identity runtimecore.LeaseIdentity) (runtimecore.LeaseSnapshot, error) {
	scheduler.mu.Lock()
	defer scheduler.mu.Unlock()
	if identity.JobKey != scheduler.live.JobKey || identity.LeaseID != scheduler.live.LeaseID || identity.WorkerID != scheduler.live.WorkerID {
		return runtimecore.LeaseSnapshot{}, jobdb.ErrExecutionLeaseLost
	}
	return runtimecore.LeaseSnapshot{Identity: scheduler.live}, nil
}

func (scheduler *configurationScheduler) AcquireJobLease(context.Context, runtimecore.JobLeaseRequest) (*runtimecore.LeaseSnapshot, error) {
	return &runtimecore.LeaseSnapshot{Identity: scheduler.issued, RouteJobType: "job"}, nil
}

type configurationRead func(context.Context) (jobdb.ConfigurationSnapshot, error)

func configurationTestSetup(t *testing.T, mode string, issued, live time.Time, timeout time.Duration, tenant, cell configurationRead) (*configurationScheduler, configurationRead) {
	t.Helper()
	key := jobdb.JobKey{TenantId: "tenant", JobId: "job"}
	identity := runtimecore.LeaseIdentity{JobKey: key, LeaseID: "lease", WorkerID: "worker", ExpiresAt: issued}
	scheduler := &configurationScheduler{
		row:    runtimecore.StoredJob{JobKey: key, Cell: jobdb.ResolvedCell{CellID: "owner"}, Store: jobdb.JobStoreActive},
		issued: identity, live: identity,
	}
	scheduler.live.ExpiresAt = live
	runtime, err := runtimecore.NewRuntime(runtimecore.Config{
		Projects: celltest.UnrestrictedProjects{}, Scheduler: scheduler, Chapters: &readTestChapters{}, Schemas: readTestSchemas{},
		Configurations:      interceptedConfigurationStore{read: func(ctx context.Context, _ string) (jobdb.ConfigurationSnapshot, error) { return tenant(ctx) }},
		CellConfigurations:  cellConfigurationReadFunc(func(ctx context.Context, _ jobdb.CellKey) (jobdb.ConfigurationSnapshot, error) { return cell(ctx) }),
		ConfigurationLimits: jobdb.ConfigurationLimits{ReadTimeout: timeout},
	})
	require.NoError(t, err)
	if mode == "handle" {
		lease, err := runtime.GetJobLease(t.Context(), jobdb.GetJobLeaseRequest{JobKey: key, WorkerID: identity.WorkerID, Routes: []jobdb.Route{{JobType: "job"}}})
		require.NoError(t, err)
		require.NotNil(t, lease)
		return scheduler, lease.GetConfiguration
	}
	return scheduler, func(ctx context.Context) (jobdb.ConfigurationSnapshot, error) {
		claims := leaseauth.Claims{TenantID: key.TenantId, JobID: key.JobId, LeaseID: identity.LeaseID, WorkerID: identity.WorkerID, ExpiresAt: issued}
		return runtime.GetConfiguration(leaseauth.WithClaims(ctx, claims), jobdb.GetConfigurationRequest{JobKey: key, LeaseID: identity.LeaseID})
	}
}

func TestCoreOwningCellConfigurationLeaseChecks(t *testing.T) {
	for _, mode := range []string{"request", "handle"} {
		t.Run(mode, func(t *testing.T) {
			for _, scenario := range []string{"no_lease_projection", "missing_job", "wrong_job", "wrong_lease", "wrong_worker", "cancelled", "archived", "replaced", "expired"} {
				t.Run(scenario, func(t *testing.T) {
					calls := 0
					store := func(context.Context) (jobdb.ConfigurationSnapshot, error) {
						calls++
						return configuration.Empty(), nil
					}
					expiry := time.Now().Add(time.Minute)
					scheduler, read := configurationTestSetup(t, mode, expiry, expiry, time.Second, store, store)
					switch scenario {
					case "missing_job":
						scheduler.missing = true
					case "wrong_job":
						scheduler.row.JobKey.TenantId = "other"
					case "wrong_lease":
						scheduler.live.LeaseID = "wrong"
					case "wrong_worker":
						scheduler.live.WorkerID = "other"
					case "cancelled":
						scheduler.row.CancelRequested = true
					case "archived":
						scheduler.row.Store = jobdb.JobStoreArchived
					case "replaced":
						scheduler.live.LeaseID, scheduler.live.WorkerID = "replacement", "new-worker"
					case "expired":
						scheduler.live.ExpiresAt = time.Now().Add(-time.Second)
					}
					result, err := read(t.Context())
					if scenario == "no_lease_projection" {
						require.Nil(t, scheduler.row.Lease)
						require.NoError(t, err)
						require.Equal(t, configuration.Empty(), result)
						require.Equal(t, 2, calls)
					} else {
						require.ErrorIs(t, err, jobdb.ErrExecutionLeaseLost)
						require.Equal(t, jobdb.ConfigurationSnapshot{}, result)
						require.Zero(t, calls)
					}
				})
			}
		})
	}
}

func TestCoreOwningCellConfigurationDeadline(t *testing.T) {
	for _, mode := range []string{"request", "handle"} {
		t.Run(mode, func(t *testing.T) {
			for _, scenario := range []string{"configuration_timeout", "caller_deadline", "issued_expiry", "scheduler_expiry", "caller_cancel"} {
				t.Run(scenario, func(t *testing.T) {
					soon := time.Now().Add(150 * time.Millisecond)
					long := soon.Add(time.Minute)
					issued, live, timeout := long, long, 10*time.Second
					ctx, cancel := context.WithCancel(t.Context())
					defer cancel()
					expectedDeadline := soon
					var deadlineCancel context.CancelFunc
					expectedErr := jobdb.ErrConfigurationUnavailable
					switch scenario {
					case "configuration_timeout":
						timeout = 150 * time.Millisecond
					case "caller_deadline":
						ctx, deadlineCancel = context.WithDeadline(ctx, soon)
						defer deadlineCancel()
					case "issued_expiry":
						issued, expectedErr = soon, jobdb.ErrExecutionLeaseLost
					case "scheduler_expiry":
						live, expectedErr = soon, jobdb.ErrExecutionLeaseLost
					case "caller_cancel":
						expectedDeadline = time.Time{}
					}
					var tenantStart, tenantDeadline, cellDeadline time.Time
					tenant := func(ctx context.Context) (jobdb.ConfigurationSnapshot, error) {
						tenantStart = time.Now()
						tenantDeadline, _ = ctx.Deadline()
						time.Sleep(5 * time.Millisecond)
						return configuration.Empty(), nil
					}
					cell := func(ctx context.Context) (jobdb.ConfigurationSnapshot, error) {
						cellDeadline, _ = ctx.Deadline()
						if scenario == "caller_cancel" {
							cancel()
						}
						<-ctx.Done()
						return jobdb.ConfigurationSnapshot{Revision: "local", Values: map[string]json.RawMessage{"local": json.RawMessage(`true`)}}, nil
					}
					_, read := configurationTestSetup(t, mode, issued, live, timeout, tenant, cell)
					start := time.Now()
					result, err := read(ctx)
					require.ErrorIs(t, err, expectedErr)
					require.Equal(t, jobdb.ConfigurationSnapshot{}, result)
					require.False(t, tenantDeadline.IsZero())
					require.Equal(t, tenantDeadline, cellDeadline)
					if expectedDeadline.IsZero() || scenario == "configuration_timeout" {
						require.WithinRange(t, tenantDeadline, start.Add(timeout), tenantStart.Add(timeout))
					} else {
						require.Equal(t, expectedDeadline, tenantDeadline)
					}
				})
			}
		})
	}
}

func TestCoreOwningCellConfigurationInFlightLeaseLoss(t *testing.T) {
	for _, mode := range []string{"request", "handle"} {
		t.Run(mode, func(t *testing.T) {
			for _, layer := range []string{"tenant", "cell"} {
				t.Run(layer, func(t *testing.T) {
					reason := "cancel"
					if layer == "cell" {
						reason = "replace"
					}
					t.Run(reason, func(t *testing.T) {
						entered, release, invalidated := make(chan struct{}), make(chan struct{}), make(chan struct{})
						unblock := sync.OnceFunc(func() { close(release) })
						defer unblock()
						store := func(name string) configurationRead {
							return func(context.Context) (jobdb.ConfigurationSnapshot, error) {
								if layer == name {
									close(entered)
									<-release
								}
								return jobdb.ConfigurationSnapshot{Revision: name, Values: map[string]json.RawMessage{name: json.RawMessage(`true`)}}, nil
							}
						}
						expiry := time.Now().Add(time.Minute)
						scheduler, read := configurationTestSetup(t, mode, expiry, expiry, 10*time.Second, store("tenant"), store("cell"))
						ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
						defer cancel()
						type outcome struct {
							snapshot jobdb.ConfigurationSnapshot
							err      error
						}
						done := make(chan outcome, 1)
						go func() { snapshot, err := read(ctx); done <- outcome{snapshot, err} }()
						select {
						case <-entered:
						case <-ctx.Done():
							t.Fatal("reader did not enter storage")
						}
						go func() {
							scheduler.mu.Lock()
							defer scheduler.mu.Unlock()
							if reason == "cancel" {
								scheduler.row.CancelRequested = true
							} else {
								scheduler.live.LeaseID = "replacement"
							}
							close(invalidated)
						}()
						select {
						case <-invalidated:
						case <-ctx.Done():
							t.Fatal("lease invalidation blocked on storage")
						}
						unblock()
						select {
						case result := <-done:
							require.ErrorIs(t, result.err, jobdb.ErrExecutionLeaseLost)
							require.Equal(t, jobdb.ConfigurationSnapshot{}, result.snapshot)
						case <-ctx.Done():
							t.Fatal("read did not finish after storage returned")
						}
					})
				})
			}
		})
	}
}
