package remote_test

import (
	"context"
	"encoding/json"
	"fmt"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/celltest"
	"github.com/colony-2/jobdb/pkg/jobdb/configuration"
	"github.com/colony-2/jobdb/pkg/jobdb/runtime/sqlite"
	"github.com/colony-2/jobdb/pkg/jobdb/runtime/toy"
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
