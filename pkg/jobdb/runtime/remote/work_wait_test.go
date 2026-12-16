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
	"github.com/colony-2/jobdb/pkg/jobdb/internal/workwait"
	"github.com/colony-2/jobdb/pkg/jobdb/runtime/remote"
	"github.com/colony-2/jobdb/pkg/jobdb/runtime/toy"
	"github.com/stretchr/testify/require"
)

func TestLongPollHTTP(t *testing.T) {
	for _, project := range []bool{false, true} {
		name, query, newClient := "tenant", "/v1/tenants/tenant/jobs/query", remote.New
		if project {
			name, query, newClient = "project", "/v1/projects/tenant/jobs/query", remote.NewProjectRuntime
		}
		t.Run(name, func(t *testing.T) {
			backend := toy.New(toy.WithProjects(celltest.UnrestrictedProjects{}))
			parked := make(chan struct{}, 1)
			handler := celltest.Handler(remote.NewServer(backend))
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				ctx := workwait.WithTestOptions(req.Context(), workwait.TestOptions{Safety: time.Minute, Waiting: func() {
					select {
					case parked <- struct{}{}:
					default:
					}
				}})
				handler.ServeHTTP(w, req.WithContext(ctx))
			}))
			t.Cleanup(server.Close)
			client, err := newClient(server.URL, server.Client())
			require.NoError(t, err)
			ctx, cancel := context.WithTimeout(celltest.Context(context.Background()), 5*time.Second)
			defer cancel()
			until := time.Now().Add(3 * time.Second)
			for _, invalid := range []string{"", `,"availableRoutes":[]`, `,"availableRoutes":[{"jobType":"ready"}],"pageToken":"next"`} {
				body := `{"longPollUntil":"` + until.UTC().Format(time.RFC3339Nano) + `"` + invalid + `}`
				response, err := server.Client().Post(server.URL+query, "application/json", strings.NewReader(body))
				require.NoError(t, err)
				raw, err := io.ReadAll(response.Body)
				response.Body.Close()
				require.NoError(t, err)
				require.Equal(t, http.StatusBadRequest, response.StatusCode, string(raw))
			}
			routes := []jobdb.Route{{JobType: "ready"}}
			list := jobdb.ListJobsRequest{TenantIds: []string{"tenant"}, AvailableRoutes: routes, LongPollUntil: &until}
			out := make(chan error, 1)
			var page jobdb.ListJobsResponse
			go func() {
				var err error
				page, err = client.ListJobs(ctx, list)
				out <- err
			}()
			awaitHTTPWait(t, parked, out)
			key := submitHTTPReadyJob(t, ctx, backend, "listed", "ready")
			require.NoError(t, receiveHTTPWait(t, out))
			require.Len(t, page.Jobs, 1)
			require.Equal(t, key, page.Jobs[0].JobKey)
			require.Nil(t, page.Jobs[0].LeaseExpiresAt)
			leases, err := client.PollWork(ctx, jobdb.PollWorkRequest{TenantId: "tenant", WorkerID: "test", Routes: routes})
			require.NoError(t, err)
			require.Len(t, leases, 1)
			require.Equal(t, key, leases[0].Job().JobKey)
			var polled []jobdb.ExecutionLease
			go func() {
				var err error
				polled, err = client.PollWork(ctx, jobdb.PollWorkRequest{TenantId: "tenant", WorkerID: "waiter", Routes: routes, LongPollUntil: &until})
				out <- err
			}()
			awaitHTTPWait(t, parked, out)
			key = submitHTTPReadyJob(t, ctx, backend, "polled", "ready")
			require.NoError(t, receiveHTTPWait(t, out))
			require.Len(t, polled, 1)
			require.Equal(t, key, polled[0].Job().JobKey)
			expires := time.Now().Add(120 * time.Millisecond)
			leases, err = client.PollWork(ctx, jobdb.PollWorkRequest{TenantId: "tenant", WorkerID: "empty", Routes: routes, LongPollUntil: &expires})
			require.NoError(t, err)
			require.Empty(t, leases)
			require.False(t, time.Now().Before(expires))
		})
	}
}

func awaitHTTPWait(t *testing.T, parked <-chan struct{}, out <-chan error) {
	t.Helper()
	select {
	case <-parked:
	case err := <-out:
		t.Fatalf("HTTP call returned before waiting: %v", err)
	case <-time.After(time.Second):
		t.Fatal("HTTP call did not reach the wait loop")
	}
}

func receiveHTTPWait(t *testing.T, out <-chan error) error {
	t.Helper()
	select {
	case err := <-out:
		return err
	case <-time.After(time.Second):
		t.Fatal("HTTP call did not wake after submit")
		return nil
	}
}

func submitHTTPReadyJob(t *testing.T, ctx context.Context, runtime jobdb.ConsumerRuntime, id, jobType string) jobdb.JobKey {
	t.Helper()
	handle, err := celltest.Submit(runtime, ctx, jobdb.SubmitJobRequest{Job: jobdb.SubmitJob{
		TenantId: "tenant", JobID: id, Cell: "ready", CellRepo: "example.test/ready", JobType: jobType, Data: jobdb.NewTaskDataOrPanic(1),
	}})
	require.NoError(t, err)
	return handle.JobKey
}

func TestLongPollListLegacyHTTP(t *testing.T) {
	for _, project := range []bool{false, true} {
		name, newClient := "tenant", remote.New
		if project {
			name, newClient = "project", remote.NewProjectRuntime
		}
		t.Run(name, func(t *testing.T) {
			var attempts, withDeadline atomic.Int32
			backend := toy.New(toy.WithProjects(celltest.UnrestrictedProjects{}))
			ctx := celltest.Context(context.Background())
			key := submitHTTPReadyJob(t, ctx, backend, "legacy", "ready")
			handler := celltest.Handler(remote.NewServer(backend))
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				attempts.Add(1)
				var fields map[string]json.RawMessage
				if err := json.NewDecoder(req.Body).Decode(&fields); err != nil {
					t.Error(err)
					w.WriteHeader(http.StatusInternalServerError)
					return
				}
				if _, ok := fields["longPollUntil"]; ok {
					withDeadline.Add(1)
					http.Error(w, "unknown field longPollUntil", http.StatusBadRequest)
					return
				}
				raw, _ := json.Marshal(fields)
				req.Body = io.NopCloser(strings.NewReader(string(raw)))
				handler.ServeHTTP(w, req)
			}))
			t.Cleanup(server.Close)
			client, err := newClient(server.URL, server.Client())
			require.NoError(t, err)
			until := time.Now().Add(time.Second)
			for range 2 {
				list, err := client.ListJobs(ctx, jobdb.ListJobsRequest{
					TenantIds: []string{"tenant"}, AvailableRoutes: []jobdb.Route{{JobType: "ready"}}, LongPollUntil: &until,
				})
				require.NoError(t, err)
				require.Len(t, list.Jobs, 1)
				require.Equal(t, key, list.Jobs[0].JobKey)
			}
			require.EqualValues(t, 3, attempts.Load())
			require.EqualValues(t, 1, withDeadline.Load())
		})
	}
}

func TestLongPollCancellationHTTP(t *testing.T) {
	for _, listing := range []bool{false, true} {
		name := "poll"
		if listing {
			name = "list"
		}
		t.Run(name, func(t *testing.T) {
			backend := toy.New(toy.WithProjects(celltest.UnrestrictedProjects{}))
			parked, finished := make(chan struct{}, 1), make(chan struct{}, 1)
			handler := celltest.Handler(remote.NewServer(backend))
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				ctx := workwait.WithTestOptions(req.Context(), workwait.TestOptions{Safety: time.Minute, Waiting: func() {
					select {
					case parked <- struct{}{}:
					default:
					}
				}})
				handler.ServeHTTP(w, req.WithContext(ctx))
				finished <- struct{}{}
			}))
			t.Cleanup(server.Close)
			client, err := remote.New(server.URL, server.Client())
			require.NoError(t, err)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			routes := []jobdb.Route{{JobType: "ready"}}
			until := time.Now().Add(5 * time.Second)
			out := make(chan error, 1)
			go func() {
				if listing {
					_, err := client.ListJobs(ctx, jobdb.ListJobsRequest{TenantIds: []string{"tenant"}, AvailableRoutes: routes, LongPollUntil: &until})
					out <- err
				} else {
					_, err := client.PollWork(ctx, jobdb.PollWorkRequest{TenantId: "tenant", WorkerID: "cancel", Routes: routes, LongPollUntil: &until})
					out <- err
				}
			}()
			awaitHTTPWait(t, parked, out)
			cancel()
			require.ErrorIs(t, receiveHTTPWait(t, out), context.Canceled)
			select {
			case <-finished:
			case <-time.After(time.Second):
				t.Fatal("server kept waiting after HTTP client cancellation")
			}
		})
	}
}
