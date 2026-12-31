package remote_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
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
		name, query, poll := "tenant", "/v1/tenants/tenant/jobs/query", "/v1/jobs/poll"
		if project {
			name, query, poll = "project", "/v1/projects/tenant/jobs/query", "/v1/projects/tenant/jobs/poll"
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
			out := make(chan error, 1)
			var page struct {
				Jobs []struct {
					JobKey         struct{ JobID string }
					LeaseExpiresAt *time.Time
				}
			}
			go func() {
				body := map[string]any{"availableRoutes": []jobdb.Route{{JobType: "ready"}}, "longPollUntil": until}
				out <- rawWaitRequest(ctx, server, query, body, &page)
			}()
			awaitHTTPWait(t, parked, out)
			key := submitHTTPReadyJob(t, ctx, backend, "listed", "ready")
			require.NoError(t, receiveHTTPWait(t, out))
			require.Len(t, page.Jobs, 1)
			require.Equal(t, key.JobId, page.Jobs[0].JobKey.JobID)
			require.Nil(t, page.Jobs[0].LeaseExpiresAt)
			pollBody := map[string]any{"workerId": "waiter", "routes": []jobdb.Route{{JobType: "ready"}}}
			if !project {
				pollBody["tenantId"] = "tenant"
			}
			var result struct {
				Leases []struct {
					Job struct{ JobKey struct{ JobID string } }
				}
			}
			require.NoError(t, rawWaitRequest(ctx, server, poll, pollBody, &result))
			require.Len(t, result.Leases, 1)
			require.Equal(t, key.JobId, result.Leases[0].Job.JobKey.JobID)
			pollBody["longPollUntil"] = until
			go func() { out <- rawWaitRequest(ctx, server, poll, pollBody, &result) }()
			awaitHTTPWait(t, parked, out)
			key = submitHTTPReadyJob(t, ctx, backend, "polled", "ready")
			require.NoError(t, receiveHTTPWait(t, out))
			require.Len(t, result.Leases, 1)
			require.Equal(t, key.JobId, result.Leases[0].Job.JobKey.JobID)
			expires := time.Now().Add(120 * time.Millisecond)
			pollBody["longPollUntil"] = expires
			require.NoError(t, rawWaitRequest(ctx, server, poll, pollBody, &result))
			require.Empty(t, result.Leases)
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
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			routes := []jobdb.Route{{JobType: "ready"}}
			until := time.Now().Add(5 * time.Second)
			out := make(chan error, 1)
			go func() {
				var result json.RawMessage
				if listing {
					out <- rawWaitRequest(ctx, server, "/v1/tenants/tenant/jobs/query", map[string]any{"availableRoutes": routes, "longPollUntil": until}, &result)
				} else {
					out <- rawWaitRequest(ctx, server, "/v1/jobs/poll", map[string]any{"tenantId": "tenant", "workerId": "cancel", "routes": routes, "longPollUntil": until}, &result)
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

func rawWaitRequest(ctx context.Context, server *httptest.Server, path string, payload map[string]any, result any) error {
	body, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, server.URL+path, bytes.NewReader(body))
	if err != nil {
		return err
	}
	request.Header.Set("Content-Type", "application/json")
	response, err := server.Client().Do(request)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		raw, err := io.ReadAll(response.Body)
		return fmt.Errorf("%s: status %d: %s (read error: %v)", path, response.StatusCode, raw, err)
	}
	return json.NewDecoder(response.Body).Decode(result)
}
