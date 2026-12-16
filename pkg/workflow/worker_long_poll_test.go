package workflow

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb/runtime/remote"
	"github.com/stretchr/testify/require"
)

type readyWorkPollRuntime struct {
	WorkflowRuntime
	poll func(context.Context, PollWorkRequest) ([]ExecutionLease, error)
}

func (runtime readyWorkPollRuntime) PollWork(ctx context.Context, req PollWorkRequest) ([]ExecutionLease, error) {
	return runtime.poll(ctx, req)
}

func TestWorkerLongPollLegacyServer(t *testing.T) {
	requests := make(chan time.Time, 32)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		var body struct {
			LongPollUntil *time.Time `json:"longPollUntil"`
		}
		if err := json.NewDecoder(request.Body).Decode(&body); err != nil || body.LongPollUntil == nil || !body.LongPollUntil.After(time.Now()) {
			t.Errorf("expected future deadline on legacy poll, got %+v, %v", body, err)
		}
		select {
		case requests <- time.Now():
		default:
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"leases":[]}`))
	}))
	t.Cleanup(server.Close)
	client, err := remote.New(server.URL, server.Client())
	require.NoError(t, err)
	engine := &workerEngine{runtime: client, pollTenantId: "tenant", pollGroups: []pollGroup{{routes: []Route{{JobType: "job"}}}}}
	startReadyWorkEngine(t, engine)
	var previous time.Time
	for range 4 {
		select {
		case next := <-requests:
			if !previous.IsZero() {
				require.GreaterOrEqual(t, next.Sub(previous), 35*time.Millisecond, "legacy responses must not produce a tight retry loop")
			}
			previous = next
		case <-time.After(time.Second):
			t.Fatal("worker did not repoll the legacy server")
		}
	}
}

func TestWorkerLongPollGroupsRotate(t *testing.T) {
	timed := make(chan string, 8)
	other := make(chan struct{}, 8)
	runtime := readyWorkPollRuntime{poll: func(ctx context.Context, req PollWorkRequest) ([]ExecutionLease, error) {
		route := req.Routes[0].JobType
		if req.LongPollUntil == nil {
			if route == "other" {
				other <- struct{}{}
			}
			return nil, nil
		}
		timed <- route
		timer := time.NewTimer(time.Until(*req.LongPollUntil))
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-timer.C:
			return nil, nil
		}
	}}
	engine := &workerEngine{runtime: runtime, pollTenantId: "tenant", maxActive: 1, pollGroups: []pollGroup{
		{routes: []Route{{JobType: "idle"}}}, {routes: []Route{{JobType: "other"}}},
	}}
	startReadyWorkEngine(t, engine)
	deadline := time.After(time.Second)
	for _, expected := range []string{"idle", "other"} {
		select {
		case route := <-timed:
			require.Equal(t, expected, route)
		case <-deadline:
			t.Fatal("a long poll starved the next group")
		}
		select {
		case <-other:
		case <-deadline:
			t.Fatal("the other group was not probed")
		}
	}
}

func startReadyWorkEngine(t *testing.T, engine *workerEngine) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		engine.Run(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Error("worker did not stop after cancellation")
		}
	})
}
