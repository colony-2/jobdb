package runtimecore_test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/celltest"
	"github.com/colony-2/jobdb/pkg/jobdb/configuration"
	"github.com/colony-2/jobdb/pkg/jobdb/internal/workwait"
	runtimecore "github.com/colony-2/jobdb/pkg/jobdb/runtime/core"
	"github.com/stretchr/testify/require"
)

type workHintTestScheduler struct {
	runtimecore.Scheduler
	probes atomic.Int32
	ready  atomic.Bool
}

func (scheduler *workHintTestScheduler) AcquireWork(_ context.Context, req runtimecore.WorkRequest) ([]runtimecore.LeaseSnapshot, error) {
	scheduler.probes.Add(1)
	if !scheduler.ready.CompareAndSwap(true, false) {
		return nil, nil
	}
	return []runtimecore.LeaseSnapshot{{Identity: runtimecore.LeaseIdentity{
		JobKey: jobdb.JobKey{TenantId: req.TenantId, JobId: "job"}, LeaseID: "lease", WorkerID: req.WorkerID,
	}}}, nil
}

type hintingTestScheduler struct {
	*workHintTestScheduler
	hints chan runtimecore.WorkHint
}

func (scheduler hintingTestScheduler) SubscribeWorkHints(context.Context) (<-chan runtimecore.WorkHint, error) {
	return scheduler.hints, nil
}

func (hintingTestScheduler) NextEligibleAt(context.Context, string, []jobdb.Route, time.Time) (time.Time, bool, error) {
	return time.Time{}, false, nil
}

func TestCoreLongPoll(t *testing.T) {
	for _, mode := range []string{"fallback", "ready-hint", "future-hint", "closed-stream"} {
		t.Run(mode, func(t *testing.T) {
			backend := &workHintTestScheduler{}
			var scheduler runtimecore.Scheduler = backend
			hints := make(chan runtimecore.WorkHint, 2)
			if mode != "fallback" {
				scheduler = hintingTestScheduler{workHintTestScheduler: backend, hints: hints}
			}
			open := celltest.UnrestrictedProjects{}
			runtime, err := runtimecore.NewRuntime(runtimecore.Config{
				Projects: open, Configurations: &configuration.MemoryStore{Projects: open}, Scheduler: scheduler, Chapters: noSummaryHistory{}, Schemas: readTestSchemas{},
			})
			require.NoError(t, err)
			parked := make(chan struct{}, 1)
			options := workwait.TestOptions{Waiting: func() {
				select {
				case parked <- struct{}{}:
				default:
				}
			}}
			if mode == "ready-hint" || mode == "future-hint" {
				options.Safety = time.Minute
			}
			ctx, cancel := context.WithTimeout(workwait.WithTestOptions(context.Background(), options), 2*time.Second)
			defer cancel()
			route := jobdb.Route{JobType: "job"}
			until := time.Now().Add(time.Second)
			type result struct {
				leases []jobdb.ExecutionLease
				err    error
				at     time.Time
			}
			done := make(chan result, 1)
			go func() {
				leases, err := runtime.PollWork(ctx, jobdb.PollWorkRequest{TenantId: "tenant", Routes: []jobdb.Route{route}, LongPollUntil: &until})
				done <- result{leases, err, time.Now()}
			}()
			select {
			case <-parked:
			case <-ctx.Done():
				t.Fatal("core did not park")
			}
			backend.ready.Store(true)
			var notBefore time.Time
			switch mode {
			case "ready-hint", "future-hint":
				if mode == "future-hint" {
					notBefore = time.Now().Add(80 * time.Millisecond)
				}
				hints <- runtimecore.WorkHint{TenantID: "unrelated", Route: route}
				hints <- runtimecore.WorkHint{TenantID: "tenant", Route: route, NotBefore: notBefore}
			case "closed-stream":
				close(hints)
			}
			select {
			case got := <-done:
				require.NoError(t, got.err)
				require.Len(t, got.leases, 1)
				require.False(t, got.at.Before(notBefore))
				require.EqualValues(t, 2, backend.probes.Load())
			case <-time.After(700 * time.Millisecond):
				t.Fatal("core did not acquire after wake")
			}
		})
	}
}
