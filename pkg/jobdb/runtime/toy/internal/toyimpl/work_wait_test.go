package toyimpl

import (
	"context"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/celltest"
	"github.com/stretchr/testify/require"
)

func TestLongPollToyContention(t *testing.T) {
	for _, operation := range []string{"poll", "list"} {
		for _, lock := range []string{"engine", "record"} {
			for _, stop := range []string{"deadline", "cancellation"} {
				t.Run(operation+"/"+lock+"/"+stop, func(t *testing.T) {
					synctest.Test(t, func(t *testing.T) {
						checkLongPollToyContention(t, operation, lock, stop)
					})
				})
			}
		}
	}
}

func checkLongPollToyContention(t *testing.T, operation, lock, stop string) {
	t.Helper()
	ctx := celltest.Context(t.Context())
	runtime := New(WithProjects(celltest.UnrestrictedProjects{}))
	runtime.engine.clock = time.Now
	handle, err := celltest.Submit(runtime, ctx, jobdb.SubmitJobRequest{Job: jobdb.SubmitJob{
		TenantId: "tenant", JobID: "ready", JobType: "work", Cell: "test", CellRepo: "example.test/test", Data: jobdb.NewTaskDataOrPanic(1),
	}})
	require.NoError(t, err)
	var held *sync.Mutex
	if lock == "engine" {
		held = &runtime.engine.mu
	} else {
		held = &runtime.engine.jobRecords[handle.JobKey].mu
	}
	held.Lock()
	locked := true
	defer func() {
		if locked {
			held.Unlock()
		}
	}()

	started := time.Now()
	deadline := started.Add(100 * time.Millisecond)
	waitCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	if stop == "cancellation" {
		deadline = started.Add(3 * time.Second)
		defer time.AfterFunc(35*time.Millisecond, cancel).Stop()
	}
	routes := []jobdb.Route{{JobType: "work"}}
	type probeResult struct {
		count int
		err   error
	}
	done := make(chan probeResult, 1)
	go func() {
		if operation == "list" {
			page, err := runtime.ListJobs(waitCtx, jobdb.ListJobsRequest{TenantIds: []string{"tenant"}, AvailableRoutes: routes, LongPollUntil: &deadline})
			done <- probeResult{count: len(page.Jobs), err: err}
			return
		}
		leases, err := runtime.PollWork(waitCtx, jobdb.PollWorkRequest{TenantId: "tenant", WorkerID: "expired", Routes: routes, LongPollUntil: &deadline})
		done <- probeResult{count: len(leases), err: err}
	}()
	var got probeResult
	select {
	case got = <-done:
	case <-time.After(200 * time.Millisecond):
		t.Fatal("probe did not finish before the contended lock was released")
	}
	if stop == "deadline" {
		require.NoError(t, got.err)
		require.Equal(t, deadline, time.Now())
	} else {
		require.ErrorIs(t, got.err, context.Canceled)
	}
	require.Zero(t, got.count)
	held.Unlock()
	locked = false
	synctest.Wait()
	leases, err := runtime.PollWork(ctx, jobdb.PollWorkRequest{TenantId: "tenant", WorkerID: "after-release", Routes: routes})
	require.NoError(t, err)
	require.Len(t, leases, 1, "the expired probe must not acquire the ready job")
	require.Equal(t, handle.JobKey, leases[0].Job().JobKey)
}
