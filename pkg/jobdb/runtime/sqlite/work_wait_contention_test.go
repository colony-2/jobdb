package sqlite

import (
	"context"
	"database/sql"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/celltest"
	"github.com/stretchr/testify/require"
)

func readySQLitePoll(t *testing.T) (context.Context, *Runtime, string, jobdb.JobKey, jobdb.PollWorkRequest) {
	t.Helper()
	ctx := celltest.Context(t.Context())
	path := filepath.Join(t.TempDir(), "jobs.db")
	runtime, err := NewFromConfig(ctx, Config{Projects: celltest.UnrestrictedProjects{}, DBPath: path})
	require.NoError(t, err)
	t.Cleanup(func() { _ = runtime.Close(ctx) })
	handle, err := celltest.Submit(runtime, ctx, jobdb.SubmitJobRequest{Job: jobdb.SubmitJob{
		TenantId: "tenant", JobID: "ready", JobType: "work", Cell: "test", CellRepo: "example.test/test", Data: jobdb.NewTaskDataOrPanic(1),
	}})
	require.NoError(t, err)
	request := jobdb.PollWorkRequest{TenantId: "tenant", WorkerID: "waiter", Routes: []jobdb.Route{{JobType: "work"}}}
	return ctx, runtime, path, handle.JobKey, request
}

func TestLongPollPreservesCommittedLease(t *testing.T) {
	ctx, runtime, _, key, request := readySQLitePoll(t)
	deadline := time.Now().Add(500 * time.Millisecond)
	clockCalls := 0
	runtime.clock = func() time.Time {
		clockCalls++
		if clockCalls == 3 {
			time.Sleep(time.Until(deadline.Add(10 * time.Millisecond)))
		}
		return time.Now().UTC()
	}
	request.LongPollUntil = &deadline
	request.Limit = 2
	leases, err := runtime.PollWork(ctx, request)
	require.NoError(t, err)
	require.GreaterOrEqual(t, clockCalls, 3, "the second acquisition attempt must reach the deadline")
	var worker string
	var acquiredAt int64
	require.NoError(t, runtime.db.QueryRowContext(ctx, `SELECT lease_worker_id, last_lease_updated_at_ns
		FROM jobdb_jobs WHERE tenant_id=? AND job_id=?`, key.TenantId, key.JobId).Scan(&worker, &acquiredAt))
	require.Equal(t, request.WorkerID, worker)
	require.True(t, time.Unix(0, acquiredAt).Before(deadline))
	require.Len(t, leases, 1)
	require.Equal(t, key, leases[0].Job().JobKey)
}

func TestLongPollSQLiteContention(t *testing.T) {
	for _, outcome := range []string{"deadline", "cancellation", "lock-released"} {
		t.Run(outcome, func(t *testing.T) {
			ctx, runtime, path, key, request := readySQLitePoll(t)
			other, err := sql.Open("sqlite", path)
			require.NoError(t, err)
			defer other.Close()
			writer, err := other.BeginTx(ctx, nil)
			require.NoError(t, err)
			defer writer.Rollback()
			_, err = writer.ExecContext(ctx, "UPDATE jobdb_jobs SET job_id=job_id WHERE 0")
			require.NoError(t, err)

			entered := make(chan struct{})
			var once sync.Once
			runtime.clock = func() time.Time {
				once.Do(func() { close(entered) })
				return time.Now().UTC()
			}
			waitCtx, cancel := context.WithCancel(ctx)
			defer cancel()
			deadline := time.Now().Add(3 * time.Second)
			if outcome == "deadline" {
				deadline = time.Now().Add(120 * time.Millisecond)
			}
			request.LongPollUntil = &deadline
			type pollResult struct {
				leases []jobdb.ExecutionLease
				err    error
			}
			done := make(chan pollResult, 1)
			go func() {
				leases, err := runtime.PollWork(waitCtx, request)
				done <- pollResult{leases, err}
			}()
			select {
			case <-entered:
			case <-time.After(time.Second):
				t.Fatal("poll never entered the wait loop")
			}
			if outcome != "deadline" {
				select {
				case got := <-done:
					t.Fatalf("poll returned while contended: %+v", got)
				case <-time.After(35 * time.Millisecond):
				}
				if outcome == "cancellation" {
					cancel()
				} else {
					require.NoError(t, writer.Rollback())
				}
			}
			var got pollResult
			select {
			case got = <-done:
			case <-time.After(650 * time.Millisecond):
				t.Fatal("poll did not honor its bound under SQLite writer contention")
			}
			var busyTimeout int
			require.NoError(t, runtime.db.QueryRowContext(ctx, "PRAGMA busy_timeout").Scan(&busyTimeout))
			require.Equal(t, defaultSQLiteBusyTimeoutMS, busyTimeout)
			if outcome == "lock-released" {
				require.NoError(t, got.err)
				require.Len(t, got.leases, 1)
				require.Equal(t, key, got.leases[0].Job().JobKey)
				return
			}
			if outcome == "deadline" {
				require.NoError(t, got.err)
				require.False(t, time.Now().Before(deadline))
			} else {
				require.ErrorIs(t, got.err, context.Canceled)
			}
			require.Empty(t, got.leases)
			require.NoError(t, writer.Rollback())
			request.LongPollUntil = nil
			request.WorkerID = "after-release"
			leases, err := runtime.PollWork(ctx, request)
			require.NoError(t, err)
			require.Len(t, leases, 1, "the expired probe must not acquire the ready job")
			require.Equal(t, key, leases[0].Job().JobKey)
		})
	}
}
