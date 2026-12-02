package sqlite

import (
	"context"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/celltest"
	"github.com/stretchr/testify/require"
)

func TestJobSupersessionSQLite(t *testing.T) {
	base := celltest.Context(context.Background())
	allow := func(context.Context, jobdb.JobKey) error { return nil }
	ctx := jobdb.WithJobReadAuthorizer(jobdb.WithJobCancellationAuthorizer(base, allow), allow)
	config := Config{Projects: celltest.UnrestrictedProjects{}, DBPath: filepath.Join(t.TempDir(), "jobs.db")}
	runtime, err := NewFromConfig(ctx, config)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, runtime.Close(ctx)) })
	_, err = runtime.CreateCell(ctx, jobdb.CreateCellRequest{TenantID: "tenant", Name: "test", Repo: "example.test/test"})
	require.NoError(t, err)
	request := func(id, previous string) jobdb.SubmitJobRequest {
		return jobdb.SubmitJobRequest{Job: jobdb.SubmitJob{TenantId: "tenant", Cell: "test", JobID: id, JobType: "test", Data: jobdb.NewTaskDataOrPanic(nil), Supersede: previous}}
	}
	old, err := runtime.SubmitJob(ctx, request("old", ""))
	require.NoError(t, err)
	require.Nil(t, old.SupersedeOutcome)
	lease, err := runtime.GetJobLease(ctx, jobdb.GetJobLeaseRequest{JobKey: old.JobKey, WorkerID: "worker", LeaseDuration: time.Minute, Routes: []jobdb.Route{{JobType: "test"}}})
	require.NoError(t, err)
	require.NotNil(t, lease)
	_, err = lease.SubmitJob(ctx, request("lease-child", "old"))
	require.ErrorIs(t, err, jobdb.ErrLeasePermissionDenied)
	_, err = runtime.SubmitJob(base, request("new", "old"))
	require.ErrorIs(t, err, jobdb.ErrCellForbidden)
	var count int
	require.NoError(t, runtime.db.QueryRow(`SELECT count(*) FROM jobdb_goal_preparations WHERE job_id='new'`).Scan(&count))
	require.Zero(t, count)
	_, err = runtime.SubmitJob(ctx, request("missing-target", "does-not-exist"))
	require.ErrorIs(t, err, jobdb.ErrJobNotFound)
	_, err = runtime.SubmitJob(ctx, request("self", "self"))
	require.ErrorIs(t, err, jobdb.ErrInvalidDependency)
	checks := 0
	order := jobdb.WithJobCancellationAuthorizer(ctx, func(ctx context.Context, key jobdb.JobKey) error {
		require.Equal(t, old.JobKey, key)
		checks++
		if checks == 2 {
			_, err := runtime.GetJob(ctx, jobdb.JobKey{TenantId: "tenant", JobId: "new"})
			require.NoError(t, err)
		}
		return nil
	})
	replacement, err := runtime.SubmitJob(order, request("new", "old"))
	require.NoError(t, err)
	require.Equal(t, 2, checks)
	require.Equal(t, &jobdb.SupersedeOutcome{PreviousJobID: "old", Status: jobdb.SupersedeCancelled}, replacement.SupersedeOutcome)
	require.ErrorIs(t, lease.KeepAlive(ctx), jobdb.ErrExecutionLeaseLost)
	readLink := func(ctx context.Context, want string) {
		info, err := runtime.GetJob(ctx, old.JobKey)
		require.NoError(t, err)
		require.Equal(t, jobdb.JobStatusCancelled, info.Status)
		require.Equal(t, want, info.Superseded)
		list, err := runtime.ListJobs(ctx, jobdb.ListJobsRequest{TenantIds: []string{"tenant"}, JobKeys: []jobdb.JobKey{old.JobKey}})
		require.NoError(t, err)
		require.Len(t, list.Jobs, 1)
		require.Equal(t, want, list.Jobs[0].Superseded)
		run, err := jobdb.GetJobRun(ctx, runtime, jobdb.GetJobRunRequest{JobKey: old.JobKey})
		require.NoError(t, err)
		require.Equal(t, want, run.Job.Superseded)
	}
	readLink(ctx, "new")
	readLink(base, "")
	require.NoError(t, runtime.Close(ctx))
	runtime, err = NewFromConfig(ctx, config)
	require.NoError(t, err)
	readLink(ctx, "new")
	require.NoError(t, runtime.CancelJob(ctx, jobdb.CancelJobRequest{JobKey: old.JobKey, Reason: "cannot overwrite"}))
	info, err := runtime.GetJob(ctx, old.JobKey)
	require.NoError(t, err)
	require.Equal(t, "superseded", info.CompletionDetail)
	_, err = runtime.SubmitJob(ctx, request("new", ""))
	require.ErrorIs(t, err, jobdb.ErrExistingJobMismatch)
	_, err = runtime.SubmitJob(ctx, request("new", "missing"))
	require.ErrorIs(t, err, jobdb.ErrExistingJobMismatch)
	_, err = runtime.SubmitJob(base, request("new", "old"))
	require.ErrorIs(t, err, jobdb.ErrJobNotFound)
	other := jobdb.WithCellAuthority(ctx, jobdb.CellAuthority{Principal: "other", TenantID: "*", Permissions: map[string]bool{"jobs.submit": true}})
	_, err = runtime.SubmitJob(other, request("new", "old"))
	require.ErrorIs(t, err, jobdb.ErrCellForbidden)
	require.NoError(t, execSupersessionSQL(runtime, `UPDATE jobdb_jobs SET hidden_at_ns=1 WHERE job_id='old'`))
	noCancel := jobdb.WithJobCancellationAuthorizer(ctx, func(context.Context, jobdb.JobKey) error {
		t.Fatal("definitive replay should not reauthorize cancellation")
		return nil
	})
	replayed, err := runtime.SubmitJob(noCancel, request("new", "old"))
	require.NoError(t, err)
	require.Equal(t, replacement, replayed)
	require.NoError(t, execSupersessionSQL(runtime, `UPDATE jobdb_jobs SET hidden_at_ns=1 WHERE job_id='new'`))
	_, err = runtime.SubmitJob(ctx, request("new", "old"))
	require.ErrorIs(t, err, jobdb.ErrJobNotFound)
	info, err = runtime.GetJob(ctx, old.JobKey)
	require.NoError(t, err)
	require.Empty(t, info.Superseded)
}

func TestJobSupersessionSQLiteRestartPending(t *testing.T) {
	base := celltest.Context(context.Background())
	allow := func(context.Context, jobdb.JobKey) error { return nil }
	ctx := jobdb.WithJobReadAuthorizer(jobdb.WithJobCancellationAuthorizer(base, allow), allow)
	config := Config{Projects: celltest.UnrestrictedProjects{}, DBPath: filepath.Join(t.TempDir(), "jobs.db")}
	runtime, err := NewFromConfig(ctx, config)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, runtime.Close(ctx)) })
	_, err = runtime.CreateCell(ctx, jobdb.CreateCellRequest{TenantID: "tenant", Name: "test", Repo: "example.test/test"})
	require.NoError(t, err)
	start := func(id string) jobdb.JobKey {
		handle, err := runtime.SubmitJob(ctx, jobdb.SubmitJobRequest{Job: jobdb.SubmitJob{TenantId: "tenant", Cell: "test", JobID: id, JobType: "test", Data: jobdb.NewTaskDataOrPanic(map[string]string{"source": id})}})
		require.NoError(t, err)
		return handle.JobKey
	}
	source, target := start("source"), start("target")
	request := jobdb.SubmitRestartJobRequest{RequestID: "operation", Job: jobdb.SubmitRestartJob{Cell: "test", PriorJobKey: source, Supersede: target.JobId}}
	require.NoError(t, execSupersessionSQL(runtime, `CREATE TRIGGER fail_publish BEFORE INSERT ON jobdb_jobs WHEN NEW.job_id NOT IN ('source','target') BEGIN SELECT RAISE(ABORT,'publication failed'); END`))
	var cancelChecks int
	counting := jobdb.WithJobCancellationAuthorizer(ctx, func(context.Context, jobdb.JobKey) error { cancelChecks++; return nil })
	_, err = runtime.SubmitRestartJob(counting, request)
	require.Error(t, err)
	require.Equal(t, 1, cancelChecks)
	require.NoError(t, execSupersessionSQL(runtime, `DROP TRIGGER fail_publish; CREATE TRIGGER fail_cancel BEFORE UPDATE ON jobdb_handoff_receipts BEGIN SELECT RAISE(ABORT,'cancel acknowledgement failed'); END`))
	handle, err := runtime.SubmitRestartJob(ctx, request)
	require.NoError(t, err)
	require.Equal(t, jobdb.SupersedeCancelFailed, handle.SupersedeOutcome.Status)
	info, err := runtime.GetJob(ctx, target)
	require.NoError(t, err)
	require.Equal(t, jobdb.JobStatusReady, info.Status)
	require.Empty(t, info.Superseded)
	sourceChapter, err := runtime.GetChapter(ctx, jobdb.ChapterRef{JobKey: source, Ordinal: 0})
	require.NoError(t, err)
	restartedChapter, err := runtime.GetChapter(ctx, jobdb.ChapterRef{JobKey: handle.JobKey, Ordinal: 0})
	require.NoError(t, err)
	require.Equal(t, sourceChapter, restartedChapter)
	require.NoError(t, runtime.Close(ctx))
	runtime, err = NewFromConfig(ctx, config)
	require.NoError(t, err)
	require.NoError(t, execSupersessionSQL(runtime, `DROP TRIGGER fail_cancel; UPDATE jobdb_jobs SET hidden_at_ns=1 WHERE job_id='target'`))
	replayed, err := runtime.SubmitRestartJob(ctx, request)
	require.NoError(t, err)
	require.Equal(t, handle, replayed)
	require.NoError(t, execSupersessionSQL(runtime, `UPDATE jobdb_jobs SET hidden_at_ns=NULL WHERE job_id='target'`))
	noCancel := jobdb.WithJobReadAuthorizer(base, allow)
	replayed, err = runtime.SubmitRestartJob(noCancel, request)
	require.NoError(t, err)
	require.Equal(t, handle, replayed)
	replayed, err = runtime.SubmitRestartJob(ctx, request)
	require.NoError(t, err)
	require.Equal(t, handle.JobKey, replayed.JobKey)
	require.Equal(t, jobdb.SupersedeCancelled, replayed.SupersedeOutcome.Status)
	info, err = runtime.GetJob(ctx, target)
	require.NoError(t, err)
	require.Equal(t, handle.JobKey.JobId, info.Superseded)
	info, err = runtime.GetJob(ctx, source)
	require.NoError(t, err)
	require.Equal(t, jobdb.JobStatusReady, info.Status)
}

func TestJobSupersessionSQLiteAdditiveSchemaAndFinalizedTarget(t *testing.T) {
	base := celltest.Context(context.Background())
	allow := func(context.Context, jobdb.JobKey) error { return nil }
	ctx := jobdb.WithJobReadAuthorizer(jobdb.WithJobCancellationAuthorizer(base, allow), allow)
	config := Config{Projects: celltest.UnrestrictedProjects{}, DBPath: filepath.Join(t.TempDir(), "jobs.db")}
	runtime, err := NewFromConfig(ctx, config)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, runtime.Close(ctx)) })
	_, err = runtime.CreateCell(ctx, jobdb.CreateCellRequest{TenantID: "tenant", Name: "test", Repo: "example.test/test"})
	require.NoError(t, err)
	submit := func(id, target string) (jobdb.JobHandle, error) {
		return runtime.SubmitJob(ctx, jobdb.SubmitJobRequest{Job: jobdb.SubmitJob{TenantId: "tenant", Cell: "test", JobID: id, JobType: "test", Supersede: target, Data: jobdb.NewTaskDataOrPanic(nil)}})
	}
	old, err := submit("old", "")
	require.NoError(t, err)
	legacy, err := submit("legacy", "")
	require.NoError(t, err)
	require.NoError(t, runtime.CancelJob(base, jobdb.CancelJobRequest{JobKey: old.JobKey, Reason: "original"}))
	require.NoError(t, execSupersessionSQL(runtime, `DROP TABLE jobdb_superseded; DROP TABLE jobdb_handoff_receipts`))
	require.NoError(t, runtime.Close(ctx))
	runtime, err = NewFromConfig(ctx, config)
	require.NoError(t, err)
	var format int
	require.NoError(t, runtime.db.QueryRow(`PRAGMA user_version`).Scan(&format))
	require.Equal(t, retiredGoalFormat, format)
	_, err = submit(legacy.JobKey.JobId, old.JobKey.JobId)
	require.ErrorIs(t, err, jobdb.ErrExistingJobMismatch)
	replacement, err := submit("replacement", old.JobKey.JobId)
	require.NoError(t, err)
	require.Equal(t, jobdb.SupersedeAlreadyFinished, replacement.SupersedeOutcome.Status)
	require.NoError(t, runtime.CancelJob(ctx, jobdb.CancelJobRequest{JobKey: old.JobKey, Superseded: replacement.JobKey.JobId, Reason: "no-op"}))
	info, err := runtime.GetJob(ctx, old.JobKey)
	require.NoError(t, err)
	require.Empty(t, info.Superseded)
	require.Equal(t, "original", info.CompletionDetail)
}

func TestJobSupersessionSQLiteConcurrentReplacements(t *testing.T) {
	runtime, base := cancelledFixture(t)
	ctx := jobdb.WithJobReadAuthorizer(base, func(context.Context, jobdb.JobKey) error { return nil })
	request := func(id, target string) jobdb.SubmitJobRequest {
		return jobdb.SubmitJobRequest{Job: jobdb.SubmitJob{TenantId: "tenant", Cell: "test", JobID: id, JobType: "test", Supersede: target, Data: jobdb.NewTaskDataOrPanic(nil)}}
	}
	old, err := runtime.SubmitJob(ctx, request("old", ""))
	require.NoError(t, err)
	var publicationBarrier sync.WaitGroup
	publicationBarrier.Add(2)
	type result struct {
		handle jobdb.JobHandle
		err    error
	}
	results := make(chan result, 2)
	for _, id := range []string{"first", "second"} {
		go func() {
			checks := 0
			reachedBarrier := false
			authority := jobdb.WithJobCancellationAuthorizer(ctx, func(context.Context, jobdb.JobKey) error {
				checks++
				if checks == 2 {
					reachedBarrier = true
					publicationBarrier.Done()
					publicationBarrier.Wait()
				}
				return nil
			})
			handle, err := runtime.SubmitJob(authority, request(id, old.JobKey.JobId))
			if !reachedBarrier {
				publicationBarrier.Done()
			}
			results <- result{handle, err}
		}()
	}
	statuses := map[jobdb.SupersedeStatus]string{}
	for range 2 {
		outcome := <-results
		require.NoError(t, outcome.err)
		statuses[outcome.handle.SupersedeOutcome.Status] = outcome.handle.JobKey.JobId
	}
	require.Contains(t, statuses, jobdb.SupersedeAlreadyFinished)
	require.Contains(t, statuses, jobdb.SupersedeCancelled)
	detail, err := runtime.GetJob(ctx, old.JobKey)
	require.NoError(t, err)
	require.Equal(t, statuses[jobdb.SupersedeCancelled], detail.Superseded)
}

func execSupersessionSQL(runtime *Runtime, query string) error {
	_, err := runtime.db.Exec(query)
	return err
}
