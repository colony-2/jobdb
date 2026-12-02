package remote

import (
	"context"
	"testing"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/celltest"
	"github.com/stretchr/testify/require"
)

func TestDependencyDiscovery(t *testing.T) {
	goalRuntimes(t, func(t *testing.T, r jobdb.WorkflowRuntime) {
		ctx := celltest.Context(context.Background())
		a := goalSubmit(t, r, "a")
		b := goalSubmit(t, r, "b")
		da := jobdb.Dependency{Target: jobdb.DependencyTarget{JobID: a.JobKey.JobId}, Condition: jobdb.JobPrereqSuccess}
		db := jobdb.Dependency{Target: jobdb.DependencyTarget{JobID: b.JobKey.JobId}, Condition: jobdb.JobPrereqComplete}
		c := goalSubmit(t, r, "consumer", da, db)
		_ = goalSubmit(t, r, "consumer-2", da)
		req := jobdb.ListDependencyWaitsRequest{TenantId: "tenant", Target: &da.Target, PageSize: 1}
		first, err := r.ListDependencyWaits(ctx, req)
		require.NoError(t, err)
		require.Len(t, first.Waits, 1)
		require.NotEmpty(t, first.NextPageToken)
		bad := req
		bad.TenantId = "other"
		bad.PageToken = first.NextPageToken
		_, err = r.ListDependencyWaits(ctx, bad)
		require.ErrorIs(t, err, jobdb.ErrInvalidDependency)
		req.PageToken = first.NextPageToken
		second, err := r.ListDependencyWaits(ctx, req)
		require.NoError(t, err)
		require.Len(t, second.Waits, 1)
		require.Empty(t, second.NextPageToken)
		info, err := r.GetJob(ctx, c.JobKey)
		require.NoError(t, err)
		require.NotNil(t, info.BlockingWait)
		require.Equal(t, "submission", info.BlockingWait.WaitID)
		require.Len(t, info.BlockingWait.Dependencies, 2)
		jobs, err := r.ListJobs(ctx, jobdb.ListJobsRequest{TenantIds: []string{"tenant"}, JobKeys: []jobdb.JobKey{c.JobKey}})
		require.NoError(t, err)
		require.Len(t, jobs.Jobs, 1)
		require.Nil(t, jobs.Jobs[0].BlockingWait)
		require.Equal(t, &jobdb.DependencyWaitSummary{WaitID: info.BlockingWait.WaitID, Deadline: info.BlockingWait.Deadline}, jobs.Jobs[0].BlockingWaitSummary)

		// Satisfying one dependency removes only that reverse edge; the wait remains.
		goalComplete(t, r, a, true)
		req.PageToken = ""
		gone, err := r.ListDependencyWaits(ctx, req)
		require.NoError(t, err)
		require.Empty(t, gone.Waits)
		forward, err := r.ListDependencyWaits(ctx, jobdb.ListDependencyWaitsRequest{TenantId: "tenant", ConsumerJobID: c.JobKey.JobId})
		require.NoError(t, err)
		require.Len(t, forward.Waits, 1)
		require.Equal(t, jobdb.DependencyPending, forward.Waits[0].State)
		require.Equal(t, a.JobKey.JobId, forward.Waits[0].Dependencies[0].SatisfiedByJobID)
		reverseB, err := r.ListDependencyWaits(ctx, jobdb.ListDependencyWaitsRequest{TenantId: "tenant", Target: &db.Target})
		require.NoError(t, err)
		require.Len(t, reverseB.Waits, 1)
		require.NoError(t, r.CancelJob(ctx, jobdb.CancelJobRequest{JobKey: b.JobKey}))
		done, err := r.ListDependencyWaits(ctx, jobdb.ListDependencyWaitsRequest{TenantId: "tenant", ConsumerJobID: c.JobKey.JobId, States: []jobdb.DependencyState{jobdb.DependencySatisfied}})
		require.NoError(t, err)
		require.Len(t, done.Waits, 1)
		require.Equal(t, a.JobKey.JobId, done.Waits[0].Dependencies[0].SatisfiedByJobID)
		info, err = r.GetJob(ctx, c.JobKey)
		require.NoError(t, err)
		require.Nil(t, info.BlockingWait)
		_, err = r.ListDependencyWaits(ctx, jobdb.ListDependencyWaitsRequest{TenantId: "tenant", Target: &da.Target, States: []jobdb.DependencyState{jobdb.DependencySatisfied}})
		require.ErrorIs(t, err, jobdb.ErrInvalidDependency)
	})
}

func TestDependencyDiscoverySkipsExpiredPages(t *testing.T) {
	goalRuntimes(t, func(t *testing.T, r jobdb.WorkflowRuntime) {
		ctx := celltest.Context(context.Background())
		a := goalSubmit(t, r, "a")
		d := jobdb.Dependency{Target: jobdb.DependencyTarget{JobID: a.JobKey.JobId}, Condition: jobdb.JobPrereqSuccess}
		// Prefix becomes expired without a scheduler mutation; a later consumer stays blocked.
		expires := time.Now().Add(250 * time.Millisecond)
		for _, id := range []string{"c1", "c2", "c3"} {
			h := goalSubmit(t, r, id)
			l, err := r.GetJobLease(ctx, jobdb.GetJobLeaseRequest{JobKey: h.JobKey, WorkerID: "worker", Routes: []jobdb.Route{{JobType: "work"}}, LeaseDuration: time.Minute})
			require.NoError(t, err)
			deadline := expires
			if id == "c3" {
				deadline = time.Now().Add(time.Hour)
			}
			require.NoError(t, l.Reschedule(ctx, jobdb.RescheduleExecutionRequest{NextRoute: jobdb.Route{JobType: "work"}, DependencyWait: &jobdb.DependencyWait{WaitID: "wait", Dependencies: []jobdb.Dependency{d}, Deadline: &deadline}}))
		}
		time.Sleep(time.Until(expires) + time.Millisecond)
		for range 2 {
			page, err := r.ListDependencyWaits(ctx, jobdb.ListDependencyWaitsRequest{TenantId: "tenant", Target: &d.Target, PageSize: 1})
			require.NoError(t, err)
			require.Len(t, page.Waits, 1)
			require.Equal(t, "c3", page.Waits[0].JobKey.JobId)
			require.Empty(t, page.NextPageToken)
			expired, err := r.ListDependencyWaits(ctx, jobdb.ListDependencyWaitsRequest{TenantId: "tenant", ConsumerJobID: "c1", States: []jobdb.DependencyState{jobdb.DependencyTimedOut}})
			require.NoError(t, err)
			require.Len(t, expired.Waits, 1)
		}
	})
}
