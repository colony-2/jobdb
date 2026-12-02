package workflow_test

import (
	"context"
	"testing"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/celltest"

	wf "github.com/colony-2/jobdb/pkg/workflow"
	"github.com/stretchr/testify/require"
)

func TestExecutionJobIdentityAndBlockingWait(t *testing.T) {
	for _, backend := range []string{"toy", "sqlite", "remote"} {
		t.Run(backend, func(t *testing.T) {
			rt := alternateRuntime(t, backend)
			ctx := celltest.Context(context.Background())
			var want jobdb.JobHandle
			var identities []jobdb.JobHandle
			task := executionTestTask{"echo", func(tc wf.TaskContext, in jobdb.TaskData) (jobdb.TaskData, error) {
				require.Equal(t, want, tc.Job())
				child, err := tc.SubmitJob(ctx, jobdb.SubmitJob{Cell: "test", CellRepo: "example.test/test", JobID: "child", JobType: "child", Data: jobdb.NewTaskDataOrPanic(nil)})
				require.NoError(t, err)
				require.Equal(t, "child", child.JobKey.JobId)
				require.NotEqual(t, want.JobKey, child.JobKey)
				require.Equal(t, want.JobKey.TenantId, child.JobKey.TenantId)
				return in, nil
			}}
			w := wf.ExecutionWorker{JobType: "identity", Execute: func(c wf.ExecutionContext, in jobdb.JobData) (jobdb.JobData, error) {
				identities = append(identities, c.Job())
				return c.DoTask(invocation("identity"), func(context.Context) (jobdb.TaskData, error) { return in, nil })
			}}
			var err error
			want, err = celltest.Submit(rt, ctx, jobdb.SubmitJobRequest{Job: jobdb.SubmitJob{Cell: "test", CellRepo: "example.test/test", TenantId: "tenant", JobType: w.Name(), Data: jobdb.NewTaskDataOrPanic(nil)}})
			require.NoError(t, err)
			other, err := celltest.Submit(rt, ctx, jobdb.SubmitJobRequest{Job: jobdb.SubmitJob{Cell: "test", CellRepo: "example.test/test", TenantId: "tenant", JobType: "other", Data: jobdb.NewTaskDataOrPanic(nil)}})
			require.NoError(t, err)
			out, err := runExecutionTest(t, rt, want.JobKey, w, task)
			require.NoError(t, err)
			require.Equal(t, wf.JobRunCompleted, out.Status)
			_, err = replayExecutionTest(t, rt, want.JobKey, w, task)
			require.NoError(t, err)
			require.Equal(t, []jobdb.JobHandle{want, want}, identities)
			detail, err := wf.GetJobRun(ctx, rt, jobdb.GetJobRunRequest{JobKey: want.JobKey})
			require.NoError(t, err)
			require.Equal(t, want.JobKey, detail.Job.JobKey)
			otherJob, err := rt.GetJob(ctx, other.JobKey)
			require.NoError(t, err)
			require.Equal(t, jobdb.JobStatusReady, otherJob.Status)

			upstream, err := celltest.Submit(rt, ctx, jobdb.SubmitJobRequest{Job: jobdb.SubmitJob{Cell: "test", CellRepo: "example.test/test", TenantId: "tenant", JobType: "upstream", Data: jobdb.NewTaskDataOrPanic(nil)}})
			require.NoError(t, err)
			waiter := wf.ExecutionWorker{JobType: "waiter", Execute: func(c wf.ExecutionContext, in jobdb.JobData) (jobdb.JobData, error) {
				_, err := c.AwaitDependencies(jobdb.Dependency{Target: jobdb.DependencyTarget{JobID: upstream.JobKey.JobId}, Condition: jobdb.JobPrereqSuccess})
				return in, err
			}}
			key := submitExecutionTest(t, rt, waiter)
			out, err = runExecutionTest(t, rt, key, waiter)
			require.NoError(t, err)
			require.Equal(t, wf.JobRunSuspended, out.Status)
			require.NotNil(t, out.BlockingWait)
			require.NotEmpty(t, out.BlockingWait.WaitID)
			require.Equal(t, upstream.JobKey.JobId, out.BlockingWait.Dependencies[0].Target.JobID)
			waits, err := rt.ListDependencyWaits(ctx, jobdb.ListDependencyWaitsRequest{TenantId: "tenant", ConsumerJobID: key.JobId})
			require.NoError(t, err)
			require.Len(t, waits.Waits, 1)
			require.Equal(t, out.BlockingWait.WaitID, waits.Waits[0].WaitID)
		})
	}
}
