package workflow_test

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/celltest"

	wf "github.com/colony-2/jobdb/pkg/workflow"
	"github.com/stretchr/testify/require"
)

func TestTaskAwaitDependenciesCycleKeepsLease(t *testing.T) {
	for _, backend := range []string{"sqlite", "remote"} {
		t.Run(backend, func(t *testing.T) {
			ctx := celltest.Context(context.Background())
			rt := alternateRuntime(t, backend)
			worker := wf.ExecutionWorker{JobType: "cycle-wait", Execute: func(execution wf.ExecutionContext, in jobdb.JobData) (jobdb.JobData, error) {
				return execution.DoTask(invocation("wait"), func(context.Context) (jobdb.TaskData, error) { return in, nil })
			}}
			jobA := submitExecutionTest(t, rt, worker)
			jobB := submitExecutionTest(t, rt, worker)
			dependencyOn := func(key jobdb.JobKey) jobdb.Dependency {
				return jobdb.Dependency{Target: jobdb.DependencyTarget{JobID: key.JobId}, Condition: jobdb.JobPrereqSuccess}
			}
			run := func(key jobdb.JobKey, task wf.TaskWorker) wf.JobRunOutcome {
				lease, err := rt.GetJobLease(ctx, jobdb.GetJobLeaseRequest{
					JobKey: key, WorkerID: "cycle-test", Routes: []jobdb.Route{{JobType: worker.Name()}}, LeaseDuration: time.Minute,
				})
				require.NoError(t, err)
				require.NotNil(t, lease)
				runnable, err := wf.GetJobForRunWithLease(ctx, rt, lease, wf.GetJobForRunRequest{
					JobKey: key, JobWorker: worker, TaskWorkers: []wf.TaskWorker{task},
				})
				require.NoError(t, err)
				outcome, err := runnable.Run(nil)
				require.NoError(t, err)
				return outcome
			}
			waitForA := dependencyOn(jobA)
			taskB := executionTestTask{"echo", func(taskCtx wf.TaskContext, _ jobdb.TaskData) (jobdb.TaskData, error) {
				bindings, err := taskCtx.AwaitDependencies(waitForA)
				if err != nil {
					return nil, err
				}
				if len(bindings) != 1 || bindings[0].State != jobdb.DependencySatisfied {
					return nil, fmt.Errorf("expected one satisfied dependency, got %+v", bindings)
				}
				return jobdb.NewTaskDataOrPanic(bindings[0].SatisfiedByJobID), nil
			}}
			blocked := run(jobB, taskB)
			require.Equal(t, wf.JobRunSuspended, blocked.Status)
			require.NotNil(t, blocked.BlockingWait)
			require.NotEmpty(t, blocked.BlockingWait.WaitID)
			require.Equal(t, jobdb.DependencyPending, blocked.BlockingWait.State)
			require.Len(t, blocked.BlockingWait.Dependencies, 1)
			require.Equal(t, waitForA.Target.JobID, blocked.BlockingWait.Dependencies[0].Target.JobID)
			originalWait := jobdb.DependencyWaitKey{JobKey: jobB, WaitID: blocked.BlockingWait.WaitID}

			taskA := executionTestTask{"echo", func(taskCtx wf.TaskContext, _ jobdb.TaskData) (jobdb.TaskData, error) {
				if _, err := taskCtx.AwaitDependencies(dependencyOn(jobB)); !errors.Is(err, jobdb.ErrDependencyCycle) {
					return nil, fmt.Errorf("expected dependency cycle, got %v", err)
				}
				return jobdb.NewTaskDataOrPanic("handled cycle"), nil
			}}
			completedA := run(jobA, taskA)
			require.Equal(t, wf.JobRunCompleted, completedA.Status)
			require.Equal(t, `"handled cycle"`, string(completedA.Output.GetDataOrPanic()))

			wait, err := rt.GetDependencyWait(ctx, originalWait)
			require.NoError(t, err)
			require.Equal(t, jobdb.DependencySatisfied, wait.State)
			require.Len(t, wait.Dependencies, 1)
			require.Equal(t, jobA.JobId, wait.Dependencies[0].SatisfiedByJobID)
			completedB := run(jobB, taskB)
			require.Equal(t, wf.JobRunCompleted, completedB.Status)
			require.Equal(t, jobdb.NewTaskDataOrPanic(jobA.JobId).GetDataOrPanic(), completedB.Output.GetDataOrPanic())
		})
	}
}

func TestExecutionExactDependencyFailureAndReplay(t *testing.T) {
	for _, backend := range []string{"toy", "sqlite", "remote"} {
		for _, submission := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/submission=%v", backend, submission), func(t *testing.T) {
				ctx := celltest.Context(context.Background())
				rt := alternateRuntime(t, backend)
				a, err := celltest.Submit(rt, ctx, jobdb.SubmitJobRequest{Job: jobdb.SubmitJob{Cell: "test", CellRepo: "example.test/test", TenantId: "tenant", JobType: "producer", Data: jobdb.NewTaskDataOrPanic(nil)}})
				require.NoError(t, err)
				dependency := jobdb.Dependency{Target: jobdb.DependencyTarget{JobID: a.JobKey.JobId}, Condition: jobdb.JobPrereqSuccess}
				var calls atomic.Int32
				consumer := wf.ExecutionWorker{JobType: "consumer", Execute: func(c wf.ExecutionContext, in jobdb.JobData) (jobdb.JobData, error) {
					calls.Add(1)
					_, err := c.AwaitDependencies(dependency)
					return nil, err
				}}
				request := jobdb.SubmitJobRequest{Job: jobdb.SubmitJob{Cell: "test", CellRepo: "example.test/test", TenantId: "tenant", JobType: "consumer", Data: jobdb.NewTaskDataOrPanic(nil), RunPolicy: jobdb.RunPolicy{Retry: jobdb.RetryPolicy{MaximumAttempts: 3}}}}
				if submission {
					request.Job.Dependencies = []jobdb.Dependency{dependency}
				}
				h, err := celltest.Submit(rt, ctx, request)
				require.NoError(t, err)
				if !submission {
					out, err := runExecutionTest(t, rt, h.JobKey, consumer)
					require.NoError(t, err)
					require.Equal(t, wf.JobRunSuspended, out.Status)
				}
				require.NoError(t, rt.CancelJob(ctx, jobdb.CancelJobRequest{JobKey: a.JobKey, Reason: "producer cancelled"}))
				out, err := runExecutionTest(t, rt, h.JobKey, consumer)
				require.NoError(t, err)
				require.Equal(t, wf.JobRunFailed, out.Status)
				if submission {
					require.Zero(t, calls.Load())
				}
				beforeReplay := calls.Load()
				_, err = replayExecutionTest(t, rt, h.JobKey, consumer)
				var typed *jobdb.DependencyFailedError
				require.ErrorAs(t, err, &typed)
				require.True(t, typed.NonRetryable())
				require.Equal(t, a.JobKey.JobId, typed.Failure.JobID)
				if submission {
					require.Equal(t, beforeReplay, calls.Load())
				}
				job, err := rt.GetJob(ctx, h.JobKey)
				require.NoError(t, err)
				_, err = job.Data.GetData()
				var recorded *jobdb.DependencyFailedError
				require.ErrorAs(t, err, &recorded)
				require.Equal(t, typed.Failure, recorded.Failure)
			})
		}
	}
}
