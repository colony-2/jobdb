package workflow_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/celltest"

	wf "github.com/colony-2/jobdb/pkg/workflow"
	"github.com/stretchr/testify/require"
)

func TestExecutionGoalWaitRecoveryAndReplay(t *testing.T) {
	for _, backend := range []string{"toy", "sqlite", "remote"} {
		for _, inTask := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/task=%v", backend, inTask), func(t *testing.T) {
				ctx := celltest.Context(context.Background())
				rt := alternateRuntime(t, backend)
				producer := wf.ExecutionWorker{JobType: "producer", Execute: func(wf.ExecutionContext, jobdb.JobData) (jobdb.JobData, error) {
					return jobdb.NewTaskDataOrPanic("winner"), nil
				}}
				first := submitExecutionTest(t, rt, producer)
				info, err := rt.GetJob(ctx, first)
				require.NoError(t, err)
				var bound string
				var calls atomic.Int32
				task := executionTestTask{"echo", func(c wf.TaskContext, in jobdb.TaskData) (jobdb.TaskData, error) {
					calls.Add(1)
					bindings, err := c.AwaitGoals(info.GoalID)
					if err != nil {
						return nil, err
					}
					bound = bindings[0].SatisfiedByJobID
					return jobdb.NewTaskDataOrPanic(bound), nil
				}}
				consumer := wf.ExecutionWorker{JobType: "consumer", Execute: func(c wf.ExecutionContext, in jobdb.JobData) (jobdb.JobData, error) {
					if inTask {
						return c.DoTask(invocation("wait"), func(context.Context) (jobdb.TaskData, error) { return in, nil })
					}
					bindings, err := c.AwaitGoals(info.GoalID)
					if err != nil {
						return nil, err
					}
					bound = bindings[0].SatisfiedByJobID
					return jobdb.NewTaskDataOrPanic(bound), nil
				}}
				key := submitExecutionTest(t, rt, consumer)
				run := func() wf.JobRunOutcome {
					runnable, err := wf.GetJobForRun(ctx, rt, wf.GetJobForRunRequest{JobKey: key, JobWorker: consumer, TaskWorkers: []wf.TaskWorker{task}, WorkerID: "worker", LeaseDuration: time.Minute})
					require.NoError(t, err)
					out, err := runnable.Run(nil)
					require.NoError(t, err)
					return out
				}
				require.Equal(t, wf.JobRunSuspended, run().Status)
				failedProducer := producer
				failedProducer.Execute = func(wf.ExecutionContext, jobdb.JobData) (jobdb.JobData, error) {
					return nil, fmt.Errorf("ordinary attempt failed")
				}
				failedOutcome, err := runExecutionTest(t, rt, first, failedProducer)
				require.NoError(t, err)
				require.Equal(t, wf.JobRunFailed, failedOutcome.Status)
				replacementHandle, err := rt.SubmitRestartJob(ctx, jobdb.SubmitRestartJobRequest{RequestID: "goal-recovery", Job: jobdb.SubmitRestartJob{PriorJobKey: first, Cell: "test", ShareGoal: true}})
				require.NoError(t, err)
				replacement := replacementHandle.JobKey
				require.Equal(t, info.GoalID, replacementHandle.GoalID)
				out, err := runExecutionTest(t, rt, replacement, producer)
				require.NoError(t, err)
				require.Equal(t, wf.JobRunCompleted, out.Status)
				require.Equal(t, wf.JobRunCompleted, run().Status)
				require.Equal(t, replacement.JobId, bound)
				before := executionRecords(t, rt, key)
				count := calls.Load()
				replay, err := replayExecutionTest(t, rt, key, consumer, task)
				require.NoError(t, err)
				require.Equal(t, jobdb.NewTaskDataOrPanic(replacement.JobId).GetDataOrPanic(), replay.GetDataOrPanic())
				require.Equal(t, count, calls.Load())
				require.Equal(t, before, executionRecords(t, rt, key))
			})
		}
	}
}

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
			require.Equal(t, waitForA.Target, blocked.BlockingWait.Dependencies[0].Target)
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

func TestExecutionGoalFailureAdmissionAndReplay(t *testing.T) {
	for _, backend := range []string{"toy", "sqlite", "remote"} {
		for _, submission := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/submission=%v", backend, submission), func(t *testing.T) {
				ctx := celltest.Context(context.Background())
				rt := alternateRuntime(t, backend)
				a, err := celltest.Submit(rt, ctx, jobdb.SubmitJobRequest{Job: jobdb.SubmitJob{Cell: "test", CellRepo: "example.test/test", TenantId: "tenant", JobType: "producer", Data: jobdb.NewTaskDataOrPanic(nil)}})
				require.NoError(t, err)
				goal := jobdb.GoalKey{TenantId: "tenant", GoalID: a.GoalID}
				var calls atomic.Int32
				consumer := wf.ExecutionWorker{JobType: "consumer", Execute: func(c wf.ExecutionContext, in jobdb.JobData) (jobdb.JobData, error) {
					calls.Add(1)
					_, err := c.AwaitGoals(goal.GoalID)
					return nil, err
				}}
				request := jobdb.SubmitJobRequest{Job: jobdb.SubmitJob{Cell: "test", CellRepo: "example.test/test", TenantId: "tenant", JobType: "consumer", Data: jobdb.NewTaskDataOrPanic(nil), RunPolicy: jobdb.RunPolicy{Retry: jobdb.RetryPolicy{MaximumAttempts: 3}}}}
				if submission {
					request.Job.Dependencies = []jobdb.Dependency{{Target: jobdb.DependencyTarget{GoalID: goal.GoalID}, Condition: jobdb.JobPrereqSuccess}}
				}
				h, err := celltest.Submit(rt, ctx, request)
				require.NoError(t, err)
				if !submission {
					out, err := runExecutionTest(t, rt, h.JobKey, consumer)
					require.NoError(t, err)
					require.Equal(t, wf.JobRunSuspended, out.Status)
				}
				failed, err := rt.FailGoal(ctx, jobdb.FailGoalRequest{GoalKey: goal, Message: "human explanation"})
				require.NoError(t, err)
				out, err := runExecutionTest(t, rt, h.JobKey, consumer)
				require.NoError(t, err)
				require.Equal(t, wf.JobRunFailed, out.Status)
				if submission {
					require.Zero(t, calls.Load())
				}
				_, err = replayExecutionTest(t, rt, h.JobKey, consumer)
				require.ErrorIs(t, err, jobdb.ErrGoalFailed)
				var typed *jobdb.GoalFailedError
				require.True(t, errors.As(err, &typed))
				require.Equal(t, *failed.Failure, typed.Failure)
				job, err := rt.GetJob(ctx, h.JobKey)
				require.NoError(t, err)
				_, err = job.Data.GetData()
				require.ErrorIs(t, err, jobdb.ErrGoalFailed)
				own, err := rt.GetGoal(ctx, jobdb.GoalKey{TenantId: "tenant", GoalID: h.GoalID})
				require.NoError(t, err)
				require.Equal(t, jobdb.GoalOpen, own.State)
			})
		}
	}
}

func TestExecutionRestartGoalAdmission(t *testing.T) {
	for _, backend := range []string{"toy", "sqlite", "remote"} {
		t.Run(backend, func(t *testing.T) {
			ctx := celltest.Context(context.Background())
			rt := alternateRuntime(t, backend)
			var calls atomic.Int32
			task := executionTestTask{"echo", func(_ wf.TaskContext, in jobdb.TaskData) (jobdb.TaskData, error) { return in, nil }}
			worker := wf.ExecutionWorker{JobType: "restart-goal", Execute: func(c wf.ExecutionContext, in jobdb.JobData) (jobdb.JobData, error) {
				return c.DoScope("target", wf.ScopeOptions{OnRestart: func(json.RawMessage) error { return nil }}, func(c wf.ExecutionContext) (jobdb.JobData, error) {
					calls.Add(1)
					return c.DoTask(invocation("checkpoint"), func(context.Context) (jobdb.TaskData, error) { return in, nil })
				})
			}}
			source := submitExecutionTest(t, rt, worker)
			out, err := runExecutionTest(t, rt, source, worker, task)
			require.NoError(t, err)
			require.Equal(t, wf.JobRunCompleted, out.Status)
			var target string
			for _, record := range executionRecords(t, rt, source) {
				if record.Kind == "scope" && strings.Contains(record.ID, `"target"`) {
					target = record.ID
				}
			}
			require.NotEmpty(t, target)
			upstream, err := celltest.Submit(rt, ctx, jobdb.SubmitJobRequest{Job: jobdb.SubmitJob{Cell: "test", CellRepo: "example.test/test", TenantId: "tenant", JobType: "upstream", Data: jobdb.NewTaskDataOrPanic(nil)}})
			require.NoError(t, err)
			restart, err := rt.SubmitRestartJob(ctx, jobdb.SubmitRestartJobRequest{Job: jobdb.SubmitRestartJob{Cell: "test", PriorJobKey: source, ExecutionRestart: &jobdb.ExecutionRestart{ScopeID: target}, Dependencies: []jobdb.Dependency{{Target: jobdb.DependencyTarget{GoalID: upstream.GoalID}, Condition: jobdb.JobPrereqSuccess}}}})
			require.NoError(t, err)
			_, err = rt.FailGoal(ctx, jobdb.FailGoalRequest{GoalKey: jobdb.GoalKey{TenantId: "tenant", GoalID: upstream.GoalID}, Message: "new dependency failed"})
			require.NoError(t, err)
			out, err = runExecutionTest(t, rt, restart.JobKey, worker, task)
			require.NoError(t, err)
			require.Equal(t, wf.JobRunFailed, out.Status)
			require.EqualValues(t, 1, calls.Load())
			_, err = replayExecutionTest(t, rt, restart.JobKey, worker, task)
			require.ErrorIs(t, err, jobdb.ErrGoalFailed)
		})
	}
}
