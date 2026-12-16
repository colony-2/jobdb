package runtimetest

import (
	"context"
	"testing"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/celltest"
	"github.com/colony-2/jobdb/pkg/jobdb/internal/workwait"
	"github.com/stretchr/testify/require"
)

const longPollPrompt = 250 * time.Millisecond

type readyWorkFixture struct {
	runtime jobdb.ConsumerRuntime
	ctx     context.Context
	tenant  string
}

var readyWorkRoute = jobdb.Route{JobType: "ready-work"}

func newReadyWorkFixture(t *testing.T, harness Harness) readyWorkFixture {
	t.Helper()
	fixture := buildFixture(t, harness)
	t.Cleanup(func() { fixture.Shutdown(t) })
	ctx, cancel := context.WithTimeout(celltest.Context(context.Background()), 10*time.Second)
	t.Cleanup(cancel)
	return readyWorkFixture{runtime: fixture.Runtime, ctx: ctx, tenant: fixture.WorkerTenantID}
}

func (fixture readyWorkFixture) submit(t *testing.T, id, cell string, route jobdb.Route, at *time.Time) jobdb.JobKey {
	t.Helper()
	handle, err := celltest.Submit(fixture.runtime, fixture.ctx, jobdb.SubmitJobRequest{Job: jobdb.SubmitJob{
		TenantId: fixture.tenant, JobID: id, JobType: route.JobType, Cell: cell, CellRepo: "example.test/" + cell,
		AvailableAt: at, Metadata: []byte(`{"team":"blue"}`), Data: NumberTaskData(1),
	}})
	require.NoError(t, err)
	return handle.JobKey
}

func (fixture readyWorkFixture) claim(t *testing.T, key jobdb.JobKey, route jobdb.Route) jobdb.ExecutionLease {
	t.Helper()
	lease, err := fixture.runtime.GetJobLease(fixture.ctx, jobdb.GetJobLeaseRequest{JobKey: key, WorkerID: "setup", Routes: []jobdb.Route{route}})
	require.NoError(t, err)
	require.NotNil(t, lease)
	return lease
}

func (fixture readyWorkFixture) request() jobdb.PollWorkRequest {
	return jobdb.PollWorkRequest{TenantId: fixture.tenant, WorkerID: "waiter", Routes: []jobdb.Route{readyWorkRoute}}
}

type waitResult[Result any] struct {
	value Result
	err   error
	at    time.Time
}

func startLongWait[Result any](t *testing.T, parent context.Context, options workwait.TestOptions, run func(context.Context) (Result, error)) (<-chan waitResult[Result], context.CancelFunc) {
	t.Helper()
	parked := make(chan struct{}, 1)
	options.Waiting = func() {
		select {
		case parked <- struct{}{}:
		default:
		}
	}
	ctx, cancel := context.WithCancel(workwait.WithTestOptions(parent, options))
	done := make(chan struct{})
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Error("long poll did not exit during cleanup")
		}
	})
	result := make(chan waitResult[Result], 1)
	go func() {
		defer close(done)
		value, err := run(ctx)
		result <- waitResult[Result]{value: value, err: err, at: time.Now()}
	}()
	select {
	case <-parked:
	case early := <-result:
		t.Fatalf("call returned before waiting: %+v", early)
	case <-time.After(2 * time.Second):
		t.Fatal("call did not reach the shared wait loop; use a native or core-composed runtime in this gate")
	}
	return result, cancel
}

func awaitLongWait[Result any](t *testing.T, result <-chan waitResult[Result], until time.Time) waitResult[Result] {
	t.Helper()
	timer := time.NewTimer(time.Until(until))
	defer timer.Stop()
	select {
	case got := <-result:
		require.False(t, got.at.After(until), "wait returned after bound")
		return got
	case <-timer.C:
		t.Fatal("long poll did not return within its bound")
		return waitResult[Result]{}
	}
}

func (fixture readyWorkFixture) poll(t *testing.T, req jobdb.PollWorkRequest, options workwait.TestOptions) (<-chan waitResult[[]jobdb.ExecutionLease], context.CancelFunc) {
	t.Helper()
	if req.LongPollUntil == nil {
		until := time.Now().Add(3 * time.Second)
		req.LongPollUntil = &until
	}
	return startLongWait(t, fixture.ctx, options, func(ctx context.Context) ([]jobdb.ExecutionLease, error) {
		return fixture.runtime.PollWork(ctx, req)
	})
}

func requireLongPollLease(t *testing.T, got waitResult[[]jobdb.ExecutionLease], key jobdb.JobKey) {
	t.Helper()
	require.NoError(t, got.err)
	require.Len(t, got.value, 1)
	require.Equal(t, key, got.value[0].Job().JobKey)
}

// RunLongPollConformance runs Phase A for in-process providers declaring
// Capabilities.LongPoll. The provider can leave timed transitions to safety
// rechecks. RunLongPollTimerConformance adds the optional Phase B guarantee.
func RunLongPollConformance(t *testing.T, harnesses ...Harness) {
	t.Helper()
	for _, harness := range harnesses {
		if !harness.Capabilities.LongPoll {
			continue
		}
		t.Run(harness.Name, func(t *testing.T) {
			t.Run("immediate-and-limit", func(t *testing.T) {
				fixture := newReadyWorkFixture(t, harness)
				req := fixture.request()
				past := time.Now().Add(-time.Second)
				for _, until := range []*time.Time{nil, &past} {
					req.LongPollUntil = until
					started := time.Now()
					leases, err := fixture.runtime.PollWork(fixture.ctx, req)
					require.NoError(t, err)
					require.Empty(t, leases)
					require.Less(t, time.Since(started), longPollPrompt)
				}
				for _, id := range []string{"one", "two", "three"} {
					fixture.submit(t, id, "test", readyWorkRoute, nil)
				}
				req.Limit = 2
				until := time.Now().Add(3 * time.Second)
				req.LongPollUntil = &until
				leases, err := fixture.runtime.PollWork(fixture.ctx, req)
				require.NoError(t, err)
				require.Len(t, leases, 2)
				require.NotEqual(t, leases[0].Job().JobKey, leases[1].Job().JobKey)
			})
			t.Run("deadline-and-server-cap", func(t *testing.T) {
				fixture := newReadyWorkFixture(t, harness)
				for _, serverCap := range []time.Duration{0, 120 * time.Millisecond} {
					started := time.Now()
					want := started.Add(160 * time.Millisecond)
					until := want
					if serverCap != 0 {
						until = started.Add(3 * time.Second)
						want = started.Add(serverCap)
					}
					req := fixture.request()
					req.LongPollUntil = &until
					result, _ := fixture.poll(t, req, workwait.TestOptions{MaxWait: serverCap, Safety: time.Minute})
					got := awaitLongWait(t, result, want.Add(longPollPrompt))
					require.NoError(t, got.err)
					require.Empty(t, got.value)
					require.False(t, got.at.Before(want))
				}
			})
			t.Run("cancellation", func(t *testing.T) {
				fixture := newReadyWorkFixture(t, harness)
				pending, cancel := fixture.poll(t, fixture.request(), workwait.TestOptions{Safety: time.Minute})
				cancel()
				got := awaitLongWait(t, pending, time.Now().Add(longPollPrompt))
				require.ErrorIs(t, got.err, context.Canceled)
				require.Empty(t, got.value)
				key := fixture.submit(t, "post-cancel", "test", readyWorkRoute, nil)
				fixture.claim(t, key, readyWorkRoute)
			})
			t.Run("submit-filters-and-competing-waiters", func(t *testing.T) {
				fixture := newReadyWorkFixture(t, harness)
				fixture.submit(t, "other-cell", "other", jobdb.Route{JobType: "other"}, nil)
				quiet := workwait.TestOptions{Safety: time.Minute, SkipTimes: true}
				wrongMeta := fixture.request()
				wrongMeta.MetadataEquals = []jobdb.MetadataPredicate{{Path: []string{"team"}, Values: []any{"red"}}}
				wrongCell := fixture.request()
				wrongCell.CellNames = []string{"other"}
				wrongRoute := fixture.request()
				wrongRoute.Routes = []jobdb.Route{{JobType: "no-match"}}
				for _, req := range []jobdb.PollWorkRequest{wrongMeta, wrongCell, wrongRoute} {
					result, cancel := fixture.poll(t, req, quiet)
					defer func() {
						cancel()
						got := awaitLongWait(t, result, time.Now().Add(longPollPrompt))
						require.ErrorIs(t, got.err, context.Canceled)
						require.Empty(t, got.value)
					}()
				}
				first, cancelFirst := fixture.poll(t, fixture.request(), quiet)
				secondReq := fixture.request()
				secondReq.WorkerID = "competitor"
				second, cancelSecond := fixture.poll(t, secondReq, quiet)
				key := fixture.submit(t, "winner", "test", readyWorkRoute, nil)
				select {
				case got := <-first:
					requireLongPollLease(t, got, key)
					cancelSecond()
					require.ErrorIs(t, awaitLongWait(t, second, time.Now().Add(longPollPrompt)).err, context.Canceled)
				case got := <-second:
					requireLongPollLease(t, got, key)
					cancelFirst()
					require.ErrorIs(t, awaitLongWait(t, first, time.Now().Add(longPollPrompt)).err, context.Canceled)
				case <-time.After(longPollPrompt):
					t.Fatal("no matching waiter woke promptly after submit")
				}
			})
			t.Run("dependency-settlement", func(t *testing.T) {
				fixture := newReadyWorkFixture(t, harness)
				dependencyRoute := jobdb.Route{JobType: "dependency"}
				dependency := fixture.submit(t, "dep", "test", dependencyRoute, nil)
				dependent := fixture.submit(t, "dependent", "test", readyWorkRoute, nil)
				require.NoError(t, fixture.claim(t, dependent, readyWorkRoute).Reschedule(fixture.ctx, jobdb.RescheduleExecutionRequest{
					NextRoute: readyWorkRoute, DependencyWait: exactLongPollWait(dependency, nil),
				}))
				lease := fixture.claim(t, dependency, dependencyRoute)
				pending, _ := fixture.poll(t, fixture.request(), workwait.TestOptions{Safety: time.Minute, SkipTimes: true})
				completeLeaseForTest(t, fixture.ctx, lease, 1)
				requireLongPollLease(t, awaitLongWait(t, pending, time.Now().Add(longPollPrompt)), dependent)
			})
			t.Run("advisory-listing", func(t *testing.T) { runLongPollListing(t, harness) })
			t.Run("dropped-hint-recovery", func(t *testing.T) {
				fixture := newReadyWorkFixture(t, harness)
				pending, _ := fixture.poll(t, fixture.request(), workwait.TestOptions{Safety: 500 * time.Millisecond, DropHints: true, SkipTimes: true})
				key := fixture.submit(t, "lost-hint", "test", readyWorkRoute, nil)
				requireLongPollLease(t, awaitLongWait(t, pending, time.Now().Add(time.Second)), key)
			})
			runTimedLongPollCases(t, harness, false)
		})
	}
}

func exactLongPollWait(dependency jobdb.JobKey, deadline *time.Time) *jobdb.DependencyWait {
	return &jobdb.DependencyWait{WaitID: "ready-wait", Deadline: deadline, Dependencies: []jobdb.Dependency{
		{Target: jobdb.DependencyTarget{JobID: dependency.JobId}, Condition: jobdb.JobPrereqComplete},
	}}
}

func runLongPollListing(t *testing.T, harness Harness) {
	fixture := newReadyWorkFixture(t, harness)
	until := time.Now().Add(3 * time.Second)
	req := jobdb.ListJobsRequest{TenantIds: []string{fixture.tenant}, LongPollUntil: &until, PageSize: 1}
	_, err := fixture.runtime.ListJobs(fixture.ctx, req)
	require.Error(t, err)
	req.AvailableRoutes = []jobdb.Route{readyWorkRoute}
	req.PageToken = "not-a-first-page"
	_, err = fixture.runtime.ListJobs(fixture.ctx, req)
	require.Error(t, err)
	req.PageToken = ""
	list := func(ctx context.Context) (jobdb.ListJobsResponse, error) { return fixture.runtime.ListJobs(ctx, req) }
	quiet := workwait.TestOptions{Safety: time.Minute, SkipTimes: true}
	pending, _ := startLongWait(t, fixture.ctx, quiet, list)
	key := fixture.submit(t, "advisory", "test", readyWorkRoute, nil)
	got := awaitLongWait(t, pending, time.Now().Add(longPollPrompt))
	require.NoError(t, got.err)
	require.Len(t, got.value.Jobs, 1)
	require.Equal(t, key, got.value.Jobs[0].JobKey)
	require.Nil(t, got.value.Jobs[0].LeaseExpiresAt)
	fixture.claim(t, key, readyWorkRoute)
	until = time.Now().Add(120 * time.Millisecond)
	pending, _ = startLongWait(t, fixture.ctx, quiet, list)
	got = awaitLongWait(t, pending, until.Add(longPollPrompt))
	require.NoError(t, got.err)
	require.Empty(t, got.value.Jobs)
	require.Empty(t, got.value.NextPageToken)
	require.False(t, got.at.Before(until))
	fixture.submit(t, "page-one", "test", readyWorkRoute, nil)
	fixture.submit(t, "page-two", "test", readyWorkRoute, nil)
	until = time.Now().Add(time.Second)
	first, err := list(fixture.ctx)
	require.NoError(t, err)
	require.Len(t, first.Jobs, 1)
	require.NotEmpty(t, first.NextPageToken)
	req.LongPollUntil = nil
	req.PageToken = first.NextPageToken
	second, err := list(fixture.ctx)
	require.NoError(t, err)
	require.Len(t, second.Jobs, 1)
	require.NotEqual(t, first.Jobs[0].JobKey, second.Jobs[0].JobKey)
	require.Empty(t, second.NextPageToken)
}

// RunLongPollTimerConformance runs Phase B. It requires timely acquisition at
// preexisting timed transitions. No hints or safety rechecks can satisfy it.
func RunLongPollTimerConformance(t *testing.T, harnesses ...Harness) {
	t.Helper()
	for _, harness := range harnesses {
		if harness.Capabilities.LongPoll {
			t.Run(harness.Name, func(t *testing.T) { runTimedLongPollCases(t, harness, true) })
		}
	}
}

func runTimedLongPollCases(t *testing.T, harness Harness, timers bool) {
	for _, mode := range []string{"delayed-availability", "wait-deadline", "due-alternate"} {
		t.Run(mode, func(t *testing.T) {
			fixture := newReadyWorkFixture(t, harness)
			const delay = 500 * time.Millisecond
			var key jobdb.JobKey
			var earliest, latest time.Time
			switch mode {
			case "delayed-availability":
				earliest = time.Now().Add(delay)
				latest = earliest
				key = fixture.submit(t, "delayed", "test", readyWorkRoute, &earliest)
			case "wait-deadline":
				dependency := fixture.submit(t, "unsettled", "test", jobdb.Route{JobType: "dependency"}, nil)
				key = fixture.submit(t, "deadline", "test", readyWorkRoute, nil)
				lease := fixture.claim(t, key, readyWorkRoute)
				earliest = time.Now().Add(delay)
				latest = earliest
				require.NoError(t, lease.Reschedule(fixture.ctx, jobdb.RescheduleExecutionRequest{
					NextRoute: readyWorkRoute, DependencyWait: exactLongPollWait(dependency, &earliest),
				}))
			case "due-alternate":
				key = fixture.submit(t, "alternate", "test", readyWorkRoute, nil)
				lease := fixture.claim(t, key, readyWorkRoute)
				alternateAfter := delay
				earliest = time.Now().Add(delay)
				require.NoError(t, lease.Reschedule(fixture.ctx, jobdb.RescheduleExecutionRequest{
					NextRoute:      jobdb.Route{JobType: readyWorkRoute.JobType, TaskType: "input"},
					TaskWait:       &jobdb.TaskWait{InputOrdinal: 0, OutputOrdinal: 1, InputHash: "input", ResumeJobType: readyWorkRoute.JobType},
					AlternateRoute: &readyWorkRoute, AlternateAfter: &alternateAfter,
				}))
				latest = time.Now().Add(delay)
			}
			options := workwait.TestOptions{DropHints: true, SkipTimes: !timers, Safety: 650 * time.Millisecond}
			bound := 1500 * time.Millisecond
			if timers {
				options.Safety = time.Minute
				bound = longPollPrompt
			}
			pending, _ := fixture.poll(t, fixture.request(), options)
			require.True(t, time.Now().Before(earliest), "test must park before the timed transition")
			got := awaitLongWait(t, pending, latest.Add(bound))
			requireLongPollLease(t, got, key)
			require.False(t, got.at.Before(earliest), "acquired before becoming eligible")
		})
	}
}
