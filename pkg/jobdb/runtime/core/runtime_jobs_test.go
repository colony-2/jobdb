package runtimecore_test

import "github.com/colony-2/jobdb/pkg/jobdb/celltest"

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/configuration"
	runtimecore "github.com/colony-2/jobdb/pkg/jobdb/runtime/core"
	"github.com/stretchr/testify/require"
)

// Any chapter or artifact operation panics: listing must use scheduler data only.
type noSummaryHistory struct{ runtimecore.ChapterProvider }

func TestCompletionSummaryUsesOnlyScheduler(t *testing.T) {
	for _, status := range []string{"", "success", "failed_app", "failed_system", "failed_timeout", "cancelled", "future_category"} {
		t.Run(status, func(t *testing.T) {
			row := runtimecore.StoredJob{JobKey: jobdb.JobKey{TenantId: "tenant", JobId: "job"}, JobType: "job", RouteJobType: "job", WorkKind: runtimecore.WorkKindJob, Status: jobdb.JobStatusCompleted}
			detail := ""
			if status != "" {
				if status != "success" {
					detail = " \texact persisted detail 雪\n "
				}
				row.Completion = &runtimecore.CompletionSnapshot{Status: status, Detail: detail}
			} else {
				// A cancellation request is not evidence of terminal completion.
				row.CancelRequested = true
			}
			rt, err := runtimecore.NewRuntime(runtimecore.Config{Projects: celltest.UnrestrictedProjects{}, Configurations: &configuration.MemoryStore{Projects: celltest.UnrestrictedProjects{}}, Scheduler: listTestScheduler{rows: []runtimecore.StoredJob{row}}, Chapters: noSummaryHistory{}, Schemas: readTestSchemas{}})
			require.NoError(t, err)
			listed, err := rt.ListJobs(context.Background(), jobdb.ListJobsRequest{TenantIds: []string{"tenant"}})
			require.NoError(t, err)
			require.Len(t, listed.Jobs, 1)
			require.Equal(t, status, listed.Jobs[0].CompletionStatus)
			require.Equal(t, detail, listed.Jobs[0].CompletionDetail)
			require.Equal(t, row.Status, listed.Jobs[0].Status)
		})
	}
}

type listTestScheduler struct {
	runtimecore.Scheduler
	rows    []runtimecore.StoredJob
	inspect func(runtimecore.ListJobsRequest)
}

type restartSourceScheduler struct {
	listTestScheduler
	byKey map[jobdb.JobKey]runtimecore.StoredJob
}

func (scheduler restartSourceScheduler) GetJob(_ context.Context, key jobdb.JobKey) (runtimecore.StoredJob, error) {
	if row, ok := scheduler.byKey[key]; ok {
		return row, nil
	}
	return runtimecore.StoredJob{}, jobdb.ErrJobNotFound
}

func TestRestartSourceDetailOnlyAndAuthorized(t *testing.T) {
	prior := jobdb.JobKey{TenantId: "tenant", JobId: "prior"}
	dest := jobdb.JobKey{TenantId: "tenant", JobId: "destination"}
	row := runtimecore.StoredJob{JobKey: dest, JobType: "work", RouteJobType: "work", WorkKind: runtimecore.WorkKindJob, ParentJobID: "lease-parent", RestartSource: &prior}
	rows := map[jobdb.JobKey]runtimecore.StoredJob{dest: row, prior: {JobKey: prior}}
	projects := celltest.UnrestrictedProjects{}
	runtime, err := runtimecore.NewRuntime(runtimecore.Config{Projects: projects, Configurations: &configuration.MemoryStore{Projects: projects}, Scheduler: restartSourceScheduler{listTestScheduler{rows: []runtimecore.StoredJob{row}}, rows}, Chapters: noSummaryHistory{}, Schemas: readTestSchemas{}})
	require.NoError(t, err)
	for _, denied := range []string{"", prior.JobId, dest.JobId} {
		ctx := jobdb.WithJobReadAuthorizer(context.Background(), func(_ context.Context, key jobdb.JobKey) error {
			if key.JobId == denied {
				return jobdb.ErrCellForbidden
			}
			return nil
		})
		detail, err := runtime.GetJob(ctx, dest)
		require.NoError(t, err)
		if denied == "" {
			require.Equal(t, &prior, detail.RestartSource)
			listed, err := runtime.ListJobs(ctx, jobdb.ListJobsRequest{TenantIds: []string{dest.TenantId}})
			require.NoError(t, err)
			raw, err := json.Marshal(listed)
			require.NoError(t, err)
			require.NotContains(t, string(raw), "restartSource")
			continue
		}
		require.Nil(t, detail.RestartSource)
	}
	delete(rows, prior)
	detail, err := runtime.GetJob(celltest.Context(context.Background()), dest)
	require.NoError(t, err)
	require.Nil(t, detail.RestartSource)
}

func (s listTestScheduler) ListJobs(_ context.Context, req runtimecore.ListJobsRequest) (runtimecore.ListJobsResponse, error) {
	if s.inspect != nil {
		s.inspect(req)
	}
	return runtimecore.ListJobsResponse{Jobs: s.rows}, nil
}

func TestRuntimeListJobsPassesAvailabilityToScheduler(t *testing.T) {
	now := time.Date(2026, 10, 16, 1, 0, 0, 0, time.UTC)
	routes := []jobdb.Route{{JobType: "recipe"}, {JobType: "recipe", TaskType: "fallback"}}
	calls := 0
	rt, err := runtimecore.NewRuntime(runtimecore.Config{Projects: celltest.UnrestrictedProjects{}, Configurations: &configuration.MemoryStore{Projects: celltest.UnrestrictedProjects{}}, Chapters: noSummaryHistory{}, Schemas: readTestSchemas{},
		Now: func() time.Time { return now },
		Scheduler: listTestScheduler{inspect: func(req runtimecore.ListJobsRequest) {
			calls++
			require.Equal(t, routes, req.AvailableRoutes)
			require.Equal(t, now, req.Now)
			require.Equal(t, 1, req.PageSize)
			require.Equal(t, "cursor", req.PageToken)
			require.Equal(t, []jobdb.JobTaskFilter{{JobType: "recipe", TaskType: "input"}}, req.JobTasks)
			// The port owns filtering before pagination; give it an independent slice.
			req.AvailableRoutes[0].JobType = "changed"
		}},
	})
	require.NoError(t, err)
	_, err = rt.ListJobs(context.Background(), jobdb.ListJobsRequest{
		TenantIds: []string{"tenant"}, AvailableRoutes: routes,
		JobTasks: []jobdb.JobTaskFilter{{JobType: "recipe", TaskType: "input"}}, PageSize: 1, PageToken: "cursor",
	})
	require.NoError(t, err)
	require.Equal(t, "recipe", routes[0].JobType)
	_, err = rt.ListJobs(context.Background(), jobdb.ListJobsRequest{TenantIds: []string{"tenant"}, AvailableRoutes: []jobdb.Route{{}}})
	require.Error(t, err)
	require.Equal(t, 1, calls, "invalid routes must not reach the scheduler")
}

func TestRuntimeListJobsKeepsArchivedStoredState(t *testing.T) {
	created := time.Now().UTC().Truncate(time.Microsecond)
	archived := created.Add(time.Minute)
	expiry := archived.Add(time.Hour)
	row := runtimecore.StoredJob{
		JobKey: jobdb.JobKey{TenantId: "tenant", JobId: "job"},
		Store:  jobdb.JobStoreArchived, Status: jobdb.JobStatusCompleted,
		JobType: "collect", RouteJobType: "collect", WorkKind: runtimecore.WorkKindTask,
		TaskWork: &runtimecore.TaskWork{TaskType: "download", ResumeJobType: "collect",
			InputOrdinal: 2, OutputOrdinal: 3, InputHash: "sha256:input"},
		RunPolicy:     jobdb.RunPolicy{Retry: jobdb.RetryPolicy{MaximumAttempts: 4}},
		ClientPayload: json.RawMessage(`{}`), ClientPayloadRevision: 1,
		AppMetadata: json.RawMessage(`{"source":"api"}`), SchemaHash: "schema-hash",
		ParentJobID: "parent", WaitForJobIDs: []string{"prereq"},
		AvailableAt: created, ExpiresAt: &expiry, CreatedAt: created,
		ArchivedAt: &archived, CancelRequested: false,
	}
	runtime, err := runtimecore.NewRuntime(runtimecore.Config{Projects: celltest.UnrestrictedProjects{}, Configurations: &configuration.MemoryStore{Projects: celltest.UnrestrictedProjects{}},
		Scheduler: listTestScheduler{rows: []runtimecore.StoredJob{row}},
		Chapters:  readTestChapters{}, Schemas: readTestSchemas{},
	})
	if err != nil {
		t.Fatal(err)
	}
	result, err := runtime.ListJobs(context.Background(), jobdb.ListJobsRequest{TenantIds: []string{"tenant"}})
	if err != nil || len(result.Jobs) != 1 {
		t.Fatalf("list jobs = %+v, %v", result, err)
	}
	got := result.Jobs[0]
	if got.Status != jobdb.JobStatusCompleted || got.JobType != "collect" ||
		got.NextRoute == nil || *got.NextRoute != (jobdb.Route{JobType: "collect", TaskType: "download"}) ||
		got.ExecutionState.TaskWait == nil || string(got.ClientPayload) != string(row.ClientPayload) || string(got.Metadata) != `{"source":"api"}` ||
		got.SchemaHash != "schema-hash" || got.ParentJobID != "parent" ||
		got.ArchivedAt == nil || !got.ArchivedAt.Equal(archived) ||
		got.ExpiresAt == nil || !got.ExpiresAt.Equal(expiry) ||
		len(got.WaitFor) != 1 {
		t.Fatalf("archived task summary = %+v", got)
	}
	require.Equal(t, &jobdb.TaskWait{InputOrdinal: 2, OutputOrdinal: 3, InputHash: "sha256:input", ResumeJobType: "collect"}, got.ExecutionState.TaskWait)
	require.Equal(t, row.RunPolicy, got.ExecutionState.RunPolicy)
	require.Equal(t, row.WaitForJobIDs, got.WaitFor)
}

func TestRuntimeCompactListProjectsWaitIdentityOnly(t *testing.T) {
	deadline := time.Now().UTC().Add(time.Hour)
	row := runtimecore.StoredJob{
		JobKey: jobdb.JobKey{TenantId: "tenant", JobId: "job"}, JobType: "work", RouteJobType: "work", WorkKind: runtimecore.WorkKindJob,
		Status:              jobdb.JobStatusPendingJobs,
		BlockingWaitSummary: &jobdb.DependencyWaitSummary{WaitID: "wait", Deadline: &deadline},
		BlockingWait:        &jobdb.DependencyWaitInfo{WaitID: "wait"},
		ClientPayload:       json.RawMessage(`{"large":"payload"}`), RunPolicy: jobdb.RunPolicy{Retry: jobdb.RetryPolicy{MaximumAttempts: 3}},
		WaitForJobIDs: []string{"dependency"},
	}
	r, err := runtimecore.NewRuntime(runtimecore.Config{Projects: celltest.UnrestrictedProjects{}, Configurations: &configuration.MemoryStore{Projects: celltest.UnrestrictedProjects{}}, Scheduler: listTestScheduler{rows: []runtimecore.StoredJob{row}}, Chapters: noSummaryHistory{}, Schemas: readTestSchemas{}})
	require.NoError(t, err)
	page, err := r.ListJobs(context.Background(), jobdb.ListJobsRequest{TenantIds: []string{"tenant"}})
	require.NoError(t, err)
	require.Len(t, page.Jobs, 1)
	got := page.Jobs[0]
	require.Equal(t, row.BlockingWaitSummary, got.BlockingWaitSummary)
	require.Nil(t, got.BlockingWait)
	require.Equal(t, row.ClientPayload, got.ClientPayload)
	require.Equal(t, row.WaitForJobIDs, got.WaitFor)
	require.Equal(t, jobdb.ExecutionState{RunPolicy: row.RunPolicy}, got.ExecutionState)
}
