package sqlite

import (
	"context"
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/celltest"
	"github.com/colony-2/jobdb/pkg/jobdb/internal/waitstate"
	"github.com/stretchr/testify/require"
)

func TestExactDependencyDiscoveryRetainedFiltersBeforePagination(t *testing.T) {
	ctx := celltest.Context(context.Background())
	runtime, err := NewFromConfig(ctx, Config{Projects: celltest.UnrestrictedProjects{}, DBPath: filepath.Join(t.TempDir(), "discovery.db")})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, runtime.Close(ctx)) })
	submit := func(tenant, cell, id string) jobdb.JobHandle {
		t.Helper()
		handle, err := celltest.Submit(runtime, ctx, jobdb.SubmitJobRequest{Job: jobdb.SubmitJob{TenantId: tenant, JobID: id, Cell: cell, CellRepo: "example.test/" + cell, JobType: "work", Data: jobdb.NewTaskDataOrPanic(nil)}})
		require.NoError(t, err)
		return handle
	}
	producer := submit("tenant", "work", "producer")
	target := jobdb.DependencyTarget{JobID: producer.JobKey.JobId}
	store := goalStore{ctx, runtime.db}
	past := time.Now().UTC().Add(-time.Hour)
	wait := func(id, waitID string, deadline *time.Time) jobdb.DependencyWaitKey {
		t.Helper()
		consumer := submit("tenant", "work", id)
		key := jobdb.DependencyWaitKey{JobKey: consumer.JobKey, WaitID: waitID}
		require.NoError(t, store.SaveWait(waitstate.Record{JobKey: key.JobKey, WaitID: key.WaitID, State: jobdb.DependencyPending, Deadline: deadline,
			Dependencies: []waitstate.Resolution{{Target: target, Condition: jobdb.JobPrereqSuccess, State: jobdb.DependencyPending}}}))
		return key
	}
	expired := wait("a-expired", "expired", &past)
	_ = wait("b-denied", "pending", nil)
	first := wait("c-visible", "visible", nil)
	second := wait("d-visible", "visible", nil)
	readCtx := jobdb.WithJobReadAuthorizer(ctx, func(_ context.Context, key jobdb.JobKey) error {
		if key.JobId == "b-denied" {
			return jobdb.ErrCellForbidden
		}
		return nil
	})
	before := compatibilitySnapshot(t, runtime.db)
	request := jobdb.ListDependencyWaitsRequest{TenantId: "tenant", Target: &target, PageSize: 1}
	page, err := runtime.ListDependencyWaits(readCtx, request)
	require.NoError(t, err)
	require.Len(t, page.Waits, 1)
	require.Equal(t, first.JobKey, page.Waits[0].JobKey)
	require.NotEmpty(t, page.NextPageToken)
	request.PageToken = page.NextPageToken
	page, err = runtime.ListDependencyWaits(readCtx, request)
	require.NoError(t, err)
	require.Len(t, page.Waits, 1)
	require.Equal(t, second.JobKey, page.Waits[0].JobKey)
	require.Empty(t, page.NextPageToken)
	history, err := runtime.ListDependencyWaits(ctx, jobdb.ListDependencyWaitsRequest{TenantId: "tenant", ConsumerJobID: expired.JobKey.JobId, States: []jobdb.DependencyState{jobdb.DependencyTimedOut}})
	require.NoError(t, err)
	require.Len(t, history.Waits, 1)
	require.Equal(t, expired.WaitID, history.Waits[0].WaitID)
	require.Equal(t, jobdb.DependencyTimedOut, history.Waits[0].State)
	require.Equal(t, before, compatibilitySnapshot(t, runtime.db))
	plan := storedQuery(t, runtime.db, `EXPLAIN QUERY PLAN SELECT w.payload FROM jobdb_dependency_targets t JOIN jobdb_dependency_waits w USING(tenant_id,job_id,wait_id) WHERE t.tenant_id='tenant' AND t.target_kind='job' AND t.target_id='producer' ORDER BY t.job_id,t.wait_id LIMIT 2`)
	require.Contains(t, strings.Join(plan, "\n"), "jobdb_dependency_targets_discovery_idx")

	otherCell := submit("tenant", "other-work", "other-cell")
	otherTenant := submit("other", "work", "other-tenant")
	archivedAt := time.Now().UTC().Add(-time.Minute)
	for _, row := range []struct {
		handle jobdb.JobHandle
		id     string
		hidden bool
		at     time.Time
	}{
		{producer, "retained-visible", false, archivedAt},
		{producer, "retained-hidden", true, archivedAt},
		{producer, "retained-old", false, archivedAt.Add(-time.Hour)},
		{otherCell, "retained-other-cell", false, archivedAt},
		{otherTenant, "retained-other-tenant", false, archivedAt},
	} {
		legacyID := "historical-" + row.id
		failure := jobdb.GoalFailure{Code: "goal_failed", GoalID: legacyID, Message: row.id, FailedAt: row.at, TerminalJobIDs: []string{}, NonTerminalJobIDs: []string{}}
		payload, err := json.Marshal(failure)
		require.NoError(t, err)
		var hiddenAt any
		if row.hidden {
			hiddenAt = row.at.UnixNano()
		}
		_, err = runtime.db.Exec(`INSERT INTO jobdb_jobs(tenant_id,job_id,goal_id,cell_id,cell_name,cell_repo,job_type,route_job_type,initial_payload_digest,created_at_ns,updated_at_ns,available_at_ns,archived_at_ns,completion_status,completion_detail,record_kind,goal_failure,hidden_at_ns) VALUES(?,?,?,?,?,?,?,'','',?,?,?,?,'failed',?,?,?,?)`, row.handle.JobKey.TenantId, row.id, legacyID, row.handle.CellID, row.handle.Cell, row.handle.CellRepo, jobdb.GoalFailureJobType, row.at.UnixNano(), row.at.UnixNano(), row.at.UnixNano(), row.at.UnixNano(), row.id, jobdb.JobRecordGoalFailure, payload, hiddenAt)
		require.NoError(t, err)
	}
	for _, includeHidden := range []bool{false, true} {
		request := jobdb.ListJobsRequest{TenantIds: []string{"tenant"}, CellNames: []string{"work"}, JobTypes: []string{jobdb.GoalFailureJobType}, Stores: []jobdb.JobStore{jobdb.JobStoreArchived}, Statuses: []jobdb.JobStatus{jobdb.JobStatusCompleted}, CreatedAfter: &archivedAt, CreatedBefore: &archivedAt, IncludeHidden: includeHidden, PageSize: 1}
		want := []string{"retained-visible"}
		if includeHidden {
			want = append(want, "retained-hidden")
		}
		var got []string
		for range want {
			page, err := runtime.ListJobs(ctx, request)
			require.NoError(t, err)
			require.Len(t, page.Jobs, 1)
			row := page.Jobs[0]
			require.Equal(t, "work", row.Cell)
			require.Equal(t, "tenant", row.JobKey.TenantId)
			require.Equal(t, jobdb.JobRecordGoalFailure, row.RecordKind)
			require.NotNil(t, row.ArchivedAt)
			require.NotNil(t, row.TerminalFailure)
			require.Equal(t, row.JobKey.JobId, row.TerminalFailure.Message)
			got = append(got, row.JobKey.JobId)
			request.PageToken = page.NextPageToken
		}
		require.Empty(t, request.PageToken)
		require.ElementsMatch(t, want, got)
	}
}
