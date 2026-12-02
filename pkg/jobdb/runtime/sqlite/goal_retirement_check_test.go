package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/celltest"
	"github.com/colony-2/jobdb/pkg/jobdb/internal/waitstate"
	"github.com/stretchr/testify/require"
)

func TestRetirementPreflightLegacyFormats(t *testing.T) {
	for _, version := range []int{11, 12} {
		t.Run(fmt.Sprint(version), func(t *testing.T) {
			path, database := migrationFixture(t, version, true, true, true)
			before := compatibilitySnapshot(t, database)
			report, err := checkMigrationPath(nil, path, inspectRetirementInput)
			require.ErrorIs(t, err, ErrGoalMigrationBlocked)
			require.True(t, hasMigrationIssue(report, "unresolved_goal_wait"), "%+v", report.Issues)
			require.True(t, hasMigrationIssue(report, "unfinished_preparation"), "%+v", report.Issues)
			require.NotEmpty(t, report.DroppedMemberships)
			require.Equal(t, before, compatibilitySnapshot(t, database))
		})
	}
}

func TestRetirementPreflightPendingExactAndGoalWork(t *testing.T) {
	for _, version := range []int{13, 14, 15} {
		t.Run(fmt.Sprint(version), func(t *testing.T) {
			ctx := context.Background()
			path := filepath.Join(t.TempDir(), "retirement.db")
			database, err := sql.Open(sqliteDriverName, path)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, database.Close()) })
			fixture, err := os.ReadFile("testdata/retirement-format-15-restarts.sql")
			require.NoError(t, err)
			_, err = database.Exec(string(fixture))
			require.NoError(t, err)
			if version < 15 {
				_, err := database.Exec(leaseUpdateSchemaDrop)
				require.NoError(t, err)
				if version == 13 {
					_, err := database.Exec(`DROP TRIGGER jobdb_resource_cleanup; DROP TABLE jobdb_resource_receipts; DROP TABLE jobdb_resource_sequences;
						ALTER TABLE jobdb_jobs DROP COLUMN resource_resume; ALTER TABLE jobdb_jobs DROP COLUMN resource_not_before_ns; ALTER TABLE jobdb_jobs DROP COLUMN crash_budget_remaining`)
					require.NoError(t, err)
				}
				_, err = database.Exec(fmt.Sprintf("PRAGMA user_version=%d", version))
				require.NoError(t, err)
			}
			store := retainedQueryStore(ctx, database)
			pending := func(consumer string, target jobdb.DependencyTarget) {
				t.Helper()
				require.NoError(t, store.SaveWait(waitstate.Record{
					JobKey: jobdb.JobKey{TenantId: "tenant", JobId: consumer}, WaitID: "pending", State: jobdb.DependencyPending,
					Dependencies: []waitstate.Resolution{{Target: target, Condition: jobdb.JobPrereqSuccess, State: jobdb.DependencyPending}},
				}))
			}
			pending("b", jobdb.DependencyTarget{JobID: "a"})
			exactOnly := compatibilitySnapshot(t, database)
			allowed, err := CheckGoalRetirement(ctx, path)
			require.NoError(t, err, "%+v", allowed.Issues)
			require.Equal(t, exactOnly, compatibilitySnapshot(t, database))
			var goalID string
			require.NoError(t, database.QueryRow(`SELECT goal_id FROM jobdb_jobs WHERE tenant_id='tenant' AND job_id='a'`).Scan(&goalID))
			pending("c", jobdb.DependencyTarget{GoalID: goalID})
			before := compatibilitySnapshot(t, database)
			report, err := checkMigrationPath(ctx, path, inspectRetirementInput)
			require.ErrorIs(t, err, ErrGoalMigrationBlocked)
			require.Equal(t, version, report.SourceFormat)
			require.Len(t, report.Issues, 1, "%+v", report.Issues)
			require.Equal(t, "unresolved_goal_wait", report.Issues[0].Code)
			require.Equal(t, "c", report.Issues[0].JobID)
			require.Equal(t, before, compatibilitySnapshot(t, database))
		})
	}
}

func TestRetirementPreflightAdditiveSchema(t *testing.T) {
	path, database := migrationFixture(t, 12, true, false, false)
	_, err := MigrateGoals(nil, path)
	require.NoError(t, err)
	before, err := os.ReadFile(path)
	require.NoError(t, err)
	report, err := checkMigrationPath(nil, path, inspectRetirementInput)
	require.NoError(t, err, "%+v", report.Issues)
	after, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, before, after)
	_, err = database.Exec(jobMetadataSchemaSQL)
	require.NoError(t, err)
	report, err = checkMigrationPath(nil, path, inspectRetirementInput)
	require.ErrorIs(t, err, ErrGoalMigrationBlocked)
	require.True(t, hasMigrationIssue(report, "inconsistent_additive_schema"))
}

func TestExactWaitProjectionPreservesMixedHistory(t *testing.T) {
	ctx := celltest.Context(context.Background())
	path := filepath.Join(t.TempDir(), "mixed.db")
	runtime, err := NewFromConfig(ctx, Config{Projects: celltest.UnrestrictedProjects{}, DBPath: path})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, runtime.Close(ctx)) })
	consumer, err := celltest.Submit(runtime, ctx, jobdb.SubmitJobRequest{Job: jobdb.SubmitJob{TenantId: "tenant", JobID: "consumer", Cell: "work", CellRepo: "example.test/work", JobType: "work", Data: jobdb.NewTaskDataOrPanic(nil)}})
	require.NoError(t, err)
	legacy := waitstate.Resolution{Target: jobdb.DependencyTarget{GoalID: "private-goal"}, Condition: jobdb.JobPrereqSuccess, State: jobdb.DependencyFailed, Failure: &jobdb.GoalFailure{Code: "goal_failed", GoalID: "private-goal", Message: "private legacy failure"}}
	exact := waitstate.Resolution{Target: jobdb.DependencyTarget{JobID: "exact-producer"}, Condition: jobdb.JobPrereqSuccess, State: jobdb.DependencySatisfied, SatisfiedByJobID: "exact-producer"}
	index := 0
	for _, variant := range []struct {
		id         string
		components []waitstate.Resolution
	}{
		{"goal-only", []waitstate.Resolution{legacy}},
		{"mixed", []waitstate.Resolution{legacy, exact}},
	} {
		require.NoError(t, retainedQueryStore(ctx, runtime.db).SaveWait(waitstate.Record{
			JobKey: consumer.JobKey, WaitID: variant.id, State: jobdb.DependencyFailed,
			Dependencies: variant.components, FailedDependencyIndex: &index, Failure: legacy.Failure,
		}))
	}
	before := compatibilitySnapshot(t, runtime.db)
	for _, test := range []struct {
		id   string
		want []jobdb.DependencyResolution
	}{{"goal-only", []jobdb.DependencyResolution{}}, {"mixed", []jobdb.DependencyResolution{{Target: jobdb.ExactDependencyTarget{JobID: "exact-producer"}, Condition: jobdb.JobPrereqSuccess, State: jobdb.DependencySatisfied, SatisfiedByJobID: "exact-producer"}}}} {
		result, err := runtime.GetDependencyWait(ctx, jobdb.DependencyWaitKey{JobKey: consumer.JobKey, WaitID: test.id})
		require.NoError(t, err)
		require.Equal(t, jobdb.DependencyFailed, result.State)
		require.Equal(t, test.want, result.Dependencies)
		require.Nil(t, result.Failure)
		require.Nil(t, result.FailedDependencyIndex)
		require.NotErrorIs(t, result.Err(), jobdb.ErrGoalFailed)
		var cause *jobdb.DependencyFailedError
		require.False(t, errors.As(result.Err(), &cause))
	}
	page, err := runtime.ListDependencyWaits(ctx, jobdb.ListDependencyWaitsRequest{TenantId: consumer.JobKey.TenantId, ConsumerJobID: consumer.JobKey.JobId, PageSize: 1})
	require.NoError(t, err)
	require.Len(t, page.Waits, 1)
	require.Equal(t, "goal-only", page.Waits[0].WaitID)
	require.NotEmpty(t, page.NextPageToken)
	page, err = runtime.ListDependencyWaits(ctx, jobdb.ListDependencyWaitsRequest{TenantId: consumer.JobKey.TenantId, ConsumerJobID: consumer.JobKey.JobId, PageSize: 1, PageToken: page.NextPageToken})
	require.NoError(t, err)
	require.Len(t, page.Waits, 1)
	require.Equal(t, "mixed", page.Waits[0].WaitID)
	require.Empty(t, page.NextPageToken)
	require.Equal(t, before, compatibilitySnapshot(t, runtime.db))
}
