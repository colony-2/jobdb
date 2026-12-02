package sqlite

import (
	"context"
	"database/sql"
	_ "embed"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/celltest"
	"github.com/stretchr/testify/require"
)

//go:embed testdata/retirement_scoped_restart_probe.go.txt
var retirementScopedRestartProbe string

func TestRetireGoalsPinnedScopedRestart(test *testing.T) {
	ctx := celltest.Context(context.Background())
	dir := test.TempDir()
	path := filepath.Join(dir, "scoped.db")
	capturePath := filepath.Join(dir, "request.json")
	const pin = "96420cb21738e6702dca0b9d8afb622733a23a4e"
	runPinnedRetirementProbe(test, pin, retirementScopedRestartProbe, path, capturePath)
	var capture struct {
		Request     jobdb.SubmitRestartJobRequest
		Destination jobdb.JobKey
	}
	stored, err := os.ReadFile(capturePath)
	require.NoError(test, err)
	require.NoError(test, json.Unmarshal(stored, &capture))
	require.NotEmpty(test, capture.Request.RequestID)
	require.Empty(test, capture.Request.Job.JobID)
	require.Zero(test, capture.Request.Job.LastStepToKeep)
	require.NotNil(test, capture.Request.Job.ExecutionRestart)
	db, err := sql.Open(sqliteDriverName, path)
	require.NoError(test, err)
	db.SetMaxIdleConns(0)
	test.Cleanup(func() { require.NoError(test, db.Close()) })
	var fork, savedStep int64
	require.NoError(test, db.QueryRow(`SELECT base_fork_ordinal FROM jobdb_chapter_stories WHERE anthology_id=? AND story_id=?`,
		capture.Destination.TenantId, capture.Destination.JobId).Scan(&fork))
	require.NoError(test, db.QueryRow(`SELECT json_extract(descriptor,'$.Job.LastStepToKeep') FROM jobdb_goal_preparations WHERE tenant_id=? AND job_id=?`,
		capture.Destination.TenantId, capture.Destination.JobId).Scan(&savedStep))
	require.EqualValues(test, 3, fork)
	require.Zero(test, savedStep)
	test.Logf("pinned runtime %s committed request step %d at resolved fork %d", pin, savedStep, fork)
	for _, conflict := range []struct {
		name, query, code string
	}{
		{"wrong_fork", `UPDATE jobdb_chapter_stories SET base_fork_ordinal=0 WHERE anthology_id=? AND story_id=?`, "restart_source_chapter_base_mismatch"},
		{"missing_scope", `UPDATE jobdb_goal_preparations SET descriptor=json_set(descriptor,'$.Job.ExecutionRestart.scopeId','unknown-scope') WHERE tenant_id=? AND job_id=?`, "restart_source_scope_mismatch"},
	} {
		test.Run(conflict.name, func(test *testing.T) {
			brokenPath := retirementBackup(test, db).Backup
			broken, err := sql.Open(sqliteDriverName, brokenPath)
			require.NoError(test, err)
			broken.SetMaxIdleConns(0)
			test.Cleanup(func() { require.NoError(test, broken.Close()) })
			_, err = broken.Exec(conflict.query, capture.Destination.TenantId, capture.Destination.JobId)
			require.NoError(test, err)
			before, schema := compatibilitySnapshot(test, broken), schemaSnapshot(test, broken)
			preflight, err := CheckGoalRetirement(ctx, brokenPath)
			require.ErrorIs(test, err, ErrGoalMigrationBlocked)
			require.True(test, hasMigrationIssue(preflight, conflict.code), "%+v", preflight.Issues)
			report, err := RetireGoals(ctx, brokenPath, retirementBackup(test, broken))
			require.ErrorIs(test, err, ErrGoalMigrationBlocked)
			require.Zero(test, report.CommittedFormat)
			require.Equal(test, before, compatibilitySnapshot(test, broken))
			require.Equal(test, schema, schemaSnapshot(test, broken))
			var format int
			require.NoError(test, broken.QueryRow(`PRAGMA user_version`).Scan(&format))
			require.Equal(test, 15, format)
		})
	}
	backup := retirementBackup(test, db)
	oldColumns := compatibilityJobColumns(test, db)
	before := compatibilitySnapshot(test, db, oldColumns...)
	preflight, err := CheckGoalRetirement(ctx, path)
	require.NoError(test, err, "%+v", preflight.Issues)
	require.Equal(test, 15, preflight.SourceFormat)
	require.Equal(test, before, compatibilitySnapshot(test, db))
	report, err := RetireGoals(ctx, path, backup)
	require.NoError(test, err, "%+v", report.Issues)
	require.Equal(test, currentFormat, report.CommittedFormat)
	converted := compatibilitySnapshot(test, db, oldColumns...)
	for table, rows := range before {
		require.Equal(test, rows, converted[table], table)
	}
	readCtx := jobdb.WithJobReadAuthorizer(ctx, func(context.Context, jobdb.JobKey) error { return nil })
	for attempt := 0; attempt < 2; attempt++ {
		runtime, err := NewFromConfig(ctx, Config{DBPath: path, Projects: celltest.UnrestrictedProjects{}})
		require.NoError(test, err)
		info, err := runtime.GetJob(readCtx, capture.Destination)
		require.NoError(test, err)
		require.Equal(test, &capture.Request.Job.PriorJobKey, info.RestartSource)
		retried, err := runtime.SubmitRestartJob(ctx, capture.Request)
		require.NoError(test, err)
		require.Equal(test, capture.Destination, retried.JobKey)
		require.NoError(test, runtime.Close(ctx))
		require.Equal(test, converted, compatibilitySnapshot(test, db, oldColumns...))
	}
}
