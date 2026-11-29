package sqlite

import (
	"context"
	"encoding/json"
	"path/filepath"
	"testing"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/celltest"
	"github.com/stretchr/testify/require"
)

func openScopedConfiguration(t *testing.T, path string) *Runtime {
	t.Helper()
	runtime, err := NewFromConfig(context.Background(), Config{DBPath: path, Projects: celltest.UnrestrictedProjects{}})
	require.NoError(t, err)
	return runtime
}

func sqliteScopedCell(t *testing.T, runtime *Runtime, ctx context.Context) jobdb.Cell {
	t.Helper()
	cell, err := runtime.CreateCell(ctx, jobdb.CreateCellRequest{TenantID: "tenant", Name: "work", Repo: "example.test/work"})
	require.NoError(t, err)
	return cell
}

func sqliteScopedLease(t *testing.T, runtime *Runtime, ctx context.Context, key jobdb.JobKey, worker string) jobdb.ExecutionLease {
	t.Helper()
	lease, err := runtime.GetJobLease(ctx, jobdb.GetJobLeaseRequest{JobKey: key, WorkerID: worker, LeaseDuration: time.Minute, Routes: []jobdb.Route{{JobType: "recipe"}}})
	require.NoError(t, err)
	return lease
}

func TestScopedConfigurationSQLiteUpgradeAndReopen(t *testing.T) {
	base := celltest.Context(context.Background())
	ctx := jobdb.WithTenantConfigurationPolicy(base, func(tenant string, _ jobdb.TenantConfigurationAction) bool { return tenant == "tenant" })
	path := filepath.Join(t.TempDir(), "pre-port.db")
	first := openScopedConfiguration(t, path)
	cell := sqliteScopedCell(t, first, ctx)
	cellKey := jobdb.CellKey{TenantID: "tenant", CellID: cell.ID}
	legacyJob, err := first.SubmitJob(ctx, jobdb.SubmitJobRequest{Job: jobdb.SubmitJob{TenantId: "tenant", JobID: "legacy", Cell: cell.Name, JobType: "recipe", Data: jobdb.NewTaskDataOrPanic("input")}})
	require.NoError(t, err)
	tenantRev, err := first.SetTenantConfigurationValue(ctx, jobdb.SetTenantConfigurationValueRequest{TenantID: "tenant", Name: "effort", Value: json.RawMessage(`99`)})
	require.NoError(t, err)
	_, err = first.db.Exec(`DROP TABLE jobdb_cell_configuration`)
	require.NoError(t, err)
	require.NoError(t, first.Close(ctx))
	upgraded := openScopedConfiguration(t, path)
	storedTenant, err := upgraded.GetTenantConfiguration(ctx, "tenant")
	require.NoError(t, err)
	require.Equal(t, tenantRev, storedTenant.Revision)
	local, err := upgraded.GetCellConfiguration(ctx, cellKey)
	require.NoError(t, err)
	require.Empty(t, local.Values)
	localRev, err := upgraded.SetCellConfigurationValue(ctx, jobdb.SetCellConfigurationValueRequest{CellKey: cellKey, Name: "effort", ExpectedRevision: local.Revision, Value: json.RawMessage(`false`)})
	require.NoError(t, err)
	lease := sqliteScopedLease(t, upgraded, ctx, legacyJob.JobKey, "original")
	beforeReopen, err := lease.GetConfiguration(ctx)
	require.NoError(t, err)
	require.Equal(t, "false", string(beforeReopen.Values["effort"]))
	require.NoError(t, lease.Reschedule(ctx, jobdb.RescheduleExecutionRequest{NextRoute: jobdb.Route{JobType: "recipe"}}))
	require.NoError(t, upgraded.Close(ctx))
	reopened := openScopedConfiguration(t, path)
	t.Cleanup(func() { require.NoError(t, reopened.Close(ctx)) })
	local, err = reopened.GetCellConfiguration(ctx, cellKey)
	require.NoError(t, err)
	require.Equal(t, localRev, local.Revision)
	require.Equal(t, "false", string(local.Values["effort"]))
	resumed := sqliteScopedLease(t, reopened, ctx, legacyJob.JobKey, "reopened")
	effective, err := resumed.GetConfiguration(ctx)
	require.NoError(t, err)
	require.Equal(t, "false", string(effective.Values["effort"]))
	require.Equal(t, beforeReopen.Revision, effective.Revision)
	_, err = reopened.RemoveCellConfigurationValue(ctx, jobdb.RemoveCellConfigurationValueRequest{CellKey: cellKey, Name: "effort", ExpectedRevision: local.Revision})
	require.NoError(t, err)
	inherited, err := resumed.GetConfiguration(ctx)
	require.NoError(t, err)
	require.Equal(t, storedTenant, inherited)
}
