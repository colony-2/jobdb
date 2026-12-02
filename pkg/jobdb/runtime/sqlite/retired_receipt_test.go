package sqlite

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/celltest"
	"github.com/colony-2/jobdb/pkg/jobdb/internal/goalstate"
	"github.com/stretchr/testify/require"
)

func TestRetiredSelectionReceiptDoesNotResolveDestination(t *testing.T) {
	ctx := celltest.Context(context.Background())
	runtime, err := NewFromConfig(ctx, Config{Projects: celltest.UnrestrictedProjects{}, DBPath: filepath.Join(t.TempDir(), "jobs.db")})
	require.NoError(t, err)
	defer runtime.Close(ctx)
	request := availabilityRangeRequest("reserved", nil)
	_, err = celltest.Submit(runtime, ctx, availabilityRangeRequest("ordinary", nil))
	require.NoError(t, err)
	legacy, err := goalstate.SubmitPreparation(ctx, request, "")
	require.NoError(t, err)
	request.Job.GoalID = "retired"
	_, err = runtime.db.Exec(`INSERT INTO jobdb_submission_receipts (
		tenant_id,job_id,descriptor,requested_cell,goal_id,cell_id,cell_name,cell_repo)
		SELECT tenant_id,?,json_set(?,'$.Job.GoalID',?),cell_name,?,cell_id,cell_name,cell_repo FROM jobdb_jobs WHERE tenant_id='tenant' AND job_id='ordinary'`,
		request.Job.JobID, legacy.Descriptor, request.Job.GoalID, request.Job.GoalID)
	require.NoError(t, err)
	before := compatibilitySnapshot(t, runtime.db)
	handle, err := runtime.SubmitJob(ctx, request)
	require.ErrorIs(t, err, jobdb.ErrPrimaryGoalSelectionUnsupported)
	require.True(t, handle.JobKey.IsZero())
	request.Job.GoalID = ""
	handle, err = runtime.SubmitJob(ctx, request)
	require.Error(t, err)
	require.True(t, handle.JobKey.IsZero())
	require.NotContains(t, err.Error(), "retired")
	require.Equal(t, before, compatibilitySnapshot(t, runtime.db))
}
