package toyimpl

import (
	"context"
	"testing"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/celltest"
	"github.com/stretchr/testify/require"
)

func TestObsoleteSubmissionDoesNotReserveOrReplaceExactJob(t *testing.T) {
	ctx := celltest.Context(context.Background())
	runtime := New(WithProjects(celltest.UnrestrictedProjects{}))
	valid := jobdb.SubmitJobRequest{Job: jobdb.SubmitJob{TenantId: "tenant", JobID: "dest", Cell: "work", CellRepo: "example.test/work", JobType: "work", Data: jobdb.NewTaskDataOrPanic("kept")}}
	obsolete := valid
	obsolete.Job.GoalID = "retired"
	handle, err := runtime.SubmitJob(ctx, obsolete)
	require.ErrorIs(t, err, jobdb.ErrPrimaryGoalSelectionUnsupported)
	require.Empty(t, handle)
	require.Empty(t, runtime.engine.preparedGoals)
	require.Empty(t, runtime.engine.jobRecords)
	committed, err := celltest.Submit(runtime, ctx, valid)
	require.NoError(t, err)
	handle, err = runtime.SubmitJob(ctx, obsolete)
	require.ErrorIs(t, err, jobdb.ErrPrimaryGoalSelectionUnsupported)
	require.Empty(t, handle)
	handle, err = runtime.SubmitJob(ctx, valid)
	require.NoError(t, err)
	require.Equal(t, committed, handle)
	require.Len(t, runtime.engine.jobRecords, 1)
	require.Len(t, runtime.engine.preparedGoals, 1)
}
