package toyimpl

import (
	"context"
	"testing"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/celltest"
	"github.com/stretchr/testify/require"
)

func TestJobIDToyGeneratorOverride(test *testing.T) {
	ids := []string{"custom-submit", "custom-restart"}
	runtime := New(WithProjects(celltest.UnrestrictedProjects{}), WithJobIDGenerator(func(tenant string) (jobdb.JobKey, error) {
		require.NotEmpty(test, ids)
		key := jobdb.JobKey{TenantId: tenant, JobId: ids[0]}
		ids = ids[1:]
		return key, nil
	}))
	ctx := celltest.Context(context.Background())
	source, err := celltest.Submit(runtime, ctx, jobdb.SubmitJobRequest{Job: jobdb.SubmitJob{
		TenantId: "tenant", Cell: "work", CellRepo: "example.test/work", JobType: "work", Data: jobdb.NewTaskDataOrPanic(nil),
	}})
	require.NoError(test, err)
	require.Equal(test, "custom-submit", source.JobKey.JobId)
	restarted, err := runtime.SubmitRestartJob(ctx, jobdb.SubmitRestartJobRequest{Job: jobdb.SubmitRestartJob{PriorJobKey: source.JobKey, Cell: source.Cell}})
	require.NoError(test, err)
	require.Equal(test, "custom-restart", restarted.JobKey.JobId)
	require.Empty(test, ids)
}
