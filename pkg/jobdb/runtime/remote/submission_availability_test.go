package remote

import (
	"context"
	"testing"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/celltest"
	"github.com/stretchr/testify/require"
)

func assertRemoteAvailabilityAbsent(t *testing.T, rt jobdb.WorkflowRuntime, id string) {
	t.Helper()
	ctx := celltest.Context(context.Background())
	key := jobdb.JobKey{TenantId: "tenant", JobId: id}
	_, err := rt.GetJob(ctx, key)
	require.ErrorIs(t, err, jobdb.ErrJobNotFound)
	rows, err := rt.ListJobs(ctx, jobdb.ListJobsRequest{TenantIds: []string{"tenant"}, JobKeys: []jobdb.JobKey{key}})
	require.NoError(t, err)
	require.Empty(t, rows.Jobs)
	_, err = rt.GetDependencyWait(ctx, jobdb.DependencyWaitKey{JobKey: key, WaitID: "submission"})
	require.ErrorIs(t, err, jobdb.ErrJobNotFound)
}
