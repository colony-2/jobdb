package runtimecore

import (
	"context"
	"testing"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/stretchr/testify/require"
)

func TestRetiredInputRejectedBeforeSchedulerAccess(t *testing.T) {
	ctx := context.Background()
	rt := &Runtime{}
	_, err := rt.SubmitJob(ctx, jobdb.SubmitJobRequest{Job: jobdb.SubmitJob{TenantId: "tenant", JobID: "dest", GoalID: "goal", Cell: "work", JobType: "work"}})
	require.ErrorIs(t, err, jobdb.ErrPrimaryGoalSelectionUnsupported)
	_, err = rt.SubmitRestartJob(ctx, jobdb.SubmitRestartJobRequest{RequestID: "restart", Job: jobdb.SubmitRestartJob{PriorJobKey: jobdb.JobKey{TenantId: "tenant", JobId: "prior"}, JobID: "dest", ShareGoal: true}})
	require.ErrorIs(t, err, jobdb.ErrJobGoalSemanticsUnsupported)
}
