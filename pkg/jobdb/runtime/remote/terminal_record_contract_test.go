package remote

import (
	"context"
	"encoding/json"
	"sync/atomic"
	"testing"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/stretchr/testify/require"
)

// This fixture tests the actual HTTP adapter against the agreed read contract.
// It is not protected publication or SQLite migration evidence.
type terminalReadContractRuntime struct {
	jobdb.WorkflowRuntime
	jobdb.ConfigurationAdmin
	summary      jobdb.JobSummary
	info         jobdb.JobInfo
	chapterReads atomic.Int32
}

func (r *terminalReadContractRuntime) GetJob(_ context.Context, key jobdb.JobKey) (jobdb.JobInfo, error) {
	if key != r.summary.JobKey {
		return jobdb.JobInfo{}, jobdb.ErrJobNotFound
	}
	return r.info, nil
}
func (r *terminalReadContractRuntime) ListJobs(_ context.Context, req jobdb.ListJobsRequest) (jobdb.ListJobsResponse, error) {
	if len(req.TenantIds) != 1 || req.TenantIds[0] != r.summary.JobKey.TenantId {
		return jobdb.ListJobsResponse{}, nil
	}
	return jobdb.ListJobsResponse{Jobs: []jobdb.JobSummary{r.summary}}, nil
}
func (r *terminalReadContractRuntime) ListChapters(context.Context, jobdb.ListChaptersRequest) ([]jobdb.Chapter, error) {
	r.chapterReads.Add(1)
	return nil, jobdb.ErrChapterNotFound
}

func terminalHTTPFixture(kind jobdb.JobRecordKind) *terminalReadContractRuntime {
	at := time.Date(2026, 11, 12, 15, 16, 17, 890, time.UTC)
	failure := &jobdb.GoalFailure{Code: "goal_failed", GoalID: "goal", Message: "exact\n保存 <message>", FailedAt: at,
		TerminalJobIDs: []string{"a", "b"}, NonTerminalJobIDs: []string{"live"}}
	return &terminalReadContractRuntime{
		summary: jobdb.JobSummary{Cell: "work", CellID: "cell", CellRepo: "example.test/work", JobKey: jobdb.JobKey{TenantId: "tenant", JobId: "failure"},
			RecordKind: kind, TerminalFailure: jobdb.CloneGoalFailure(failure), JobType: jobdb.GoalFailureJobType,
			Status: jobdb.JobStatusCompleted, CompletionStatus: "failed", CompletionDetail: failure.Message, CreatedAt: at, ArchivedAt: &at},
		info: jobdb.JobInfo{Cell: "work", CellID: "cell", CellRepo: "example.test/work", RecordKind: kind,
			TerminalFailure: jobdb.CloneGoalFailure(failure), Status: jobdb.JobStatusCompleted, CompletionStatus: "failed", CompletionDetail: failure.Message},
	}
}

func TestGoalFailureJobIDWireDoesNotReplaceSnapshotJobID(t *testing.T) {
	goal := jobdb.GoalInfo{FailureJobID: "marker", Failure: &jobdb.GoalFailure{JobID: "recorded-source", Message: "reason"}}
	raw, err := json.Marshal(goal)
	require.NoError(t, err)
	var decoded jobdb.GoalInfo
	require.NoError(t, json.Unmarshal(raw, &decoded))
	require.Equal(t, "marker", decoded.FailureJobID)
	// JobID already has independent exact-job dependency meaning.
	// The additive marker identity must not repurpose it.
	require.Equal(t, "recorded-source", decoded.Failure.JobID)
}
