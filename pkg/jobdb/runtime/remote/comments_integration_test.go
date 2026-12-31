package remote

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"testing"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/celltest"
	"github.com/stretchr/testify/require"
)

func timePointer(value time.Time) *time.Time { return &value }

func submitCommentJob(t *testing.T, ctx context.Context, runtime jobdb.WorkflowRuntime) jobdb.JobKey {
	t.Helper()
	handle, err := celltest.Submit(runtime, ctx, jobdb.SubmitJobRequest{Job: jobdb.SubmitJob{Cell: "test", CellRepo: "example.test/test", TenantId: "comment-tenant", JobType: "comment-job", Data: jobdb.NewTaskDataOrPanic(1)}})
	require.NoError(t, err)
	return handle.JobKey
}

func leaseTransportToken(lease jobdb.ExecutionLease) string {
	if signed, ok := lease.(interface{ LeaseToken() string }); ok {
		return signed.LeaseToken()
	}
	return ""
}

func putCommentExecutionRecord(t *testing.T, ctx context.Context, runtime jobdb.WorkflowRuntime, lease jobdb.ExecutionLease, ordinal int64, record jobdb.ExecutionRecord) {
	t.Helper()
	record.Version = jobdb.ExecutionPatternVersion
	raw, err := json.Marshal(record)
	require.NoError(t, err)
	putCommentTestChapter(t, ctx, runtime, lease, ordinal, jobdb.ExecutionChapter{Record: raw})
}

func putCommentTestChapter(t *testing.T, ctx context.Context, runtime jobdb.WorkflowRuntime, lease jobdb.ExecutionLease, ordinal int64, body jobdb.ChapterBody) {
	t.Helper()
	taskType := "task"
	if _, ok := body.(jobdb.ExecutionChapter); ok {
		taskType = "__execution__"
	}
	require.NoError(t, runtime.PutChapter(ctx, jobdb.PutChapterRequest{LeaseID: lease.LeaseID(), LeaseToken: leaseTransportToken(lease), Ref: jobdb.ChapterRef{JobKey: lease.Job().JobKey, Ordinal: ordinal}, Chapter: jobdb.Chapter{Ordinal: ordinal, TaskType: taskType, CreatedAt: time.Now().UTC(), Body: body}}))
}

func commentTestFile(name, content string) jobdb.ArtifactUpload {
	return jobdb.ArtifactUpload{Name: name, Size: int64(len(content)), Open: func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewBufferString(content)), nil }}
}

func commentTestRead(t *testing.T, ctx context.Context, comments jobdb.InterludeReader, read jobdb.InterludeRead, id, name string) string {
	t.Helper()
	artifact, err := comments.OpenInterludeArtifact(ctx, jobdb.OpenInterludeArtifactRequest{GetInterludeRequest: jobdb.GetInterludeRequest{InterludeRead: read, ID: id}, Name: name})
	require.NoError(t, err)
	reader, err := artifact.Open()
	require.NoError(t, err)
	defer reader.Close()
	raw, err := io.ReadAll(reader)
	require.NoError(t, err)
	return string(raw)
}
