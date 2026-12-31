package sqlite

import (
	"context"
	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/celltest"
	"github.com/stretchr/testify/require"
	"io"
	"path/filepath"
	"strings"
	"testing"
)

func TestCommentsV2SQLiteAdditiveMigrationAndPersistence(t *testing.T) {
	ctx := celltest.Context(context.Background())
	config := Config{DBPath: filepath.Join(t.TempDir(), "comments.sqlite"), Projects: celltest.UnrestrictedProjects{}}
	runtime, err := NewFromConfig(ctx, config)
	require.NoError(t, err)
	handle, err := celltest.Submit(runtime, ctx, jobdb.SubmitJobRequest{Job: jobdb.SubmitJob{Cell: "test", CellRepo: "example.test/test", TenantId: "tenant", JobType: "test", Data: jobdb.NewTaskDataOrPanic(1)}})
	require.NoError(t, err)
	read := jobdb.InterludeRead{JobKey: handle.JobKey}
	before, err := runtime.GetChapter(ctx, jobdb.ChapterRef{JobKey: handle.JobKey})
	require.NoError(t, err)
	var tables int
	require.NoError(t, runtime.db.QueryRow(`SELECT count(*) FROM sqlite_schema WHERE type='table' AND name LIKE 'jobdb_chapter_comment%'`).Scan(&tables))
	require.Zero(t, tables)
	require.NoError(t, runtime.Close(ctx))
	runtime, err = NewFromConfig(ctx, config)
	require.NoError(t, err)
	var version int
	require.NoError(t, runtime.db.QueryRow(`PRAGMA user_version`).Scan(&version))
	require.Equal(t, currentFormat, version)
	page, err := runtime.ListInterludes(ctx, jobdb.ListInterludesRequest{InterludeRead: read})
	require.NoError(t, err)
	require.Empty(t, page.Comments)
	require.NoError(t, runtime.db.QueryRow(`SELECT count(*) FROM sqlite_schema WHERE type='table' AND name LIKE 'jobdb_chapter_comment%'`).Scan(&tables))
	require.Zero(t, tables, "legacy opens and reads must not migrate comment tables")
	file := jobdb.ArtifactUpload{Name: "report.txt", Size: 6, Open: func() (io.ReadCloser, error) { return io.NopCloser(strings.NewReader("report")), nil }}
	post := jobdb.AppendInterludeRequest{JobKey: handle.JobKey, RetryKey: "one", Payload: []byte("keep"), ArtifactUploads: []jobdb.ArtifactUpload{file}}
	comment, err := appendInterludeForTest(ctx, runtime, post)
	require.NoError(t, err)
	require.NoError(t, runtime.db.QueryRow(`SELECT count(*) FROM sqlite_schema WHERE type='table' AND name LIKE 'jobdb_chapter_comment%'`).Scan(&tables))
	require.Equal(t, 2, tables)
	require.NoError(t, runtime.CancelJob(ctx, jobdb.CancelJobRequest{JobKey: handle.JobKey}))
	require.NoError(t, runtime.Close(ctx))
	runtime, err = NewFromConfig(ctx, config)
	require.NoError(t, err)
	defer runtime.Close(ctx)
	again, err := appendInterludeForTest(ctx, runtime, post)
	require.NoError(t, err)
	require.Equal(t, comment, again)
	ref := jobdb.GetInterludeRequest{InterludeRead: read, ID: comment.ID}
	artifact, err := runtime.OpenInterludeArtifact(ctx, jobdb.OpenInterludeArtifactRequest{GetInterludeRequest: ref, Name: "report.txt"})
	require.NoError(t, err)
	reader, err := artifact.Open()
	require.NoError(t, err)
	defer reader.Close()
	data, err := io.ReadAll(reader)
	require.NoError(t, err)
	require.Equal(t, "report", string(data))
	after, err := runtime.GetChapter(ctx, jobdb.ChapterRef{JobKey: handle.JobKey})
	require.NoError(t, err)
	require.Equal(t, before, after)
}

func TestCommentsV2SQLiteBeforeChapterZero(t *testing.T) {
	ctx := celltest.Context(context.Background())
	runtime, err := NewFromConfig(ctx, Config{DBPath: filepath.Join(t.TempDir(), "comments.sqlite"), Projects: celltest.UnrestrictedProjects{}})
	require.NoError(t, err)
	defer runtime.Close(ctx)
	handle, err := celltest.Submit(runtime, ctx, jobdb.SubmitJobRequest{Job: jobdb.SubmitJob{Cell: "test", CellRepo: "example.test/test", TenantId: "tenant", JobType: "test", Data: jobdb.NewTaskDataOrPanic(1)}})
	require.NoError(t, err)
	_, err = runtime.db.ExecContext(ctx, `UPDATE jobdb_chapter_stories SET latest_ordinal=-1, chapter_count=0 WHERE anthology_id=? AND story_id=?`, handle.JobKey.TenantId, handle.JobKey.JobId)
	require.NoError(t, err)
	post := jobdb.AppendInterludeRequest{JobKey: handle.JobKey, RetryKey: "reuse"}
	_, err = appendInterludeForTest(ctx, runtime, post)
	require.ErrorIs(t, err, jobdb.ErrInterludeNotReady)
	_, err = runtime.db.ExecContext(ctx, `UPDATE jobdb_chapter_stories SET latest_ordinal=0, chapter_count=1 WHERE anthology_id=? AND story_id=?`, handle.JobKey.TenantId, handle.JobKey.JobId)
	require.NoError(t, err)
	comment, err := appendInterludeForTest(ctx, runtime, post)
	require.NoError(t, err)
	require.EqualValues(t, 1, comment.Sequence)
}
