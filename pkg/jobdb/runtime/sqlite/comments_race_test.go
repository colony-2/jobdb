package sqlite

import (
	"context"
	"io"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/celltest"
	runtimecore "github.com/colony-2/jobdb/pkg/jobdb/runtime/core"
	"github.com/stretchr/testify/require"
)

type commentSnapshotBarrier struct {
	runtimecore.CommentGuard
	seen, release chan struct{}
}

func (guard commentSnapshotBarrier) WithCommentView(ctx context.Context, req jobdb.CommentReadV2, write bool, action func(runtimecore.CommentView) error) error {
	return guard.CommentGuard.WithCommentView(ctx, req, write, func(view runtimecore.CommentView) error {
		return action(commentResultBarrier{CommentView: view, ctx: ctx, guard: guard})
	})
}

type commentResultBarrier struct {
	runtimecore.CommentView
	ctx   context.Context
	guard commentSnapshotBarrier
}

func (view commentResultBarrier) LastResultOrdinal() (*int64, error) {
	close(view.guard.seen)
	select {
	case <-view.guard.release:
		return view.CommentView.LastResultOrdinal()
	case <-view.ctx.Done():
		return nil, view.ctx.Err()
	}
}

func TestCommentsV2SQLiteSnapshotRaceAndWriteRollback(t *testing.T) {
	ctx, cancel := context.WithTimeout(celltest.Context(context.Background()), 10*time.Second)
	defer cancel()
	config := Config{DBPath: filepath.Join(t.TempDir(), "comments.sqlite"), Projects: celltest.UnrestrictedProjects{}}
	reader, err := NewFromConfig(ctx, config)
	require.NoError(t, err)
	defer reader.Close(ctx)
	writer, err := NewFromConfig(ctx, config)
	require.NoError(t, err)
	defer writer.Close(ctx)
	handle, err := celltest.Submit(writer, ctx, jobdb.SubmitJobRequest{Job: jobdb.SubmitJob{TenantId: "tenant", JobType: "job", Cell: "test", CellRepo: "example.test/test", Data: jobdb.NewTaskDataOrPanic(1)}})
	require.NoError(t, err)
	jobKey := handle.JobKey
	lease, err := writer.GetJobLease(ctx, jobdb.GetJobLeaseRequest{JobKey: jobKey, WorkerID: "worker", Routes: []jobdb.Route{{JobType: "job"}}, LeaseDuration: time.Minute})
	require.NoError(t, err)
	require.NotNil(t, lease)
	post := jobdb.PostCommentV2Request{JobKey: jobKey, RetryKey: "first", Audience: jobdb.CommentInformTask}
	first, err := writer.PostCommentV2(ctx, post)
	require.NoError(t, err)
	barrier := commentSnapshotBarrier{CommentGuard: reader.commentOperations.Guard, seen: make(chan struct{}), release: make(chan struct{})}
	reader.commentOperations.Guard = barrier
	type result struct {
		snapshot jobdb.CommentStartupV2
		err      error
	}
	snapshots := make(chan result, 1)
	access := jobdb.CommentTaskAccess{JobKey: jobKey, LeaseID: lease.LeaseID(), WorkerID: "worker"}
	go func() { snapshot, err := reader.CommentStartupV2(ctx, access); snapshots <- result{snapshot, err} }()
	select {
	case <-barrier.seen:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	startedUpload, finishUpload := make(chan struct{}), make(chan struct{})
	loser := jobdb.PostCommentV2Request{JobKey: jobKey, RetryKey: "loser", Audience: jobdb.CommentInformTask, ArtifactUploads: []jobdb.ArtifactUpload{{Name: "file", Size: 3, Open: func() (io.ReadCloser, error) {
		close(startedUpload)
		select {
		case <-finishUpload:
			return io.NopCloser(strings.NewReader("abc")), nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}}}}
	postResult := make(chan error, 1)
	go func() { _, err := writer.PostCommentV2(ctx, loser); postResult <- err }()
	select {
	case <-startedUpload:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	ref := jobdb.ChapterRef{JobKey: jobKey, Ordinal: 1}
	require.NoError(t, writer.PutChapter(ctx, jobdb.PutChapterRequest{Ref: ref, LeaseID: lease.LeaseID(), Chapter: jobdb.Chapter{Ordinal: 1, TaskType: "task", Body: jobdb.TaskAttemptOutcomeChapter{Outcome: jobdb.ApplicationOutputOutcome{Output: jobdb.ApplicationOutputBytes{Data: []byte(`0`)}}}}}))
	close(finishUpload)
	select {
	case err := <-postResult:
		require.ErrorIs(t, err, jobdb.ErrCommentStaleAnchor)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	post.Anchor, post.RetryKey = 1, "second"
	second, err := writer.PostCommentV2(ctx, post)
	require.NoError(t, err)
	close(barrier.release)
	var old jobdb.CommentStartupV2
	select {
	case outcome := <-snapshots:
		require.NoError(t, outcome.err)
		old = outcome.snapshot
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	require.Nil(t, old.LastResultOrdinal)
	require.Equal(t, first.Sequence, old.Through)
	batch, err := reader.ListStartupCommentsV2(ctx, access, old, 0, 1)
	require.NoError(t, err)
	require.Equal(t, []jobdb.CommentV2{first}, batch.Comments)
	current, err := writer.CommentStartupV2(ctx, access)
	require.NoError(t, err)
	require.NotNil(t, current.LastResultOrdinal)
	require.EqualValues(t, 1, *current.LastResultOrdinal)
	require.Equal(t, second.Sequence, current.Through)
	_, err = writer.db.ExecContext(ctx, `CREATE TRIGGER fail_comment_artifact BEFORE INSERT ON jobdb_chapter_comment_artifacts BEGIN SELECT RAISE(ABORT,'simulated artifact publication failure'); END`)
	require.NoError(t, err)
	loser.Anchor = 1
	loser.ArtifactUploads[0].Open = func() (io.ReadCloser, error) { return io.NopCloser(strings.NewReader("abc")), nil }
	_, err = writer.PostCommentV2(ctx, loser)
	require.ErrorContains(t, err, "simulated artifact publication failure")
	var count int
	require.NoError(t, writer.db.QueryRowContext(ctx, `SELECT count(*) FROM jobdb_chapter_comments`).Scan(&count))
	require.Equal(t, 2, count)
	_, err = writer.db.ExecContext(ctx, `DROP TRIGGER fail_comment_artifact`)
	require.NoError(t, err)
	recovered, err := writer.PostCommentV2(ctx, loser)
	require.NoError(t, err)
	require.Equal(t, second.Sequence+1, recovered.Sequence)
}

type commentAppendBarrier struct {
	runtimecore.CommentGuard
	appended, release chan struct{}
}

func (barrier commentAppendBarrier) WithCommentView(ctx context.Context, read jobdb.CommentReadV2, write bool, action func(runtimecore.CommentView) error) error {
	return barrier.CommentGuard.WithCommentView(ctx, read, write, func(view runtimecore.CommentView) error {
		if err := action(view); err != nil || !write {
			return err
		}
		close(barrier.appended)
		select {
		case <-barrier.release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
}

func TestCommentsV2SQLiteCommentWinsPublication(t *testing.T) {
	ctx, cancel := context.WithTimeout(celltest.Context(context.Background()), 10*time.Second)
	config := Config{DBPath: filepath.Join(t.TempDir(), "comment-first.sqlite"), Projects: celltest.UnrestrictedProjects{}}
	poster, err := NewFromConfig(ctx, config)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, poster.Close(context.Background())) })
	publisher, err := NewFromConfig(ctx, config)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, publisher.Close(context.Background())) })
	defer cancel()
	publisher.db.SetMaxOpenConns(1)
	_, err = publisher.db.ExecContext(ctx, "PRAGMA busy_timeout=0")
	require.NoError(t, err)
	handle, err := celltest.Submit(poster, ctx, jobdb.SubmitJobRequest{Job: jobdb.SubmitJob{TenantId: "tenant", JobType: "job", Cell: "test", CellRepo: "example.test/test", Data: jobdb.NewTaskDataOrPanic(1)}})
	require.NoError(t, err)
	key := handle.JobKey
	lease, err := publisher.GetJobLease(ctx, jobdb.GetJobLeaseRequest{JobKey: key, WorkerID: "worker", Routes: []jobdb.Route{{JobType: "job"}}, LeaseDuration: time.Minute})
	require.NoError(t, err)
	require.NotNil(t, lease)
	barrier := commentAppendBarrier{CommentGuard: poster.commentOperations.Guard, appended: make(chan struct{}), release: make(chan struct{})}
	poster.commentOperations.Guard = barrier
	request := jobdb.PostCommentV2Request{JobKey: key, RetryKey: "comment-first", Audience: jobdb.CommentInformTask}
	type result struct {
		post jobdb.CommentV2
		err  error
	}
	posted := make(chan result, 1)
	go func() { post, err := poster.PostCommentV2(ctx, request); posted <- result{post, err} }()
	select {
	case <-barrier.appended:
	case out := <-posted:
		t.Fatalf("post returned before the guard barrier: %v", out.err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	publication := jobdb.PutChapterRequest{Ref: jobdb.ChapterRef{JobKey: key, Ordinal: 1}, LeaseID: lease.LeaseID(), Chapter: jobdb.Chapter{Ordinal: 1, TaskType: "task", Body: jobdb.TaskAttemptOutcomeChapter{Outcome: jobdb.ApplicationOutputOutcome{Output: jobdb.ApplicationOutputBytes{Data: []byte(`1`)}}}}}
	require.ErrorContains(t, publisher.PutChapter(ctx, publication), "SQLITE_BUSY")
	close(barrier.release)
	out := <-posted
	require.NoError(t, out.err)
	require.EqualValues(t, 0, out.post.Anchor)
	require.NoError(t, publisher.PutChapter(ctx, publication))
	receipt, err := publisher.PostCommentV2(ctx, request)
	require.NoError(t, err)
	require.Equal(t, out.post, receipt)
	access := jobdb.CommentTaskAccess{JobKey: key, LeaseID: lease.LeaseID(), WorkerID: "worker"}
	snapshot, err := publisher.CommentStartupV2(ctx, access)
	require.NoError(t, err)
	require.NotNil(t, snapshot.LastResultOrdinal)
	require.EqualValues(t, 1, *snapshot.LastResultOrdinal)
	page, err := publisher.ListStartupCommentsV2(ctx, access, snapshot, 0, 100)
	require.NoError(t, err)
	require.Empty(t, page.Comments)
}
