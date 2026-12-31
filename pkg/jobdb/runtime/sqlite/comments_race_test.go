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
	runtimecore.ChapterViewProvider
	seen, release chan struct{}
}

func (guard commentSnapshotBarrier) WithChapterView(ctx context.Context, req jobdb.InterludeRead, write bool, action func(runtimecore.ChapterView) error) error {
	return guard.ChapterViewProvider.WithChapterView(ctx, req, write, func(view runtimecore.ChapterView) error {
		return action(commentResultBarrier{ChapterView: view, ctx: ctx, guard: guard})
	})
}

type commentResultBarrier struct {
	runtimecore.ChapterView
	ctx   context.Context
	guard commentSnapshotBarrier
}

func (view commentResultBarrier) LastResultOrdinal() (*int64, error) {
	close(view.guard.seen)
	select {
	case <-view.guard.release:
		return view.ChapterView.LastResultOrdinal()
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
	post := jobdb.AppendInterludeRequest{JobKey: jobKey, RetryKey: "first", Audience: jobdb.InterludeInformTask}
	first, err := appendInterludeForTest(ctx, writer, post)
	require.NoError(t, err)
	barrier := commentSnapshotBarrier{ChapterViewProvider: reader.commentOperations.Guard, seen: make(chan struct{}), release: make(chan struct{})}
	reader.commentOperations.Guard = barrier
	type result struct {
		snapshot jobdb.InterludeStartup
		err      error
	}
	snapshots := make(chan result, 1)
	access := jobdb.InterludeTaskAccess{JobKey: jobKey, LeaseID: lease.LeaseID(), WorkerID: "worker"}
	go func() { snapshot, err := reader.InterludeStartup(ctx, access); snapshots <- result{snapshot, err} }()
	select {
	case <-barrier.seen:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	startedUpload, finishUpload := make(chan struct{}), make(chan struct{})
	loser := jobdb.AppendInterludeRequest{JobKey: jobKey, RetryKey: "loser", Audience: jobdb.InterludeInformTask, ArtifactUploads: []jobdb.ArtifactUpload{{Name: "file", Size: 3, Open: func() (io.ReadCloser, error) {
		close(startedUpload)
		select {
		case <-finishUpload:
			return io.NopCloser(strings.NewReader("abc")), nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}}}}
	postResult := make(chan error, 1)
	go func() { _, err := appendInterludeForTest(ctx, writer, loser); postResult <- err }()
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
		require.ErrorIs(t, err, jobdb.ErrInterludeStaleAnchor)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	post.Anchor, post.RetryKey = interludeTestAnchor(1), "second"
	second, err := appendInterludeForTest(ctx, writer, post)
	require.NoError(t, err)
	close(barrier.release)
	var old jobdb.InterludeStartup
	select {
	case outcome := <-snapshots:
		require.NoError(t, outcome.err)
		old = outcome.snapshot
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	require.Nil(t, old.LastResultOrdinal)
	require.Equal(t, first.Sequence, old.Through)
	batch, err := reader.ListStartupInterludes(ctx, access, old, 0, 1)
	require.NoError(t, err)
	require.Equal(t, []jobdb.Interlude{first}, batch.Comments)
	current, err := writer.InterludeStartup(ctx, access)
	require.NoError(t, err)
	require.NotNil(t, current.LastResultOrdinal)
	require.EqualValues(t, 1, *current.LastResultOrdinal)
	require.Equal(t, second.Sequence, current.Through)
	_, err = writer.db.ExecContext(ctx, `CREATE TRIGGER fail_comment_artifact BEFORE INSERT ON jobdb_chapter_comment_artifacts BEGIN SELECT RAISE(ABORT,'simulated artifact publication failure'); END`)
	require.NoError(t, err)
	loser.Anchor = interludeTestAnchor(1)
	loser.ArtifactUploads[0].Open = func() (io.ReadCloser, error) { return io.NopCloser(strings.NewReader("abc")), nil }
	_, err = appendInterludeForTest(ctx, writer, loser)
	require.ErrorContains(t, err, "simulated artifact publication failure")
	var count int
	require.NoError(t, writer.db.QueryRowContext(ctx, `SELECT count(*) FROM jobdb_chapter_comments`).Scan(&count))
	require.Equal(t, 2, count)
	_, err = writer.db.ExecContext(ctx, `DROP TRIGGER fail_comment_artifact`)
	require.NoError(t, err)
	recovered, err := appendInterludeForTest(ctx, writer, loser)
	require.NoError(t, err)
	require.Equal(t, second.Sequence+1, recovered.Sequence)
}

type commentAppendBarrier struct {
	runtimecore.ChapterViewProvider
	appended, release chan struct{}
}

func (barrier commentAppendBarrier) WithChapterView(ctx context.Context, read jobdb.InterludeRead, write bool, action func(runtimecore.ChapterView) error) error {
	return barrier.ChapterViewProvider.WithChapterView(ctx, read, write, func(view runtimecore.ChapterView) error {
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
	barrier := commentAppendBarrier{ChapterViewProvider: poster.commentOperations.Guard, appended: make(chan struct{}), release: make(chan struct{})}
	poster.commentOperations.Guard = barrier
	request := jobdb.AppendInterludeRequest{JobKey: key, RetryKey: "comment-first", Audience: jobdb.InterludeInformTask}
	type result struct {
		post jobdb.Interlude
		err  error
	}
	posted := make(chan result, 1)
	go func() { post, err := appendInterludeForTest(ctx, poster, request); posted <- result{post, err} }()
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
	receipt, err := appendInterludeForTest(ctx, publisher, request)
	require.NoError(t, err)
	require.Equal(t, out.post, receipt)
	access := jobdb.InterludeTaskAccess{JobKey: key, LeaseID: lease.LeaseID(), WorkerID: "worker"}
	snapshot, err := publisher.InterludeStartup(ctx, access)
	require.NoError(t, err)
	require.NotNil(t, snapshot.LastResultOrdinal)
	require.EqualValues(t, 1, *snapshot.LastResultOrdinal)
	page, err := publisher.ListStartupInterludes(ctx, access, snapshot, 0, 100)
	require.NoError(t, err)
	require.Empty(t, page.Comments)
}
