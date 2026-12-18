package postgres_test

import (
	"context"
	"database/sql"
	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/celltest"
	chapterpostgres "github.com/colony-2/jobdb/pkg/jobdb/chapterstore/postgres"
	runtimecore "github.com/colony-2/jobdb/pkg/jobdb/runtime/core"
	"github.com/stretchr/testify/require"
	"io"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

type commentGuardFixture struct {
	db    *sql.DB
	store *chapterpostgres.Store
}

func (fixture commentGuardFixture) WithCommentView(ctx context.Context, request jobdb.CommentReadV2, write bool, action func(runtimecore.CommentView) error) error {
	options := &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true}
	query := `SELECT terminal FROM scheduler_comment_fixture WHERE tenant=$1 AND job=$2`
	if write {
		options = &sql.TxOptions{}
		query += ` FOR UPDATE`
	}
	tx, err := fixture.db.BeginTx(ctx, options)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var terminal bool
	if err := tx.QueryRowContext(ctx, query, request.JobKey.TenantId, request.JobKey.JobId).Scan(&terminal); err != nil {
		return err
	}
	if request.Task != nil && (terminal || request.Task.LeaseID != "fixture" || request.Task.WorkerID != "worker") {
		return jobdb.ErrExecutionLeaseLost
	}
	view, err := fixture.store.CommentViewInTx(ctx, tx, request.JobKey, terminal, write)
	if err != nil {
		return err
	}
	if err := action(view); err != nil {
		return err
	}
	return tx.Commit()
}

func TestCommentsV2PostgresChapterStore(t *testing.T) {
	dsn, dir := startPostgres(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	db, err := sql.Open("pgx", dsn)
	require.NoError(t, err)
	defer db.Close()
	projects := celltest.UnrestrictedProjects{}
	config := chapterpostgres.Config{Projects: projects, BlobStoreURI: "blobfs://" + filepath.ToSlash(filepath.Join(dir, "blobs"))}
	store, err := chapterpostgres.NewSQLDB(ctx, db, config)
	require.NoError(t, err)
	key := runtimecore.ChapterLogKey{JobKey: jobdb.JobKey{TenantId: "tenant", JobId: "job"}}
	start, err := runtimecore.EncodeChapter(runtimecore.EncodeChapterRequest{Chapter: jobdb.Chapter{TaskType: "job", Body: jobdb.JobStartChapter{Input: jobdb.ApplicationInputBytes{Data: []byte(`null`)}}}})
	require.NoError(t, err)
	require.NoError(t, store.Create(ctx, key, start))
	_, err = db.ExecContext(ctx, `DROP TABLE jobdb_chapter_comment_artifacts; DROP TABLE jobdb_chapter_comments; CREATE TABLE scheduler_comment_fixture (tenant text, job text, terminal boolean, PRIMARY KEY (tenant,job)); INSERT INTO scheduler_comment_fixture VALUES ('tenant','job',false)`)
	require.NoError(t, err)
	require.NoError(t, store.Close(ctx))
	store, err = chapterpostgres.NewSQLDB(ctx, db, config)
	require.NoError(t, err)
	defer store.Close(ctx)
	guard := commentGuardFixture{db: db, store: store}
	comments := runtimecore.CommentService{Guard: guard, Projects: projects}
	post := jobdb.PostCommentV2Request{JobKey: key.JobKey, RetryKey: "note", Audience: jobdb.CommentInformTask, ArtifactUploads: []jobdb.ArtifactUpload{{Name: "file", Size: 4, Open: func() (io.ReadCloser, error) { return io.NopCloser(strings.NewReader("data")), nil }}}}
	first, err := comments.PostCommentV2(ctx, post)
	require.NoError(t, err)
	access := jobdb.CommentTaskAccess{JobKey: key.JobKey, LeaseID: "fixture", WorkerID: "worker"}
	old, err := comments.CommentStartupV2(ctx, access)
	require.NoError(t, err)
	require.Nil(t, old.LastResultOrdinal)
	outcome, err := runtimecore.EncodeChapter(runtimecore.EncodeChapterRequest{Chapter: jobdb.Chapter{Ordinal: 1, TaskType: "task", Body: jobdb.TaskAttemptOutcomeChapter{Outcome: jobdb.ApplicationOutputOutcome{Output: jobdb.ApplicationOutputBytes{Data: []byte(`1`)}}}}})
	require.NoError(t, err)
	require.NoError(t, store.Append(ctx, key, outcome))
	stale := post
	stale.RetryKey = "stale"
	_, err = comments.PostCommentV2(ctx, stale)
	require.ErrorIs(t, err, jobdb.ErrCommentStaleAnchor)
	stale.Anchor = 1
	second, err := comments.PostCommentV2(ctx, stale)
	require.NoError(t, err)
	current, err := comments.CommentStartupV2(ctx, access)
	require.NoError(t, err)
	require.EqualValues(t, 1, *current.LastResultOrdinal)
	items, err := comments.ListStartupCommentsV2(ctx, access, current, 0, 100)
	require.NoError(t, err)
	require.Equal(t, []jobdb.CommentV2{second}, items.Comments)
	items, err = comments.ListStartupCommentsV2(ctx, access, old, 0, 100)
	require.NoError(t, err)
	require.Equal(t, []jobdb.CommentV2{first}, items.Comments)
	_, err = db.ExecContext(ctx, `UPDATE scheduler_comment_fixture SET terminal=true`)
	require.NoError(t, err)
	stale.RetryKey = "terminal"
	_, err = comments.PostCommentV2(ctx, stale)
	require.ErrorIs(t, err, jobdb.ErrCommentJobTerminal)
	again, err := comments.PostCommentV2(ctx, post)
	require.NoError(t, err)
	require.Equal(t, first, again)
	_, err = comments.CommentStartupV2(ctx, access)
	require.ErrorIs(t, err, jobdb.ErrExecutionLeaseLost)
	artifact, err := comments.OpenCommentArtifactV2(ctx, jobdb.OpenCommentArtifactV2Request{GetCommentV2Request: jobdb.GetCommentV2Request{CommentReadV2: jobdb.CommentReadV2{JobKey: key.JobKey}, ID: first.ID}, Name: "file"})
	require.NoError(t, err)
	reader, err := artifact.Open()
	require.NoError(t, err)
	defer reader.Close()
	raw, err := io.ReadAll(reader)
	require.NoError(t, err)
	require.Equal(t, "data", string(raw))
	legacy, err := store.List(ctx, key, runtimecore.ChapterRange{})
	require.NoError(t, err)
	require.Len(t, legacy, 2)
	var rows int
	require.NoError(t, db.QueryRowContext(ctx, `SELECT count(*) FROM jobdb_chapter_comment_artifacts`).Scan(&rows))
	require.Equal(t, 2, rows)
}
