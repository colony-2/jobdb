package sqlite

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/celltest"
	"github.com/stretchr/testify/require"
	sqlitedriver "modernc.org/sqlite"
	sqlite3 "modernc.org/sqlite/lib"
)

const completionArtifact = "result.txt"

func guardedCompletionFixture(t *testing.T) (context.Context, *Runtime, Config, jobdb.JobKey, jobdb.ExecutionLease, time.Time, jobdb.CompleteExecutionRequest) {
	t.Helper()
	ctx := celltest.Context(context.Background())
	config := Config{Projects: celltest.UnrestrictedProjects{}, DBPath: filepath.Join(t.TempDir(), "completion.db"), MaxInlineArtifactBytes: 1}
	runtime, err := NewFromConfig(ctx, config)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, runtime.Close(ctx)) })
	now := time.Now().UTC()
	runtime.clock = func() time.Time { return now }
	handle, err := celltest.Submit(runtime, ctx, jobdb.SubmitJobRequest{Job: jobdb.SubmitJob{
		Cell: "test", CellRepo: "example.test/test", TenantId: "tenant", JobID: "guarded", JobType: "work", Data: jobdb.NewTaskDataOrPanic(1),
	}})
	require.NoError(t, err)
	lease := claimCompletionLease(t, ctx, runtime, handle.JobKey, "owner")
	var revision int64
	request := jobdb.CompleteExecutionRequest{
		Status: "success",
		Chapter: &jobdb.Chapter{Ordinal: 1, TaskType: "work", CreatedAt: now,
			Body: jobdb.JobAttemptOutcomeChapter{Outcome: jobdb.ApplicationOutputOutcome{Output: jobdb.ApplicationOutputBytes{Data: []byte(`"done"`)}}}},
		ClientPayloadUpdate: &jobdb.ClientPayloadUpdate{Mode: "reset", ExpectedRevision: &revision, Value: json.RawMessage(`{"done":true}`)},
		ArtifactUploads: []jobdb.ArtifactUpload{{Name: completionArtifact, Open: func() (io.ReadCloser, error) {
			return io.NopCloser(strings.NewReader("result bytes")), nil
		}}},
	}
	return ctx, runtime, config, handle.JobKey, lease, now, request
}

func claimCompletionLease(t *testing.T, ctx context.Context, runtime *Runtime, key jobdb.JobKey, worker string) jobdb.ExecutionLease {
	t.Helper()
	lease, err := runtime.GetJobLease(ctx, jobdb.GetJobLeaseRequest{
		JobKey: key, WorkerID: worker, Routes: []jobdb.Route{{JobType: "work"}}, LeaseDuration: time.Minute,
	})
	require.NoError(t, err)
	require.NotNil(t, lease)
	return lease
}

func requireNoCompletionWrites(t *testing.T, ctx context.Context, runtime *Runtime, key jobdb.JobKey, liveLeaseID string) {
	t.Helper()
	_, err := runtime.GetChapter(ctx, jobdb.ChapterRef{JobKey: key, Ordinal: 1})
	require.ErrorIs(t, err, jobdb.ErrChapterNotFound)
	_, err = runtime.OpenArtifact(ctx, jobdb.ArtifactRef{JobKey: key, Ordinal: 1, Name: completionArtifact})
	require.ErrorIs(t, err, jobdb.ErrChapterNotFound)
	var references, latest int
	require.NoError(t, runtime.db.QueryRowContext(ctx, `SELECT count(*) FROM jobdb_chapter_artifacts WHERE anthology_id=? AND story_id=?`, key.TenantId, key.JobId).Scan(&references))
	require.NoError(t, runtime.db.QueryRowContext(ctx, `SELECT latest_ordinal FROM jobdb_chapter_stories WHERE anthology_id=? AND story_id=?`, key.TenantId, key.JobId).Scan(&latest))
	require.Zero(t, references)
	require.Zero(t, latest)
	row, err := runtime.loadJobRow(ctx, key)
	require.NoError(t, err)
	require.False(t, row.archivedAtNS.Valid)
	require.Equal(t, liveLeaseID, row.leaseID.String)
	require.Zero(t, row.clientPayloadRevision)
}

func requireCommittedCompletion(t *testing.T, ctx context.Context, runtime *Runtime, key jobdb.JobKey) {
	t.Helper()
	chapter, err := runtime.GetChapter(ctx, jobdb.ChapterRef{JobKey: key, Ordinal: 1})
	require.NoError(t, err)
	require.Len(t, chapter.Artifacts, 1)
	requireCompletionArtifact(t, ctx, runtime, key, 1, "result bytes")
	row, err := runtime.loadJobRow(ctx, key)
	require.NoError(t, err)
	require.True(t, row.archivedAtNS.Valid)
	require.False(t, row.leaseID.Valid)
	require.EqualValues(t, 1, row.clientPayloadRevision)
	require.JSONEq(t, `{"done":true}`, string(row.clientPayload))
}

func requireCompletionArtifact(t *testing.T, ctx context.Context, runtime *Runtime, key jobdb.JobKey, ordinal int64, expected string) {
	t.Helper()
	artifact, err := runtime.OpenArtifact(ctx, jobdb.ArtifactRef{JobKey: key, Ordinal: ordinal, Name: completionArtifact})
	require.NoError(t, err)
	reader, err := artifact.Open()
	require.NoError(t, err)
	defer reader.Close()
	body, err := io.ReadAll(reader)
	require.NoError(t, err)
	require.Equal(t, expected, string(body))
}

func completionBlobFiles(t *testing.T, config Config) []os.DirEntry {
	t.Helper()
	directory, err := resolveBlobDir(config, config.DBPath)
	require.NoError(t, err)
	files, err := os.ReadDir(directory)
	require.NoError(t, err)
	return files
}

func TestGuardedCompletionRejectsLeaseReplacedDuringStaging(t *testing.T) {
	ctx, runtime, config, key, owner, now, request := guardedCompletionFixture(t)
	var replacement jobdb.ExecutionLease
	open := request.ArtifactUploads[0].Open
	request.ArtifactUploads[0].Open = func() (io.ReadCloser, error) {
		runtime.clock = func() time.Time { return now.Add(time.Minute) }
		replacement = claimCompletionLease(t, ctx, runtime, key, "replacement")
		return open()
	}
	require.ErrorIs(t, runtime.CompleteJobWithLeaseByID(ctx, key, owner.LeaseID(), "owner", request), jobdb.ErrExecutionLeaseLost)
	requireNoCompletionWrites(t, ctx, runtime, key, replacement.LeaseID())
	require.Empty(t, completionBlobFiles(t, config))
	request.ArtifactUploads[0].Open = open
	require.ErrorIs(t, runtime.CompleteJobWithLeaseByID(ctx, key, replacement.LeaseID(), "owner", request), jobdb.ErrExecutionLeaseLost)
	requireNoCompletionWrites(t, ctx, runtime, key, replacement.LeaseID())
	require.NoError(t, runtime.CompleteJobWithLeaseByID(ctx, key, replacement.LeaseID(), "replacement", request))
	requireCommittedCompletion(t, ctx, runtime, key)
}

func TestGuardedCompletionRejectsCancellationDuringStaging(t *testing.T) {
	ctx, runtime, config, key, owner, _, request := guardedCompletionFixture(t)
	open := request.ArtifactUploads[0].Open
	request.ArtifactUploads[0].Open = func() (io.ReadCloser, error) {
		require.NoError(t, runtime.CancelJob(ctx, jobdb.CancelJobRequest{JobKey: key}))
		return open()
	}
	require.ErrorIs(t, runtime.CompleteJobWithLeaseByID(ctx, key, owner.LeaseID(), "owner", request), jobdb.ErrExecutionLeaseLost)
	_, err := runtime.GetChapter(ctx, jobdb.ChapterRef{JobKey: key, Ordinal: 1})
	require.ErrorIs(t, err, jobdb.ErrChapterNotFound)
	row, err := runtime.loadJobRow(ctx, key)
	require.NoError(t, err)
	require.Equal(t, "cancelled", row.completionStatus.String)
	require.Zero(t, row.clientPayloadRevision)
	require.Empty(t, completionBlobFiles(t, config))
}

type completionBusyConnector struct {
	driver driver.Driver
	path   string
	onBusy func()
}

func (connector completionBusyConnector) Driver() driver.Driver { return connector.driver }

func (connector completionBusyConnector) Connect(context.Context) (driver.Conn, error) {
	conn, err := connector.driver.Open(connector.path)
	if err != nil {
		return nil, err
	}
	return completionBusyConn{Conn: conn, onBusy: connector.onBusy}, nil
}

type completionBusyConn struct {
	driver.Conn
	onBusy func()
}

func (conn completionBusyConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	execer := conn.Conn.(driver.ExecerContext)
	result, err := execer.ExecContext(ctx, query, args)
	var sqliteErr *sqlitedriver.Error
	if query == "UPDATE jobdb_jobs SET job_id=job_id WHERE 0" && errors.As(err, &sqliteErr) && sqliteErr.Code() == sqlite3.SQLITE_BUSY {
		conn.onBusy()
		return execer.ExecContext(ctx, query, args)
	}
	return result, err
}

func TestGuardedCompletionRejectsExpiryWhileWaitingForWriter(t *testing.T) {
	ctx, runtime, config, key, owner, now, request := guardedCompletionFixture(t)
	before := compatibilitySnapshot(t, runtime.db)
	other := openRetainedHandle(t, config.DBPath, 0)
	writer, err := other.Conn(ctx)
	require.NoError(t, err)
	defer writer.Close()
	_, err = writer.ExecContext(ctx, "BEGIN IMMEDIATE")
	require.NoError(t, err)
	defer writer.ExecContext(ctx, "ROLLBACK")

	originalDB := runtime.db
	busyCalls := 0
	contendedDB := sql.OpenDB(completionBusyConnector{driver: originalDB.Driver(), path: config.DBPath, onBusy: func() {
		busyCalls++
		require.Len(t, completionBlobFiles(t, config), 1)
		runtime.clock = func() time.Time { return now.Add(time.Minute) }
		_, err := writer.ExecContext(ctx, "COMMIT")
		require.NoError(t, err)
	}})
	defer contendedDB.Close()
	runtime.db = contendedDB
	defer func() { runtime.db = originalDB }()
	completionErr := runtime.CompleteJobWithLeaseByID(ctx, key, owner.LeaseID(), "owner", request)
	runtime.db = originalDB
	require.Equal(t, 1, busyCalls, "the writer reservation must encounter real SQLite contention after staging")
	require.ErrorIs(t, completionErr, jobdb.ErrExecutionLeaseLost)
	require.Equal(t, before, compatibilitySnapshot(t, runtime.db))
	requireNoCompletionWrites(t, ctx, runtime, key, owner.LeaseID())
	require.Empty(t, completionBlobFiles(t, config))
}

func submitCompletionDependent(t *testing.T, ctx context.Context, runtime *Runtime, key jobdb.JobKey) jobdb.DependencyWaitKey {
	t.Helper()
	dependent, err := celltest.Submit(runtime, ctx, jobdb.SubmitJobRequest{Job: jobdb.SubmitJob{
		Cell: "test", CellRepo: "example.test/test", TenantId: key.TenantId, JobID: "dependent", JobType: "work", Data: jobdb.NewTaskDataOrPanic(1),
		Dependencies: []jobdb.Dependency{{Target: jobdb.DependencyTarget{JobID: key.JobId}, Condition: jobdb.JobPrereqSuccess}},
	}})
	require.NoError(t, err)
	return jobdb.DependencyWaitKey{JobKey: dependent.JobKey, WaitID: "submission"}
}

func TestGuardedCompletionCommitsDespiteExpiryAfterAcceptance(t *testing.T) {
	ctx, runtime, config, key, owner, now, request := guardedCompletionFixture(t)
	waitKey := submitCompletionDependent(t, ctx, runtime, key)
	clock := now
	runtime.clock = func() time.Time { return clock }
	barrier := holdPublicGoalTransaction(t, runtime, "AFTER UPDATE OF client_payload_revision ON jobdb_jobs WHEN NEW.client_payload_revision <> OLD.client_payload_revision")
	done := make(chan error, 1)
	go func() { done <- runtime.CompleteJobWithLeaseByID(ctx, key, owner.LeaseID(), "owner", request) }()
	waitPublicGoalTransaction(t, barrier)
	clock = now.Add(time.Minute)
	close(barrier.release)
	require.NoError(t, <-done)

	require.NoError(t, runtime.Close(ctx))
	reopened, err := NewFromConfig(ctx, config)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, reopened.Close(ctx)) })
	requireCommittedCompletion(t, ctx, reopened, key)
	wait, err := reopened.GetDependencyWait(ctx, waitKey)
	require.NoError(t, err)
	require.Equal(t, jobdb.DependencySatisfied, wait.State)
}

func TestGuardedCompletionRollsBackAfterSchedulerUpdate(t *testing.T) {
	ctx, runtime, config, key, owner, now, request := guardedCompletionFixture(t)
	waitKey := submitCompletionDependent(t, ctx, runtime, key)
	previous := jobdb.ChapterRef{JobKey: key, Ordinal: request.Chapter.Ordinal}
	require.NoError(t, runtime.PutChapter(ctx, jobdb.PutChapterRequest{
		LeaseID: owner.LeaseID(), Ref: previous, Chapter: *request.Chapter, ArtifactUploads: request.ArtifactUploads,
	}))
	existingBlobs := completionBlobFiles(t, config)
	require.Len(t, existingBlobs, 1)
	request.Chapter.Ordinal++
	request.ArtifactUploads[0].Open = func() (io.ReadCloser, error) {
		return io.NopCloser(strings.NewReader("new result bytes")), nil
	}
	_, err := runtime.db.ExecContext(ctx, `CREATE TRIGGER fail_after_dependency_settlement AFTER DELETE ON jobdb_dependency_targets
		WHEN EXISTS (SELECT 1 FROM jobdb_dependency_waits WHERE tenant_id=OLD.tenant_id AND job_id=OLD.job_id AND wait_id=OLD.wait_id AND state='SATISFIED')
		BEGIN SELECT RAISE(FAIL, 'injected failure after settling wait'); END`)
	require.NoError(t, err)
	before := compatibilitySnapshot(t, runtime.db)
	require.ErrorContains(t, runtime.CompleteJobWithLeaseByID(ctx, key, owner.LeaseID(), "owner", request), "injected failure after settling wait")
	require.NoError(t, runtime.Close(ctx))
	reopened, err := NewFromConfig(ctx, config)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, reopened.Close(ctx)) })
	reopened.clock = func() time.Time { return now }
	require.Equal(t, before, compatibilitySnapshot(t, reopened.db))

	remainingBlobs := completionBlobFiles(t, config)
	require.Len(t, remainingBlobs, 1)
	require.Equal(t, existingBlobs[0].Name(), remainingBlobs[0].Name())
	requireCompletionArtifact(t, ctx, reopened, key, previous.Ordinal, "result bytes")
	_, err = reopened.db.ExecContext(ctx, "DROP TRIGGER fail_after_dependency_settlement")
	require.NoError(t, err)
	require.NoError(t, reopened.CompleteJobWithLeaseByID(ctx, key, owner.LeaseID(), "owner", request))
	requireCompletionArtifact(t, ctx, reopened, key, request.Chapter.Ordinal, "new result bytes")
	wait, err := reopened.GetDependencyWait(ctx, waitKey)
	require.NoError(t, err)
	require.Equal(t, jobdb.DependencySatisfied, wait.State)
}

func TestGuardedCompletionReusesDurableIdenticalChapter(t *testing.T) {
	ctx, runtime, _, key, owner, now, request := guardedCompletionFixture(t)
	ref := jobdb.ChapterRef{JobKey: key, Ordinal: request.Chapter.Ordinal}
	require.NoError(t, runtime.PutChapter(ctx, jobdb.PutChapterRequest{LeaseID: owner.LeaseID(), Ref: ref, Chapter: *request.Chapter, ArtifactUploads: request.ArtifactUploads}))
	chapter, err := runtime.GetChapter(ctx, ref)
	require.NoError(t, err)
	runtime.clock = func() time.Time { return now.Add(time.Minute) }
	replacement := claimCompletionLease(t, ctx, runtime, key, "replacement")
	request.ArtifactUploads = nil
	request.Chapter = &chapter
	wrong := chapter
	wrong.Artifacts = append([]jobdb.StoredArtifact(nil), chapter.Artifacts...)
	wrong.Artifacts[0].Size++
	mismatch := request
	mismatch.Chapter = &wrong
	require.ErrorIs(t, runtime.CompleteJobWithLeaseByID(ctx, key, replacement.LeaseID(), "replacement", mismatch), jobdb.ErrConflict)
	require.ErrorIs(t, runtime.CompleteJobWithLeaseByID(ctx, key, owner.LeaseID(), "owner", request), jobdb.ErrExecutionLeaseLost)
	require.NoError(t, runtime.CompleteJobWithLeaseByID(ctx, key, replacement.LeaseID(), "replacement", request))
	requireCommittedCompletion(t, ctx, runtime, key)
	var references int
	require.NoError(t, runtime.db.QueryRowContext(ctx, `SELECT count(*) FROM jobdb_chapter_artifacts WHERE anthology_id=? AND story_id=?`, key.TenantId, key.JobId).Scan(&references))
	require.Equal(t, 1, references)
}

func TestGuardedCompactCompletionExpiry(t *testing.T) {
	for _, boundary := range []string{"before acceptance", "after acceptance"} {
		t.Run(boundary, func(t *testing.T) {
			ctx, runtime, _, key, owner, now, request := guardedCompletionFixture(t)
			chapter := jobdb.PayloadFailureChapter(*request.Chapter, &jobdb.ChapterApplicationPayloadError{})
			request.Chapter, request.ArtifactUploads, request.ClientPayloadUpdate = &chapter, nil, nil
			clock := now
			runtime.clock = func() time.Time { return clock }
			if boundary == "before acceptance" {
				clock = now.Add(time.Minute)
				require.ErrorIs(t, runtime.CompleteJobWithLeaseByID(ctx, key, owner.LeaseID(), "owner", request), jobdb.ErrExecutionLeaseLost)
				requireNoCompletionWrites(t, ctx, runtime, key, owner.LeaseID())
				return
			}
			barrier := holdPublicGoalTransaction(t, runtime, "AFTER INSERT ON jobdb_chapter_chapters")
			done := make(chan error, 1)
			go func() { done <- runtime.CompleteJobWithLeaseByID(ctx, key, owner.LeaseID(), "owner", request) }()
			waitPublicGoalTransaction(t, barrier)
			clock = now.Add(time.Minute)
			close(barrier.release)
			require.NoError(t, <-done)
			row, err := runtime.loadJobRow(ctx, key)
			require.NoError(t, err)
			require.True(t, row.archivedAtNS.Valid)
			require.False(t, row.leaseID.Valid)
			require.Equal(t, "failed_app", row.completionStatus.String)
			stored, err := runtime.GetChapter(ctx, jobdb.ChapterRef{JobKey: key, Ordinal: 1})
			require.NoError(t, err)
			require.True(t, jobdb.ChapterPayloadFailure(stored))
		})
	}
}
