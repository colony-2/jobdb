package sqlite

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/celltest"
	"github.com/colony-2/jobdb/pkg/jobdb/provider/goalstate"
	"github.com/colony-2/jobdb/pkg/jobdb/runtime/sqlite/internal/chapterstore/story"
	"github.com/stretchr/testify/require"
)

func openCreationFixture(t *testing.T) (context.Context, func() *Runtime, jobdb.Cell, jobdb.SubmitJobRequest) {
	t.Helper()
	ctx, cancel := context.WithTimeout(celltest.Context(context.Background()), 15*time.Second)
	t.Cleanup(cancel)
	config := Config{Projects: celltest.UnrestrictedProjects{}, DBPath: filepath.Join(t.TempDir(), "creation.db")}
	open := func() *Runtime {
		t.Helper()
		rt, err := NewFromConfig(ctx, config)
		require.NoError(t, err)
		t.Cleanup(func() { _ = rt.Close(context.Background()) })
		return rt
	}
	rt := open()
	cell, err := rt.CreateCell(ctx, jobdb.CreateCellRequest{TenantID: "tenant", Name: "test", Repo: "example.test/test"})
	require.NoError(t, err)
	require.NoError(t, rt.Close(ctx))
	return ctx, open, cell, jobdb.SubmitJobRequest{Job: jobdb.SubmitJob{TenantId: "tenant", JobID: "explicit", Cell: "test", JobType: "test", Data: jobdb.NewTaskDataOrPanic(map[string]int{"n": 1})}}
}

func creationPoll(t *testing.T, ctx context.Context, rt *Runtime, cells ...string) []jobdb.ExecutionLease {
	t.Helper()
	leases, err := rt.PollWork(ctx, jobdb.PollWorkRequest{TenantId: "tenant", WorkerID: "worker", Routes: []jobdb.Route{{JobType: "test"}}, CellNames: cells})
	require.NoError(t, err)
	return leases
}

func retireCreationCell(t *testing.T, ctx context.Context, rt *Runtime, cell jobdb.Cell) {
	t.Helper()
	retired, err := rt.RetireCell(ctx, jobdb.RetireCellRequest{CellKey: jobdb.CellKey{TenantID: cell.TenantID, CellID: cell.ID}, IfMatch: fmt.Sprintf("%q", cell.Revision)})
	require.NoError(t, err)
	require.Equal(t, jobdb.CellRetired, retired.State)
}

func TestSubmissionCreationRetryBoundaries(t *testing.T) {
	ctx, open, cell, req := openCreationFixture(t)
	req.Job.Data = jobdb.NewTaskDataOrPanic(map[string]int{"n": 1}, jobdb.NewArtifactFromBytes("input.txt", []byte("original")))
	rt, peer := open(), open()
	key := jobdb.JobKey{TenantId: req.Job.TenantId, JobId: req.Job.JobID}
	count := func(query string) int {
		t.Helper()
		var result int
		require.NoError(t, peer.db.QueryRowContext(ctx, query).Scan(&result))
		return result
	}
	exec := func(query string) {
		t.Helper()
		_, err := peer.db.ExecContext(ctx, query)
		require.NoError(t, err)
	}
	assertChangesRejected := func() {
		t.Helper()
		changed := req
		changed.Job.Data = jobdb.NewTaskDataOrPanic(map[string]int{"n": 2})
		_, err := peer.SubmitJob(ctx, changed)
		require.ErrorIs(t, err, jobdb.ErrExistingJobMismatch)
		changed = req
		changed.Job.Data = jobdb.NewTaskDataOrPanic(map[string]int{"n": 1}, jobdb.NewArtifactFromBytes("input.txt", []byte("changed")))
		_, err = peer.SubmitJob(ctx, changed)
		require.ErrorIs(t, err, jobdb.ErrExistingJobMismatch)
		changed = req
		at := time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC)
		changed.Job.AvailableAt = &at
		_, err = peer.SubmitJob(ctx, changed)
		require.ErrorIs(t, err, jobdb.ErrExistingJobMismatch)
	}
	exec(`CREATE TRIGGER fail_history BEFORE INSERT ON jobdb_chapter_chapters BEGIN SELECT RAISE(ABORT,'chapter fault'); END`)
	_, err := rt.SubmitJob(ctx, req)
	require.ErrorContains(t, err, "chapter fault")
	original, err := readCreation(ctx, peer.db, key)
	require.NoError(t, err)
	require.False(t, original.enabled)
	require.Len(t, original.hash, 64)
	require.Zero(t, count(`SELECT count(*) FROM jobdb_chapter_stories`))
	require.Empty(t, creationPoll(t, ctx, peer))
	_, err = peer.GetJob(ctx, key)
	require.ErrorIs(t, err, jobdb.ErrJobNotFound)
	_, err = (goalStore{ctx, peer.db}).ExactJob(key)
	require.ErrorIs(t, err, jobdb.ErrJobNotFound)
	assertChangesRejected()
	retireCreationCell(t, ctx, peer, cell)
	fresh := req
	fresh.Job.JobID = "new"
	_, err = peer.SubmitJob(ctx, fresh)
	require.ErrorIs(t, err, jobdb.ErrCellRetired)
	require.Equal(t, 1, count(`SELECT count(*) FROM jobdb_jobs`))
	require.NoError(t, rt.Close(ctx))
	rt = open()
	exec(`DROP TRIGGER fail_history; CREATE TRIGGER fail_enable BEFORE UPDATE OF creation_enabled ON jobdb_jobs WHEN NEW.creation_enabled=1 BEGIN SELECT RAISE(ABORT,'enable fault'); END`)
	_, err = rt.SubmitJob(ctx, req)
	require.ErrorContains(t, err, "enable fault")
	pending, err := readCreation(ctx, peer.db, key)
	require.NoError(t, err)
	require.Equal(t, original, pending)
	require.Equal(t, 1, count(`SELECT count(*) FROM jobdb_chapter_chapters`))
	require.Empty(t, creationPoll(t, ctx, peer, "test"))
	assertChangesRejected()
	exec(`DROP TRIGGER fail_enable`)
	require.NoError(t, rt.Close(ctx))
	rt = open()
	var peers sync.WaitGroup
	start := make(chan struct{})
	results := make([]jobdb.JobHandle, 2)
	failures := make([]error, 2)
	for index, runtime := range []*Runtime{rt, peer} {
		peers.Go(func() {
			<-start
			results[index], failures[index] = runtime.SubmitJob(ctx, req)
		})
	}
	close(start)
	peers.Wait()
	for index := range results {
		require.NoError(t, failures[index])
		require.Equal(t, original.handle, results[index])
	}
	assertChangesRejected()
	require.Equal(t, 1, count(`SELECT count(*) FROM jobdb_jobs WHERE creation_enabled=1`))
	require.Equal(t, 1, count(`SELECT count(*) FROM jobdb_chapter_chapters`))
	require.Zero(t, count(`SELECT count(*) FROM jobdb_job_preparations`))
	require.Equal(t, 1, count(`SELECT count(*) FROM jobdb_chapter_artifacts`))
	require.Zero(t, count(`SELECT count(*) FROM jobdb_submission_receipts`))
	leases := creationPoll(t, ctx, peer, "test")
	require.Len(t, leases, 1)
	require.Equal(t, key, leases[0].Job().JobKey)
}

func TestSubmissionCreationGeneratedOrphan(t *testing.T) {
	ctx, open, _, req := openCreationFixture(t)
	rt, peer := open(), open()
	req.Job.JobID = ""
	_, err := peer.db.Exec(`CREATE TRIGGER deny_scheduler_insert BEFORE INSERT ON jobdb_jobs BEGIN SELECT RAISE(ABORT,'scheduler fault'); END`)
	require.NoError(t, err)
	_, err = rt.SubmitJob(ctx, req)
	require.ErrorContains(t, err, "scheduler fault")
	var orphan string
	require.NoError(t, peer.db.QueryRow(`SELECT story_id FROM jobdb_chapter_chapters WHERE ordinal=0`).Scan(&orphan))
	var jobs int
	require.NoError(t, peer.db.QueryRow(`SELECT count(*) FROM jobdb_jobs`).Scan(&jobs))
	require.Zero(t, jobs)
	_, err = peer.db.Exec(`DROP TRIGGER deny_scheduler_insert`)
	require.NoError(t, err)
	require.NoError(t, rt.Close(ctx))
	rt = open()
	h, err := rt.SubmitJob(ctx, req)
	require.NoError(t, err)
	require.NotEqual(t, orphan, h.JobKey.JobId)
	var count int
	require.NoError(t, peer.db.QueryRow(`SELECT count(*) FROM jobdb_chapter_chapters`).Scan(&count))
	require.Equal(t, 2, count)
}

func TestSubmissionCreationRejectsUnboundLegacyHistory(t *testing.T) {
	ctx, open, _, req := openCreationFixture(t)
	rt := open()
	key := story.Key{AnthologyID: req.Job.TenantId, StoryID: req.Job.JobID}
	_, err := rt.chapterStore.CreateStory(chapterContext(ctx), key, story.CreateOptions{})
	require.NoError(t, err)
	_, err = rt.SubmitJob(ctx, req)
	require.ErrorIs(t, err, jobdb.ErrExistingJobMismatch)
	st, err := rt.chapterStore.Story(chapterContext(ctx), key)
	require.NoError(t, err)
	require.Zero(t, st.ChapterCount())
	require.Empty(t, creationPoll(t, ctx, rt))
}

type creationCleanupBarrier struct {
	jobdb.Artifact
	ctx     context.Context
	reached chan struct{}
	release chan struct{}
}

func (barrier creationCleanupBarrier) Cleanup() error {
	close(barrier.reached)
	select {
	case <-barrier.release:
	case <-barrier.ctx.Done():
	}
	return barrier.Artifact.Cleanup()
}

func TestSubmissionCreationGeneratedRetirementBeforePublication(t *testing.T) {
	ctx, open, cell, req := openCreationFixture(t)
	runtime, peer := open(), open()
	req.Job.JobID = ""
	barrier := creationCleanupBarrier{Artifact: jobdb.NewArtifactFromBytes("input.txt", []byte("original")), ctx: ctx, reached: make(chan struct{}), release: make(chan struct{})}
	req.Job.Data = jobdb.NewTaskDataOrPanic(1, barrier)
	result := make(chan error, 1)
	go func() { _, err := runtime.SubmitJob(ctx, req); result <- err }()
	select {
	case <-barrier.reached:
	case err := <-result:
		t.Fatalf("creation stopped before committing chapter zero: %v", err)
	case <-ctx.Done():
		t.Fatal("creation did not commit chapter zero")
	}
	defer close(barrier.release)
	var orphan string
	require.NoError(t, peer.db.QueryRowContext(ctx, `SELECT story_id FROM jobdb_chapter_chapters WHERE ordinal=0`).Scan(&orphan))
	retireCreationCell(t, ctx, peer, cell)
	barrier.release <- struct{}{}
	require.ErrorIs(t, <-result, jobdb.ErrCellRetired)
	_, err := peer.GetJob(ctx, jobdb.JobKey{TenantId: "tenant", JobId: orphan})
	require.ErrorIs(t, err, jobdb.ErrJobNotFound)
	var count int
	require.NoError(t, peer.db.QueryRowContext(ctx, `SELECT count(*) FROM jobdb_jobs`).Scan(&count))
	require.Zero(t, count)
	require.Empty(t, creationPoll(t, ctx, peer))
}

func TestSubmissionCreationFormat16Upgrade(t *testing.T) {
	ctx, open, _, req := openCreationFixture(t)
	runtime := open()
	handle, err := runtime.SubmitJob(ctx, req)
	require.NoError(t, err)
	legacy := req
	legacy.Job.JobID = "pending-format16"
	prep, err := goalstate.SubmitPreparation(ctx, legacy, "")
	require.NoError(t, err)
	reserved, err := runtime.PrepareJob(ctx, prep)
	require.NoError(t, err)
	require.False(t, reserved.Published)
	var path string
	require.NoError(t, runtime.db.QueryRow(`SELECT file FROM pragma_database_list WHERE name='main'`).Scan(&path))
	_, err = runtime.db.Exec(`DROP VIEW jobdb_enabled_jobs;
		ALTER TABLE jobdb_jobs DROP COLUMN creation_enabled;
		ALTER TABLE jobdb_jobs DROP COLUMN creation_hash;
		ALTER TABLE jobdb_jobs DROP COLUMN creation_facts;
		ALTER TABLE jobdb_jobs DROP COLUMN creation_handoff_outcome;
		PRAGMA user_version=16;`)
	require.NoError(t, err)
	backup := retirementBackup(t, runtime.db)
	columns := compatibilityJobColumns(t, runtime.db)
	baseline := compatibilitySnapshot(t, runtime.db, columns...)
	require.NoError(t, runtime.Close(ctx))
	_, err = NewFromConfig(ctx, Config{Projects: celltest.UnrestrictedProjects{}, DBPath: path})
	require.ErrorIs(t, err, ErrMigrationRequired)
	plan, err := CheckGoalRetirement(ctx, path)
	require.NoError(t, err)
	require.Equal(t, retiredGoalFormat, plan.SourceFormat)
	require.Equal(t, currentFormat, plan.TargetFormat)
	require.Equal(t, "READY", plan.Verdict)
	_, err = RetireGoals(ctx, path, RetirementOptions{Backup: backup.Backup})
	require.ErrorContains(t, err, "all writers are stopped")
	report, err := RetireGoals(ctx, path, backup)
	require.NoError(t, err)
	require.Equal(t, currentFormat, report.CommittedFormat)
	runtime = open()
	require.Equal(t, baseline, compatibilitySnapshot(t, runtime.db, columns...))
	leases := creationPoll(t, ctx, runtime)
	require.Len(t, leases, 1)
	require.Equal(t, handle.JobKey, leases[0].Job().JobKey)
	_, err = runtime.db.Exec(`CREATE TRIGGER fail_legacy_publish BEFORE INSERT ON jobdb_jobs WHEN NEW.job_id='pending-format16' BEGIN SELECT RAISE(ABORT,'publish fault'); END`)
	require.NoError(t, err)
	_, err = runtime.SubmitJob(ctx, legacy)
	require.ErrorContains(t, err, "publish fault")
	_, err = runtime.db.Exec(`DROP TRIGGER fail_legacy_publish`)
	require.NoError(t, err)
	changed := legacy
	changed.Job.Data = jobdb.NewTaskDataOrPanic("changed")
	_, err = runtime.SubmitJob(ctx, changed)
	require.ErrorIs(t, err, jobdb.ErrExistingJobMismatch)
	resumed, err := runtime.SubmitJob(ctx, legacy)
	require.NoError(t, err)
	require.Equal(t, reserved.Target.Handle(reserved.Key), resumed)
	replayed, err := runtime.SubmitJob(ctx, legacy)
	require.NoError(t, err)
	require.Equal(t, resumed, replayed)
}

func TestSubmissionCreationRejectsIncompatibleFormat16(t *testing.T) {
	ctx, open, _, _ := openCreationFixture(t)
	runtime := open()
	var path string
	require.NoError(t, runtime.db.QueryRow("SELECT file FROM pragma_database_list WHERE name='main'").Scan(&path))
	_, err := runtime.db.Exec(`DROP TABLE jobdb_job_preparations; DROP TABLE jobdb_restart_sources; PRAGMA user_version=16;`)
	require.NoError(t, err)
	backup := retirementBackup(t, runtime.db)
	require.NoError(t, runtime.Close(ctx))
	before, err := os.ReadFile(path)
	require.NoError(t, err)
	plan, err := CheckGoalRetirement(ctx, path)
	require.ErrorIs(t, err, ErrGoalMigrationBlocked)
	require.Equal(t, "BLOCKED", plan.Verdict)
	_, err = RetireGoals(ctx, path, backup)
	require.ErrorIs(t, err, ErrGoalMigrationBlocked)
	_, err = NewFromConfig(ctx, Config{DBPath: path})
	require.ErrorIs(t, err, ErrMigrationRequired)
	after, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, before, after)
	raw, err := sql.Open(sqliteDriverName, path)
	require.NoError(t, err)
	t.Cleanup(func() { _ = raw.Close() })
	var version int
	require.NoError(t, raw.QueryRow("PRAGMA user_version").Scan(&version))
	require.Equal(t, retiredGoalFormat, version)
}

func TestSubmissionCreationMalformedArtifactsLeaveNoReservation(t *testing.T) {
	ctx, open, _, req := openCreationFixture(t)
	runtime := open()
	artifact := jobdb.NewArtifactFromBytes("duplicate", []byte("x"))
	for _, artifacts := range [][]jobdb.Artifact{{nil}, {artifact, artifact}} {
		req.Job.Data = jobdb.NewTaskDataOrPanic(nil, artifacts...)
		_, err := runtime.SubmitJob(ctx, req)
		require.ErrorContains(t, err, "artifact")
	}
	for _, table := range []string{"jobdb_jobs", "jobdb_chapter_stories"} {
		var count int
		require.NoError(t, runtime.db.QueryRow(`SELECT count(*) FROM `+table).Scan(&count))
		require.Zero(t, count)
	}
}
