package sqlite

import (
	"context"
	"database/sql/driver"
	"fmt"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/celltest"
	"github.com/stretchr/testify/require"
	sqlitedriver "modernc.org/sqlite"
)

// Test-only SQL triggers hold an actual public operation inside its scheduler
// write transaction. No production callback or alternate transition path is used.
var publicGoalBarriers sync.Map
var publicGoalBarrierID atomic.Int64

type publicGoalBarrier struct {
	entered, release chan struct{}
	once             sync.Once
}

func init() {
	sqlitedriver.MustRegisterScalarFunction("jobdb_test_goal_barrier", 1, func(_ *sqlitedriver.FunctionContext, args []driver.Value) (driver.Value, error) {
		if value, ok := publicGoalBarriers.Load(args[0].(string)); ok {
			b := value.(*publicGoalBarrier)
			b.once.Do(func() { close(b.entered); <-b.release })
		}
		return int64(0), nil
	})
}
func holdPublicGoalTransaction(t *testing.T, r *Runtime, trigger string) *publicGoalBarrier {
	t.Helper()
	token := fmt.Sprint(publicGoalBarrierID.Add(1))
	b := &publicGoalBarrier{entered: make(chan struct{}), release: make(chan struct{})}
	publicGoalBarriers.Store(token, b)
	_, err := r.db.Exec(fmt.Sprintf("CREATE TRIGGER public_goal_barrier %s BEGIN SELECT jobdb_test_goal_barrier('%s'); END", trigger, token))
	require.NoError(t, err)
	t.Cleanup(func() {
		select {
		case <-b.release:
		default:
			close(b.release)
		}
		publicGoalBarriers.Delete(token)
	})
	return b
}
func waitPublicGoalTransaction(t *testing.T, b *publicGoalBarrier) {
	t.Helper()
	select {
	case <-b.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("public operation never reached transactional barrier")
	}
}

func publicGoalPair(t *testing.T) (context.Context, Config, *Runtime, *Runtime, jobdb.JobHandle) {
	t.Helper()
	ctx := celltest.Context(context.Background())
	cfg := Config{Projects: celltest.UnrestrictedProjects{}, DBPath: filepath.Join(t.TempDir(), "public-race.db")}
	a, err := NewFromConfig(ctx, cfg)
	require.NoError(t, err)
	t.Cleanup(func() { a.Close(ctx) })
	h, err := celltest.Submit(a, ctx, jobdb.SubmitJobRequest{Job: jobdb.SubmitJob{TenantId: "tenant", JobID: "origin", Cell: "work", CellRepo: "example.test/work", JobType: "work", Data: jobdb.NewTaskDataOrPanic(nil)}})
	require.NoError(t, err)
	b, err := NewFromConfig(ctx, cfg)
	require.NoError(t, err)
	t.Cleanup(func() { b.Close(ctx) })
	b.db.SetMaxOpenConns(1)
	_, err = b.db.Exec("PRAGMA busy_timeout=5")
	require.NoError(t, err)
	return ctx, cfg, a, b, h
}
func TestExactPublicationRejectsObsoleteInputDuringCommit(t *testing.T) {
	ctx, cfg, first, second, source := publicGoalPair(t)
	key := jobdb.JobKey{TenantId: source.JobKey.TenantId, JobId: "destination"}
	valid := jobdb.SubmitJobRequest{Job: jobdb.SubmitJob{TenantId: key.TenantId, JobID: key.JobId, Cell: source.Cell, CellRepo: source.CellRepo, JobType: "work", Data: jobdb.NewTaskDataOrPanic("winner")}}
	obsolete := valid
	obsolete.Job.GoalID = "private-retired-goal"
	obsolete.Job.Data = jobdb.NewTaskDataOrPanic("not published")
	barrier := holdPublicGoalTransaction(t, first, "AFTER INSERT ON jobdb_jobs WHEN NEW.job_id='destination'")
	type submission struct {
		handle jobdb.JobHandle
		err    error
	}
	done := make(chan submission, 1)
	go func() { handle, err := first.SubmitJob(ctx, valid); done <- submission{handle, err} }()
	waitPublicGoalTransaction(t, barrier)
	denied, err := second.SubmitJob(ctx, obsolete)
	require.ErrorIs(t, err, jobdb.ErrPrimaryGoalSelectionUnsupported)
	require.Empty(t, denied)
	close(barrier.release)
	result := <-done
	require.NoError(t, result.err)
	require.Equal(t, key, result.handle.JobKey)
	require.NoError(t, first.Close(ctx))
	require.NoError(t, second.Close(ctx))
	reopened, err := NewFromConfig(ctx, cfg)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, reopened.Close(ctx)) })
	before := compatibilitySnapshot(t, reopened.db)
	denied, err = reopened.SubmitJob(ctx, obsolete)
	require.ErrorIs(t, err, jobdb.ErrPrimaryGoalSelectionUnsupported)
	require.Empty(t, denied)
	retried, err := reopened.SubmitJob(ctx, valid)
	require.NoError(t, err)
	require.Equal(t, result.handle, retried)
	chapter, err := reopened.GetChapter(ctx, jobdb.ChapterRef{JobKey: key, Ordinal: 0})
	require.NoError(t, err)
	require.JSONEq(t, `"winner"`, string(chapter.Body.(jobdb.JobStartChapter).Input.Data))
	require.Equal(t, before, compatibilitySnapshot(t, reopened.db))
}
