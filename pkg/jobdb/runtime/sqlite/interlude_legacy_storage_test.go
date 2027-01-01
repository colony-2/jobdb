package sqlite

import (
	"database/sql"
	"path/filepath"
	"testing"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/celltest"
	"github.com/stretchr/testify/require"
)

func TestInterludeReadsLeaveLegacySQLiteStateUntouched(t *testing.T) {
	ctx := celltest.Context(t.Context())
	config := Config{DBPath: filepath.Join(t.TempDir(), "interludes.sqlite"), Projects: celltest.UnrestrictedProjects{}}
	backend, err := NewFromConfig(ctx, config)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, backend.Close(ctx)) })
	job, err := celltest.Submit(backend, ctx, jobdb.SubmitJobRequest{Job: jobdb.SubmitJob{TenantId: "c2", JobType: "interludes", Cell: "test", CellRepo: "example.test/test", Data: jobdb.NewTaskDataOrPanic(1)}})
	require.NoError(t, err)
	lease, err := backend.GetJobLease(ctx, jobdb.GetJobLeaseRequest{JobKey: job.JobKey, WorkerID: "worker", Routes: []jobdb.Route{{JobType: "interludes"}}, LeaseDuration: time.Minute})
	require.NoError(t, err)
	require.NotNil(t, lease)
	anchor := int64(0)
	_, err = backend.AppendChapter(ctx, jobdb.AppendChapterRequest{Kind: jobdb.ChapterInterlude, Interlude: &jobdb.AppendInterludeRequest{JobKey: job.JobKey, Anchor: &anchor, RetryKey: "retained", Audience: jobdb.InterludeHumanOnly}})
	require.NoError(t, err)
	read := func(runtime *Runtime) {
		t.Helper()
		access := jobdb.InterludeTaskAccess{JobKey: job.JobKey, LeaseID: lease.LeaseID(), WorkerID: "worker"}
		snapshot, err := runtime.InterludeStartup(ctx, access)
		require.NoError(t, err)
		page, err := runtime.ListStartupInterludes(ctx, access, snapshot, 0, 0)
		require.NoError(t, err)
		require.Len(t, page.Comments, 1)
		require.Equal(t, jobdb.InterludeHumanOnly, page.Comments[0].Audience)
	}
	read(backend)
	const definition = `SELECT sql FROM sqlite_schema WHERE type='table' AND name='jobdb_comment_invocations'`
	var schema string
	require.ErrorIs(t, backend.db.QueryRowContext(ctx, definition).Scan(&schema), sql.ErrNoRows)
	const legacySchema = `CREATE TABLE jobdb_comment_invocations (
		tenant_id TEXT NOT NULL, job_id TEXT NOT NULL, namespace TEXT NOT NULL,
		lease_id TEXT NOT NULL, worker_id TEXT NOT NULL, invocation_id TEXT NOT NULL,
		expires_at_ns INTEGER NOT NULL,
		PRIMARY KEY (tenant_id,job_id,namespace,lease_id,worker_id,invocation_id),
		FOREIGN KEY (tenant_id,job_id) REFERENCES jobdb_jobs(tenant_id,job_id) ON DELETE CASCADE
	) WITHOUT ROWID`
	_, err = backend.db.ExecContext(ctx, legacySchema)
	require.NoError(t, err)
	_, err = backend.db.ExecContext(ctx, `INSERT INTO jobdb_comment_invocations VALUES (?,?,?,?,?,?,?)`, job.JobKey.TenantId, job.JobKey.JobId, "old-signer", lease.LeaseID(), "worker", "old-invocation", 1)
	require.NoError(t, err)
	require.NoError(t, backend.Close(ctx))
	reopened, err := NewFromConfig(ctx, config)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, reopened.Close(ctx)) })
	read(reopened)
	require.NoError(t, reopened.db.QueryRowContext(ctx, definition).Scan(&schema))
	require.Equal(t, legacySchema, schema)
	var count int
	require.NoError(t, reopened.db.QueryRowContext(ctx, `SELECT count(*) FROM jobdb_comment_invocations`).Scan(&count))
	require.Equal(t, 1, count)
	var expiry int64
	require.NoError(t, reopened.db.QueryRowContext(ctx, `SELECT expires_at_ns FROM jobdb_comment_invocations WHERE tenant_id=? AND job_id=? AND namespace=? AND lease_id=? AND worker_id=? AND invocation_id=?`, job.JobKey.TenantId, job.JobKey.JobId, "old-signer", lease.LeaseID(), "worker", "old-invocation").Scan(&expiry))
	require.EqualValues(t, 1, expiry)
}
