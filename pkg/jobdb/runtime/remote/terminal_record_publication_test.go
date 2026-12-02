package remote

import (
	"context"
	"database/sql"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/celltest"
	"github.com/colony-2/jobdb/pkg/jobdb/runtime/sqlite"
	"github.com/colony-2/jobdb/pkg/jobdb/runtimetest"
	"github.com/stretchr/testify/require"
)

func TestMigratedSQLiteFailureHTTPInspection(t *testing.T) {
	ctx := runtimetest.PrimaryGoalContext(context.Background())
	path := filepath.Join(t.TempDir(), "legacy.db")
	db, err := sql.Open("sqlite", path)
	require.NoError(t, err)
	fixture, err := os.ReadFile(filepath.Join("..", "sqlite", "testdata", "goal-runtime-11.sql"))
	require.NoError(t, err)
	_, err = db.Exec(string(fixture))
	require.NoError(t, err)
	require.NoError(t, db.Close())
	_, err = sqlite.MigrateGoals(ctx, path)
	require.NoError(t, err)
	db, err = sql.Open("sqlite", path)
	require.NoError(t, err)
	key := jobdb.JobKey{TenantId: "tenant"}
	var savedFailure []byte
	require.NoError(t, db.QueryRow(`SELECT job_id,goal_failure FROM jobdb_jobs WHERE tenant_id=? AND record_kind=?`, key.TenantId, jobdb.JobRecordMigratedGoalFailure).Scan(&key.JobId, &savedFailure))
	backup := filepath.Join(filepath.Dir(path), "format-15-backup.db")
	_, err = db.Exec(`VACUUM INTO ?`, backup)
	require.NoError(t, err)
	require.NoError(t, db.Close())
	report, err := sqlite.RetireGoals(ctx, path, sqlite.RetirementOptions{Backup: backup, WritersStopped: true})
	require.NoError(t, err, "%+v", report.Issues)
	backend, err := sqlite.NewFromConfig(ctx, sqlite.Config{Projects: celltest.UnrestrictedProjects{}, DBPath: path})
	require.NoError(t, err)
	defer backend.Close(ctx)
	application := NewServer(backend)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		application.ServeHTTP(w, r.WithContext(runtimetest.PrimaryGoalContext(r.Context())))
	}))
	defer server.Close()
	rt, err := New(server.URL, server.Client())
	require.NoError(t, err)
	source := jobdb.JobKey{TenantId: "tenant", JobId: "source"}
	legacy, err := rt.GetJob(ctx, source)
	require.NoError(t, err)
	require.Equal(t, "failed_app", legacy.CompletionStatus)
	chapter, err := rt.GetChapter(ctx, jobdb.ChapterRef{JobKey: source, Ordinal: 1})
	require.NoError(t, err)
	require.Equal(t, int64(1), chapter.Ordinal)
	artifact, err := rt.OpenArtifact(ctx, jobdb.ArtifactRef{JobKey: source, Ordinal: 0, Name: "saved.bin"})
	require.NoError(t, err)
	reader, err := artifact.Open()
	require.NoError(t, err)
	contents, err := io.ReadAll(reader)
	require.NoError(t, reader.Close())
	require.NoError(t, err)
	require.Equal(t, []byte("legacy artifact\x00"), contents)
	require.Regexp(t, `^C2[0-9A-Za-z]{27}$`, key.JobId)
	info, err := rt.GetJob(ctx, key)
	require.NoError(t, err)
	require.Equal(t, jobdb.JobRecordMigratedGoalFailure, info.RecordKind)
	failure, err := json.Marshal(info.TerminalFailure)
	require.NoError(t, err)
	require.JSONEq(t, string(savedFailure), string(failure))
	require.Nil(t, info.NextRoute)
	data, err := info.Data.GetData()
	require.Nil(t, data)
	require.ErrorIs(t, err, jobdb.ErrGoalFailed)
	require.ErrorIs(t, err, jobdb.ErrJobFailed)
	run, err := jobdb.GetJobRun(ctx, rt, jobdb.GetJobRunRequest{JobKey: key, IncludeInputs: true, IncludeOutputs: true, IncludeArtifacts: true})
	require.NoError(t, err)
	require.Empty(t, run.Attempts)
	require.Empty(t, run.Execution)
	require.Zero(t, run.Start)
	output, err := run.GetOutput(nil, "tenant")
	require.Nil(t, output)
	require.ErrorIs(t, err, jobdb.ErrGoalFailed)
	chapters, err := rt.ListChapters(ctx, jobdb.ListChaptersRequest{JobKey: key})
	require.NoError(t, err)
	require.Empty(t, chapters)
	list, err := rt.ListJobs(ctx, jobdb.ListJobsRequest{TenantIds: []string{"tenant"}, JobKeys: []jobdb.JobKey{key}})
	require.NoError(t, err)
	require.Len(t, list.Jobs, 1)
	require.Equal(t, info.TerminalFailure, list.Jobs[0].TerminalFailure)
	_, err = rt.SubmitRestartJob(ctx, jobdb.SubmitRestartJobRequest{Job: jobdb.SubmitRestartJob{JobID: "must-reject", PriorJobKey: key, Cell: info.Cell, CellRepo: info.CellRepo}})
	require.ErrorIs(t, err, jobdb.ErrJobRecordOperationUnsupported)
	t.Run("obsolete-receipts", func(t *testing.T) {
		assertMigratedReceiptsRejected(t, ctx, path, server, rt)
	})
}

func assertMigratedReceiptsRejected(t *testing.T, ctx context.Context, path string, server *httptest.Server, runtime *Runtime) {
	t.Helper()
	database, err := sql.Open("sqlite", path)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, database.Close()) })
	connection, err := database.Conn(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, connection.Close()) })
	var goal, restartID string
	require.NoError(t, connection.QueryRowContext(ctx, `SELECT goal_id FROM jobdb_submission_receipts WHERE tenant_id='tenant' AND job_id='selected'`).Scan(&goal))
	require.NoError(t, connection.QueryRowContext(ctx, `SELECT job_id FROM jobdb_goal_preparations JOIN jobdb_jobs USING(tenant_id,job_id) WHERE tenant_id='tenant' AND request_id='recover' AND share_goal=1`).Scan(&restartID))
	version := func() int64 {
		var dataVersion int64
		require.NoError(t, connection.QueryRowContext(ctx, `PRAGMA data_version`).Scan(&dataVersion))
		return dataVersion
	}
	before := version()
	request := jobdb.SubmitRestartJobRequest{RequestID: "recover", Job: jobdb.SubmitRestartJob{Cell: "work", PriorJobKey: jobdb.JobKey{TenantId: "tenant", JobId: "source"}, ShareGoal: true}}
	handle, err := runtime.SubmitRestartJob(ctx, request)
	require.ErrorIs(t, err, jobdb.ErrJobGoalSemanticsUnsupported)
	require.Empty(t, handle)
	request.Job.ShareGoal = false
	handle, err = runtime.SubmitRestartJob(ctx, request)
	require.Error(t, err)
	require.Empty(t, handle)
	for _, scope := range []string{"tenants", "projects"} {
		send := func(method, route, body, code string) string {
			t.Helper()
			req, err := http.NewRequestWithContext(ctx, method, server.URL+"/v1/"+scope+"/tenant"+route, strings.NewReader(body))
			require.NoError(t, err)
			req.Header.Set("Content-Type", "application/json")
			response, err := server.Client().Do(req)
			require.NoError(t, err)
			raw, err := io.ReadAll(response.Body)
			require.NoError(t, err)
			require.NoError(t, response.Body.Close())
			var rejection struct{ Code string }
			require.NoError(t, json.Unmarshal(raw, &rejection), "%s %s: status=%d body=%s", method, req.URL, response.StatusCode, raw)
			require.Equal(t, code, rejection.Code, "%s %s: %s", method, req.URL, raw)
			require.NotContains(t, string(raw), "jobKey")
			require.NotContains(t, string(raw), goal)
			return string(raw)
		}
		selected := `{"job":{"cell":"work","jobType":"work","goalId":"` + goal + `"}}`
		require.Equal(t, send(http.MethodPut, "/jobs/missing", selected, "primary_goal_selection_unsupported"), send(http.MethodPut, "/jobs/selected", selected, "primary_goal_selection_unsupported"))
		shared := `{"job":{"cell":"work","lastStepToKeep":0,"priorJobKey":{"tenantId":"tenant","jobId":"source"},"shareGoal":true},"requestId":"recover"}`
		if scope == "projects" {
			shared = strings.Replace(shared, `"tenantId"`, `"projectId"`, 1)
		}
		require.Equal(t, send(http.MethodPost, "/jobs/restarts", strings.Replace(shared, `"recover"`, `"missing"`, 1), "job_goal_semantics_unsupported"), send(http.MethodPost, "/jobs/restarts", shared, "job_goal_semantics_unsupported"))
		require.Equal(t, send(http.MethodPut, "/jobs/missing/restart", shared, "job_goal_semantics_unsupported"), send(http.MethodPut, "/jobs/"+restartID+"/restart", shared, "job_goal_semantics_unsupported"))
	}
	require.Equal(t, before, version())
}
