package remote

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/celltest"
	"github.com/colony-2/jobdb/pkg/jobdb/runtime/sqlite"
	"github.com/stretchr/testify/require"
)

func TestPinnedHTTPRetryAfterRetirement(t *testing.T) {
	ctx := celltest.Context(context.Background())
	dbPath := loadLegacyHTTPFixture(t)
	var captures []struct {
		Method    string
		Path      string
		Body      json.RawMessage
		Committed jobdb.JobKey
	}
	wire, err := os.ReadFile("testdata/retirement-response-loss.json")
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(wire, &captures))
	require.Len(t, captures, 3)
	backend := retireConsumerFixture(t, ctx, dbPath)
	application := NewServer(backend)
	server := httptest.NewServer(celltest.Handler(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		ctx := jobdb.WithJobReadAuthorizer(request.Context(), func(context.Context, jobdb.JobKey) error { return nil })
		application.ServeHTTP(writer, request.WithContext(ctx))
	})))
	t.Cleanup(server.Close)
	client, err := New(server.URL, server.Client())
	require.NoError(t, err)
	database, err := sql.Open("sqlite", dbPath)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, database.Close()) })
	connection, err := database.Conn(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, connection.Close()) })
	version := func() int {
		var version int
		require.NoError(t, connection.QueryRowContext(ctx, `PRAGMA data_version`).Scan(&version))
		return version
	}
	baseline := version()
	for index, captured := range captures {
		before, err := client.ListChapters(ctx, jobdb.ListChaptersRequest{JobKey: captured.Committed})
		require.NoError(t, err)
		require.NotEmpty(t, before)
		req, err := http.NewRequestWithContext(ctx, captured.Method, server.URL+captured.Path, bytes.NewReader(captured.Body))
		require.NoError(t, err)
		req.Header.Set("Content-Type", "application/json")
		response, err := server.Client().Do(req)
		require.NoError(t, err)
		body, err := io.ReadAll(response.Body)
		require.NoError(t, err)
		require.NoError(t, response.Body.Close())
		require.Equal(t, http.StatusOK, response.StatusCode, "%s", body)
		require.NotContains(t, string(body), "restartSource")
		require.NotContains(t, string(body), "goalId")
		var handle jobdb.JobHandle
		require.NoError(t, json.Unmarshal(body, &handle))
		require.Equal(t, captured.Committed, handle.JobKey)
		after, err := client.ListChapters(ctx, jobdb.ListChaptersRequest{JobKey: handle.JobKey})
		require.NoError(t, err)
		require.Equal(t, before, after)
		detail, err := client.GetJob(ctx, handle.JobKey)
		require.NoError(t, err)
		if index == 0 {
			require.Nil(t, detail.RestartSource)
			require.Len(t, after[0].Artifacts, 1)
			artifact := after[0].Artifacts[0]
			require.Equal(t, "retained.bin", artifact.Name)
			reader, err := client.OpenArtifact(ctx, jobdb.ArtifactRef{JobKey: handle.JobKey, Ordinal: after[0].Ordinal, Name: artifact.Name, Digest: artifact.Digest})
			require.NoError(t, err)
			stream, err := reader.Open()
			require.NoError(t, err)
			content, err := io.ReadAll(stream)
			require.NoError(t, err)
			require.NoError(t, stream.Close())
			require.Equal(t, []byte("old-response artifact\x00"), content)
		} else {
			require.Equal(t, &captures[index-1].Committed, detail.RestartSource)
		}
	}
	for table, expected := range map[string]int{"jobdb_jobs": 3, "jobdb_goal_preparations": 3, "jobdb_job_preparations": 0, "jobdb_restart_sources": 2} {
		var count int
		require.NoError(t, connection.QueryRowContext(ctx, `SELECT count(*) FROM `+table).Scan(&count))
		require.Equal(t, expected, count, table)
	}
	require.Equal(t, baseline, version(), "retries and reads must not commit any writes")
}

func loadLegacyHTTPFixture(t *testing.T) string {
	t.Helper()
	return loadLegacyConsumerFixture(t, "testdata/retirement-response-loss.sql")
}

func loadLegacyConsumerFixture(t *testing.T, fixturePath string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "capture.db")
	database, err := sql.Open("sqlite", path)
	require.NoError(t, err)
	fixture, err := os.ReadFile(fixturePath)
	require.NoError(t, err)
	_, err = database.Exec(string(fixture))
	require.NoError(t, err)
	require.NoError(t, database.Close())
	return path
}

func TestExactSubmissionRetryAfterCommittedResponseLoss(t *testing.T) {
	for _, kind := range []string{"toy", "sqlite", "sqlite-upgraded"} {
		for _, variant := range []string{"ordinary-explicit", "restart-explicit", "restart-request"} {
			t.Run(kind+"/"+variant, func(t *testing.T) {
				ctx := celltest.Context(context.Background())
				var backend jobdb.ConsumerRuntime
				if kind == "sqlite-upgraded" {
					backend = upgradedConsumerBackend(t, ctx)
				} else {
					backend = consumerBackend(t, kind)
				}
				source, err := celltest.Submit(backend, ctx, consumerSubmission("source"))
				require.NoError(t, err)
				list := jobdb.ListJobsRequest{TenantIds: []string{source.JobKey.TenantId}}
				prior, err := backend.ListJobs(ctx, list)
				require.NoError(t, err)
				server := httptest.NewServer(celltest.Handler(NewServer(backend)))
				t.Cleanup(server.Close)
				lost := errors.New("transport interrupted after publication")
				var committed jobdb.JobHandle
				drop := true
				transport := projectTestTransport(func(request *http.Request) (*http.Response, error) {
					response, err := server.Client().Transport.RoundTrip(request)
					if err != nil || !drop {
						return response, err
					}
					drop = false
					if response.StatusCode != http.StatusOK {
						return response, nil
					}
					defer response.Body.Close()
					if err := json.NewDecoder(response.Body).Decode(&committed); err != nil {
						return nil, err
					}
					return nil, lost
				})
				client, err := NewProjectRuntime(server.URL, &http.Client{Transport: transport})
				require.NoError(t, err)
				ordinary := consumerSubmission("destination")
				restart := jobdb.SubmitRestartJobRequest{Job: jobdb.SubmitRestartJob{PriorJobKey: source.JobKey, Cell: "work"}}
				if variant == "restart-request" {
					restart.RequestID = "one-restart"
				} else {
					restart.Job.JobID = "destination"
				}
				submit := func() (jobdb.JobHandle, error) {
					if variant == "ordinary-explicit" {
						return client.SubmitJob(ctx, ordinary)
					}
					return client.SubmitRestartJob(ctx, restart)
				}
				first, err := submit()
				require.ErrorIs(t, err, lost)
				require.Empty(t, first)
				// The response was captured on the project wire; bind the captured ID
				// to the request's already established tenant for the direct check.
				committed.JobKey.TenantId = source.JobKey.TenantId
				require.NotEmpty(t, committed.JobKey.JobId)
				require.NotEqual(t, source.JobKey, committed.JobKey)
				before, err := backend.ListChapters(ctx, jobdb.ListChaptersRequest{JobKey: committed.JobKey})
				require.NoError(t, err)
				require.NotEmpty(t, before)
				retried, err := submit()
				require.NoError(t, err)
				require.Equal(t, committed, retried)
				after, err := backend.ListChapters(ctx, jobdb.ListChaptersRequest{JobKey: committed.JobKey})
				require.NoError(t, err)
				require.Equal(t, before, after)
				page, err := backend.ListJobs(ctx, list)
				require.NoError(t, err)
				require.Len(t, page.Jobs, len(prior.Jobs)+1)
			})
		}
	}
}

func upgradedConsumerBackend(t *testing.T, ctx context.Context) *sqlite.Runtime {
	t.Helper()
	path := loadLegacyConsumerFixture(t, "../sqlite/testdata/retirement-format-15-restarts.sql")
	return retireConsumerFixture(t, ctx, path)
}

func retireConsumerFixture(t *testing.T, ctx context.Context, path string) *sqlite.Runtime {
	t.Helper()
	backup := filepath.Join(t.TempDir(), "backup.db")
	database, err := sql.Open("sqlite", path)
	require.NoError(t, err)
	_, err = database.Exec("VACUUM INTO ?", backup)
	require.NoError(t, err)
	require.NoError(t, database.Close())
	report, err := sqlite.RetireGoals(ctx, path, sqlite.RetirementOptions{Backup: backup, WritersStopped: true})
	require.NoError(t, err, "%+v", report.Issues)
	backend, err := sqlite.NewFromConfig(ctx, sqlite.Config{Projects: celltest.UnrestrictedProjects{}, DBPath: path})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, backend.Close(ctx)) })
	return backend
}
