package cli

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/celltest"
	"github.com/colony-2/jobdb/pkg/jobdb/runtime/remote"
	"github.com/colony-2/jobdb/pkg/jobdb/runtime/sqlite"
	"github.com/stretchr/testify/require"
)

func TestExactJobDetailPreservesHistoricalTerminalFailure(t *testing.T) {
	ctx := celltest.Context(context.Background())
	path := filepath.Join(t.TempDir(), "legacy.db")
	database, err := sql.Open("sqlite", path)
	require.NoError(t, err)
	fixture, err := os.ReadFile(filepath.Join("..", "runtime", "sqlite", "testdata", "goal-runtime-11.sql"))
	require.NoError(t, err)
	_, err = database.Exec(string(fixture))
	require.NoError(t, err)
	backup := filepath.Join(t.TempDir(), "backup.db")
	_, err = database.Exec("VACUUM INTO ?", backup)
	require.NoError(t, err)
	require.NoError(t, database.Close())
	report, err := sqlite.RetireGoals(ctx, path, sqlite.RetirementOptions{Backup: backup, WritersStopped: true})
	require.NoError(t, err, "%+v", report.Issues)
	database, err = sql.Open("sqlite", path)
	require.NoError(t, err)
	var id string
	var snapshot []byte
	require.NoError(t, database.QueryRow(`SELECT job_id,goal_failure FROM jobdb_jobs WHERE tenant_id='tenant' AND record_kind=?`, jobdb.JobRecordMigratedGoalFailure).Scan(&id, &snapshot))
	require.NoError(t, database.Close())
	backend, err := sqlite.NewFromConfig(ctx, sqlite.Config{Projects: celltest.UnrestrictedProjects{}, DBPath: path})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, backend.Close(ctx)) })
	server := httptest.NewServer(celltest.Handler(remote.NewServer(backend)))
	t.Cleanup(server.Close)
	for _, selector := range []string{"--project", "--tenant"} {
		command := newRootCmd()
		var out bytes.Buffer
		command.SetOut(&out)
		command.SetArgs([]string{"jobs", "get", selector, "tenant", "--url", server.URL, id})
		require.NoError(t, command.ExecuteContext(ctx))
		var detail struct {
			RecordKind      jobdb.JobRecordKind
			TerminalFailure json.RawMessage
		}
		require.NoError(t, json.Unmarshal(out.Bytes(), &detail))
		require.Equal(t, jobdb.JobRecordMigratedGoalFailure, detail.RecordKind)
		require.JSONEq(t, string(snapshot), string(detail.TerminalFailure))
	}
}
