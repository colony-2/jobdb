package remote

import (
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"testing"

	"github.com/colony-2/jobdb/pkg/jobdb/celltest"
	"github.com/colony-2/jobdb/pkg/jobdb/runtime/sqlite"
	"github.com/stretchr/testify/require"
)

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
