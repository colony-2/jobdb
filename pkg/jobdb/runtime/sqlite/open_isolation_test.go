package sqlite_test

import (
	"io/fs"
	"os"
	"path/filepath"
	"testing"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/runtime/sqlite"
	"github.com/stretchr/testify/require"
)

func TestOpenSelectedWALWithLiveStoreUnavailable(t *testing.T) {
	ctx := openTestContext()
	liveParent := t.TempDir()
	live := filepath.Join(liveParent, "live")
	require.NoError(t, os.Mkdir(live, 0700))
	path := filepath.Join(live, "runtime.db")
	blobPath := filepath.Join(live, "blobs")
	database := openTestDB(t, path)
	installOpenTestDB(t, database)
	writer, err := sqlite.New(database, sqlite.WithBlobStoreURI("blobfs://"+blobPath))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, writer.Close(ctx)) })
	baseline, err := writer.CreateProject(ctx, jobdb.CreateProjectRequest{RequestID: "baseline", Name: "baseline"})
	require.NoError(t, err)
	require.DirExists(t, blobPath)
	require.FileExists(t, path+".secrets.db")
	var busy, logPages, checkpointed int
	require.NoError(t, database.QueryRow(`PRAGMA wal_checkpoint(TRUNCATE)`).Scan(&busy, &logPages, &checkpointed))
	require.Zero(t, busy)
	_, err = database.Exec(`PRAGMA wal_autocheckpoint=0`)
	require.NoError(t, err)
	main := fileContents(t, path)
	committed, err := writer.CreateProject(ctx, jobdb.CreateProjectRequest{RequestID: "wal-only", Name: "wal-only"})
	require.NoError(t, err)
	wal := fileContents(t, path+"-wal")
	require.NotEmpty(t, wal)
	require.Equal(t, main, fileContents(t, path))
	target := filepath.Join(t.TempDir(), "selected.db")
	require.NoError(t, os.WriteFile(target, main, 0600))
	require.NoError(t, os.WriteFile(target+"-wal", wal, 0600))
	controlPath := filepath.Join(t.TempDir(), "control.db")
	require.NoError(t, os.WriteFile(controlPath, main, 0600))

	require.NoError(t, writer.Close(ctx))
	require.NoError(t, database.Close())
	require.NoError(t, os.Rename(live, filepath.Join(liveParent, "unavailable")))
	before := openProbeTree(t, liveParent)

	control, err := sqlite.Open(ctx, sqlite.OpenOptions{DBPath: controlPath, Mode: jobdb.OpenReadOnly})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, control.Close(ctx)) })
	page, err := control.ListProjects(ctx, jobdb.ListProjectsRequest{})
	require.NoError(t, err)
	require.Equal(t, []jobdb.Project{baseline.Project}, page.Projects)
	require.NoError(t, control.Close(ctx))

	reader, err := sqlite.Open(ctx, sqlite.OpenOptions{DBPath: target, Mode: jobdb.OpenReadOnly})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, reader.Close(ctx)) })
	firstPage, err := reader.ListProjects(ctx, jobdb.ListProjectsRequest{PageSize: 1})
	require.NoError(t, err)
	require.Len(t, firstPage.Projects, 1)
	require.NotEmpty(t, firstPage.NextPageToken)
	lastPage, err := reader.ListProjects(ctx, jobdb.ListProjectsRequest{PageSize: 1, PageToken: firstPage.NextPageToken})
	require.NoError(t, err)
	require.Len(t, lastPage.Projects, 1)
	require.Empty(t, lastPage.NextPageToken)
	require.ElementsMatch(t, []jobdb.Project{baseline.Project, committed.Project}, append(firstPage.Projects, lastPage.Projects...))
	require.NoError(t, reader.Close(ctx))
	require.Equal(t, before, openProbeTree(t, liveParent))
	require.Equal(t, main, fileContents(t, target))
	require.Equal(t, wal, fileContents(t, target+"-wal"))
	require.NoError(t, os.RemoveAll(filepath.Dir(target)))
	require.NoDirExists(t, filepath.Dir(target))
}

func openProbeTree(t *testing.T, root string) map[string][]byte {
	t.Helper()
	result := make(map[string][]byte)
	require.NoError(t, filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		result[path] = nil
		if !entry.IsDir() {
			result[path] = fileContents(t, path)
		}
		return nil
	}))
	return result
}
