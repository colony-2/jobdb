package sqlite_test

import (
	"context"
	"database/sql"
	"net/url"
	"os"
	"path/filepath"
	"testing"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/blobstore"
	"github.com/colony-2/jobdb/pkg/jobdb/celltest"
	"github.com/colony-2/jobdb/pkg/jobdb/projectcatalog"
	"github.com/colony-2/jobdb/pkg/jobdb/runtime/sqlite"
	"github.com/stretchr/testify/require"
)

func openTestContext() context.Context {
	return jobdb.WithProjectAdministration(celltest.Context(context.Background()), func(context.Context) error { return nil })
}

func openTestDB(t *testing.T, path string) *sql.DB {
	t.Helper()
	dsn := (&url.URL{Scheme: "file", Path: filepath.ToSlash(path)}).String()
	database, err := sql.Open("sqlite", dsn)
	require.NoError(t, err)
	database.SetMaxOpenConns(1)
	t.Cleanup(func() { require.NoError(t, database.Close()) })
	return database
}

func installOpenTestDB(t *testing.T, database *sql.DB) {
	t.Helper()
	ctx := openTestContext()
	require.NoError(t, sqlite.InitializeProjectStorage(ctx, database))
	digest := projectcatalog.InstallationDigest([]byte("isolated runtime open fixture"))
	inventory, err := sqlite.InspectProjectInstallation(ctx, database, digest)
	require.NoError(t, err)
	require.NoError(t, sqlite.InstallProjectCatalog(ctx, database, inventory, nil))
}

func fileContents(t *testing.T, path string) []byte {
	t.Helper()
	contents, err := os.ReadFile(path)
	require.NoError(t, err)
	return contents
}

func TestOpenRequiresExistingInstalledStorage(t *testing.T) {
	ctx := openTestContext()
	directory := t.TempDir()
	path := filepath.Join(directory, "missing.db")
	for _, mode := range []jobdb.OpenMode{"", "unknown", jobdb.OpenReadOnly, jobdb.OpenReadWrite} {
		runtime, err := sqlite.Open(ctx, sqlite.OpenOptions{DBPath: path, Mode: mode})
		require.Error(t, err)
		require.Nil(t, runtime)
		require.NoFileExists(t, path)
	}
	_, err := sqlite.Open(ctx, sqlite.OpenOptions{Mode: jobdb.OpenReadOnly})
	require.Error(t, err)
	database := openTestDB(t, path)
	_, err = database.Exec(`CREATE TABLE unrelated (value TEXT); INSERT INTO unrelated VALUES ('unchanged'); PRAGMA user_version=12`)
	require.NoError(t, err)
	for _, emptyMarker := range []bool{false, true} {
		if emptyMarker {
			_, err = database.Exec(`CREATE TABLE jobdb_project_catalog (singleton INTEGER PRIMARY KEY, payload BLOB); INSERT INTO jobdb_project_catalog VALUES (1,NULL)`)
			require.NoError(t, err)
		}
		before := fileContents(t, path)
		for _, mode := range []jobdb.OpenMode{jobdb.OpenReadOnly, jobdb.OpenReadWrite} {
			runtime, err := sqlite.Open(ctx, sqlite.OpenOptions{DBPath: path, Mode: mode})
			require.ErrorIs(t, err, jobdb.ErrProjectUnavailable)
			require.Nil(t, runtime)
		}
		require.Equal(t, before, fileContents(t, path))
		require.NoFileExists(t, path+".secrets.db")
		require.NoDirExists(t, path+".blobs")
	}
}

func TestOpenReadWriteRefusesUnwritableDatabase(t *testing.T) {
	ctx := openTestContext()
	path := filepath.Join(t.TempDir(), "unwritable.db")
	database := openTestDB(t, path)
	installOpenTestDB(t, database)
	require.NoError(t, database.Close())
	before := fileContents(t, path)
	require.NoError(t, os.Chmod(path, 0444))
	t.Cleanup(func() { require.NoError(t, os.Chmod(path, 0600)) })

	file, err := os.OpenFile(path, os.O_RDWR, 0)
	if err == nil {
		require.NoError(t, file.Close())
		t.Skip("effective user can write to mode 0444 files")
	}
	require.ErrorIs(t, err, os.ErrPermission)

	entries, err := os.ReadDir(filepath.Dir(path))
	require.NoError(t, err)
	writable, err := sqlite.Open(ctx, sqlite.OpenOptions{DBPath: path, Mode: jobdb.OpenReadWrite})
	if writable != nil {
		t.Cleanup(func() { require.NoError(t, writable.Close(ctx)) })
	}
	require.ErrorIs(t, err, jobdb.ErrReadOnly)
	require.Nil(t, writable)
	after, err := os.ReadDir(filepath.Dir(path))
	require.NoError(t, err)
	require.Equal(t, entries, after)
	reader, err := sqlite.Open(ctx, sqlite.OpenOptions{DBPath: path, Mode: jobdb.OpenReadOnly})
	require.NoError(t, err)
	require.NoError(t, reader.Close(ctx))
	require.Equal(t, before, fileContents(t, path))
}

type openTestBlobBinding struct {
	blobstore.BlobStore
	closed bool
}

func (binding *openTestBlobBinding) Close() error {
	binding.closed = true
	return nil
}

func TestOpenProjectOperationsAndRuntimeModes(t *testing.T) {
	ctx := openTestContext()
	directory := t.TempDir()
	path := filepath.Join(directory, "literal ?#%.db")
	database := openTestDB(t, path)
	installOpenTestDB(t, database)
	require.NoError(t, database.Close())
	beforeOpen := fileContents(t, path)
	for _, mode := range []jobdb.OpenMode{jobdb.OpenReadOnly, jobdb.OpenReadWrite} {
		runtime, err := sqlite.Open(ctx, sqlite.OpenOptions{DBPath: path, Mode: mode})
		require.NoError(t, err)
		require.NoError(t, runtime.Close(ctx))
		require.Equal(t, beforeOpen, fileContents(t, path))
	}
	blobs, err := blobstore.NewFS(filepath.Join(directory, "explicit-blobs"))
	require.NoError(t, err)
	binding := &openTestBlobBinding{BlobStore: blobs}
	writable, err := sqlite.Open(ctx, sqlite.OpenOptions{DBPath: path, Mode: jobdb.OpenReadWrite, BlobStore: binding})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, writable.Close(ctx)) })
	request := jobdb.CreateProjectRequest{RequestID: "one", Name: "first"}
	_, err = writable.CreateProject(context.Background(), request)
	require.ErrorIs(t, err, jobdb.ErrProjectAccessDenied)
	first, err := writable.CreateProject(ctx, request)
	require.NoError(t, err)
	replay, err := writable.CreateProject(ctx, request)
	require.NoError(t, err)
	require.Equal(t, first, replay)
	_, err = writable.CreateProject(ctx, jobdb.CreateProjectRequest{RequestID: "two", Name: "second"})
	require.NoError(t, err)
	cells, err := writable.ListCells(ctx, jobdb.ListCellsRequest{TenantID: first.Project.ID})
	require.NoError(t, err)
	require.Empty(t, cells.Cells)
	cell, err := writable.CreateCell(ctx, jobdb.CreateCellRequest{TenantID: first.Project.ID, Name: "test", Repo: "example.test/test"})
	require.NoError(t, err)
	require.NoError(t, writable.Close(ctx))
	require.False(t, binding.closed)
	beforeRead := fileContents(t, path)
	reader, err := sqlite.Open(ctx, sqlite.OpenOptions{DBPath: path, Mode: jobdb.OpenReadOnly, BlobStore: binding})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, reader.Close(ctx)) })
	_, err = reader.ListProjects(context.Background(), jobdb.ListProjectsRequest{})
	require.ErrorIs(t, err, jobdb.ErrProjectAccessDenied)
	page, err := reader.ListProjects(ctx, jobdb.ListProjectsRequest{PageSize: 1})
	require.NoError(t, err)
	require.Len(t, page.Projects, 1)
	require.NotEmpty(t, page.NextPageToken)
	next, err := reader.ListProjects(ctx, jobdb.ListProjectsRequest{PageSize: 1, PageToken: page.NextPageToken})
	require.NoError(t, err)
	require.Len(t, next.Projects, 1)
	require.NotEqual(t, page.Projects[0].ID, next.Projects[0].ID)
	_, err = reader.CreateProject(ctx, jobdb.CreateProjectRequest{RequestID: "three", Name: "third"})
	require.ErrorIs(t, err, jobdb.ErrReadOnly)
	got, err := reader.GetCell(ctx, jobdb.CellKey{TenantID: first.Project.ID, CellID: cell.ID})
	require.NoError(t, err)
	require.Equal(t, cell.ID, got.ID)
	_, err = reader.CreateCell(ctx, jobdb.CreateCellRequest{TenantID: first.Project.ID, Name: "other", Repo: "example.test/other"})
	require.ErrorIs(t, err, jobdb.ErrReadOnly)
	require.NoError(t, reader.Close(ctx))
	require.Equal(t, beforeRead, fileContents(t, path))
	require.NoFileExists(t, path+".secrets.db")
	require.NoDirExists(t, path+".blobs")
	require.False(t, binding.closed)
}

func TestOpenKeepsCatalogAvailableOnIncompatibleRuntimeSchema(t *testing.T) {
	ctx := openTestContext()
	path := filepath.Join(t.TempDir(), "runtime.db")
	database := openTestDB(t, path)
	installOpenTestDB(t, database)
	_, err := database.Exec(`PRAGMA user_version=15`)
	require.NoError(t, err)
	runtime, err := sqlite.Open(ctx, sqlite.OpenOptions{DBPath: path, Mode: jobdb.OpenReadWrite})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, runtime.Close(ctx)) })
	project, err := runtime.CreateProject(ctx, jobdb.CreateProjectRequest{RequestID: "create", Name: "supported"})
	require.NoError(t, err)
	listed, err := runtime.ListProjects(ctx, jobdb.ListProjectsRequest{})
	require.NoError(t, err)
	require.Equal(t, []jobdb.Project{project.Project}, listed.Projects)
	_, err = runtime.CreateCell(ctx, jobdb.CreateCellRequest{TenantID: project.Project.ID, Name: "test", Repo: "example.test/test"})
	require.ErrorIs(t, err, sqlite.ErrMigrationRequired)
	var version, count int
	require.NoError(t, database.QueryRow(`PRAGMA user_version`).Scan(&version))
	require.Equal(t, 15, version)
	require.NoError(t, database.QueryRow(`SELECT count(*) FROM jobdb_cells`).Scan(&count))
	require.Zero(t, count)
}

func TestOpenReadOnlyListsLiveWALWithoutChangingStoredData(t *testing.T) {
	ctx := openTestContext()
	directory := t.TempDir()
	path := filepath.Join(directory, "live.db")
	database := openTestDB(t, path)
	installOpenTestDB(t, database)
	_, err := database.Exec(`PRAGMA wal_checkpoint(TRUNCATE)`)
	require.NoError(t, err)
	mainBefore := fileContents(t, path)
	_, err = database.Exec(`PRAGMA wal_autocheckpoint=0`)
	require.NoError(t, err)
	writable, err := sqlite.Open(ctx, sqlite.OpenOptions{DBPath: path, Mode: jobdb.OpenReadWrite})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, writable.Close(ctx)) })
	project, err := writable.CreateProject(ctx, jobdb.CreateProjectRequest{RequestID: "wal-only", Name: "committed"})
	require.NoError(t, err)
	walBefore := fileContents(t, path+"-wal")
	require.NotEmpty(t, walBefore)
	require.Equal(t, mainBefore, fileContents(t, path))
	reader, err := sqlite.Open(ctx, sqlite.OpenOptions{DBPath: path, Mode: jobdb.OpenReadOnly})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, reader.Close(ctx)) })
	listed, err := reader.ListProjects(ctx, jobdb.ListProjectsRequest{})
	require.NoError(t, err)
	require.Equal(t, []jobdb.Project{project.Project}, listed.Projects)
	require.NoError(t, reader.Close(ctx))
	require.Equal(t, mainBefore, fileContents(t, path))
	require.Equal(t, walBefore, fileContents(t, path+"-wal"))
	require.NoFileExists(t, path+".secrets.db")
	require.NoDirExists(t, path+".blobs")

	for _, mode := range []jobdb.OpenMode{jobdb.OpenReadOnly, jobdb.OpenReadWrite} {
		t.Run(string(mode)+" without another connection", func(t *testing.T) {
			target := filepath.Join(t.TempDir(), "installed.db")
			require.NoError(t, os.WriteFile(target, mainBefore, 0600))
			require.NoError(t, os.WriteFile(target+"-wal", walBefore, 0600))
			runtime, err := sqlite.Open(ctx, sqlite.OpenOptions{DBPath: target, Mode: mode})
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, runtime.Close(ctx)) })
			projects, err := runtime.ListProjects(ctx, jobdb.ListProjectsRequest{})
			require.NoError(t, err)
			require.Equal(t, []jobdb.Project{project.Project}, projects.Projects)
			require.NoError(t, runtime.Close(ctx))
			require.Equal(t, mainBefore, fileContents(t, target))
			require.Equal(t, walBefore, fileContents(t, target+"-wal"))
		})
	}
}
