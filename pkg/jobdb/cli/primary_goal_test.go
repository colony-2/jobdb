package cli

import (
	"context"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/celltest"
	"github.com/colony-2/jobdb/pkg/jobdb/runtime/remote"
	"github.com/stretchr/testify/require"
)

func TestBundledServePathsPrimaryGoalSelection(t *testing.T) {
	original := serveHTTPFunc
	defer func() { serveHTTPFunc = original }()
	for _, backend := range []string{"toy", "sqlite"} {
		t.Run(backend, func(t *testing.T) {
			called := false
			serveHTTPFunc = func(ctx context.Context, _ string, handler http.Handler, cleanup func(context.Context) error) error {
				called = true
				scope := createServingProject(t, handler)
				if cleanup != nil {
					defer cleanup(ctx)
				}
				server := httptest.NewServer(handler)
				defer server.Close()
				rt, err := remote.New(server.URL, server.Client())
				require.NoError(t, err)
				source, err := celltest.Submit(rt, ctx, jobdb.SubmitJobRequest{Job: jobdb.SubmitJob{TenantId: scope, JobID: "source", Cell: "work", CellRepo: "example.test/work", JobType: "work", Data: jobdb.NewTaskDataOrPanic(nil)}})
				require.NoError(t, err)
				require.NoError(t, rt.CancelJob(ctx, jobdb.CancelJobRequest{JobKey: source.JobKey}))
				h, err := rt.SubmitJob(ctx, jobdb.SubmitJobRequest{Job: jobdb.SubmitJob{TenantId: scope, JobID: "selected", GoalID: "retired", Cell: source.Cell, CellRepo: source.CellRepo, JobType: "work", Data: jobdb.NewTaskDataOrPanic(nil)}})
				require.ErrorIs(t, err, jobdb.ErrPrimaryGoalSelectionUnsupported)
				require.Empty(t, h)
				return nil
			}
			cmd := newRootCmd()
			dbPath := filepath.Join(t.TempDir(), "serve.db")
			if backend == "sqlite" {
				initializeCLIProjectFixture(t, dbPath)
			}
			cmd.SetArgs([]string{backend, "--db", dbPath})
			require.NoError(t, cmd.ExecuteContext(context.Background()))
			require.True(t, called)
		})
	}
}
