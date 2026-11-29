package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/celltest"
	"github.com/colony-2/jobdb/pkg/jobdb/runtime/remote"
	"github.com/colony-2/jobdb/pkg/jobdb/runtime/toy"
	"github.com/stretchr/testify/require"
)

func TestJobSupersessionCLICandidates(t *testing.T) {
	base := celltest.Context(context.Background())
	allow := func(context.Context, jobdb.JobKey) error { return nil }
	ctx := jobdb.WithJobReadAuthorizer(jobdb.WithJobCancellationAuthorizer(base, allow), allow)
	runtime := toy.New(toy.WithProjects(celltest.UnrestrictedProjects{}))
	start := func(id string) jobdb.JobHandle {
		handle, err := celltest.Submit(runtime, base, jobdb.SubmitJobRequest{Job: jobdb.SubmitJob{Cell: "test", CellRepo: "example.test/test", TenantId: "c2", JobID: id, JobType: "work", Data: jobdb.NewTaskDataOrPanic(nil)}})
		require.NoError(t, err)
		return handle
	}
	previous, replacement := start("old"), start("new")
	require.NoError(t, runtime.CancelJob(ctx, jobdb.CancelJobRequest{JobKey: previous.JobKey, Superseded: replacement.JobKey.JobId}))
	for _, visible := range []bool{true, false} {
		application := remote.NewServer(runtime)
		server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
			ctx := celltest.Context(request.Context())
			if visible {
				ctx = jobdb.WithJobReadAuthorizer(ctx, allow)
			}
			application.ServeHTTP(writer, request.WithContext(ctx))
		}))
		cmd := newRootCmd()
		var out bytes.Buffer
		cmd.SetOut(&out)
		cmd.SetArgs([]string{"goals", "--project", "c2", "--url", server.URL, "candidates", previous.GoalID})
		err := cmd.ExecuteContext(ctx)
		server.Close()
		require.NoError(t, err)
		var page struct{ Jobs []map[string]json.RawMessage }
		require.NoError(t, json.Unmarshal(out.Bytes(), &page))
		require.Len(t, page.Jobs, 1)
		if visible {
			require.JSONEq(t, `"new"`, string(page.Jobs[0]["superseded"]))
		} else {
			require.NotContains(t, page.Jobs[0], "superseded")
		}
	}
}
