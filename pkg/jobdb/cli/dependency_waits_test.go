package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/celltest"
	"github.com/colony-2/jobdb/pkg/jobdb/runtime/remote"
	"github.com/colony-2/jobdb/pkg/jobdb/runtime/toy"
	"github.com/stretchr/testify/require"
)

func TestDependencyWaitCommands(t *testing.T) {
	runtime := toy.New(toy.WithProjects(celltest.UnrestrictedProjects{}))
	ctx := celltest.Context(context.Background())
	submit := func(id string, dependencies ...jobdb.Dependency) {
		_, err := celltest.Submit(runtime, ctx, jobdb.SubmitJobRequest{Job: jobdb.SubmitJob{TenantId: "tenant", JobID: id, Cell: "test", CellRepo: "example.test/test", JobType: "work", Data: jobdb.NewTaskDataOrPanic(nil), Dependencies: dependencies}})
		require.NoError(t, err)
	}
	submit("producer")
	submit("consumer", jobdb.Dependency{Target: jobdb.DependencyTarget{JobID: "producer"}, Condition: jobdb.JobPrereqSuccess})
	var requests atomic.Int64
	handler := celltest.Handler(remote.NewServer(runtime))
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { requests.Add(1); handler.ServeHTTP(w, r) }))
	t.Cleanup(server.Close)
	command := newRootCmd()
	command.SetArgs([]string{"goals", "fail", "old"})
	require.ErrorContains(t, command.ExecuteContext(ctx), "unknown command")
	require.Zero(t, requests.Load())
	run := func(args ...string) []byte {
		command := newRootCmd()
		var out bytes.Buffer
		command.SetOut(&out)
		command.SetArgs(append([]string{"dependency-waits", "--project", "tenant", "--url", server.URL}, args...))
		require.NoError(t, command.ExecuteContext(ctx))
		return out.Bytes()
	}
	var detail struct {
		JobKey struct {
			ProjectID string `json:"projectId"`
			JobID     string `json:"jobId"`
		}
		State jobdb.DependencyState
	}
	require.NoError(t, json.Unmarshal(run("get", "consumer", "submission"), &detail))
	require.Equal(t, "tenant", detail.JobKey.ProjectID)
	require.Equal(t, "consumer", detail.JobKey.JobID)
	require.Equal(t, jobdb.DependencyPending, detail.State)
	var page jobdb.ListDependencyWaitsResponse
	require.NoError(t, json.Unmarshal(run("list", "--target-job", "producer"), &page))
	require.Len(t, page.Waits, 1)
	require.Equal(t, "consumer", page.Waits[0].JobKey.JobId)
	require.NoError(t, runtime.CancelJob(ctx, jobdb.CancelJobRequest{JobKey: jobdb.JobKey{TenantId: "tenant", JobId: "producer"}}))
	require.NoError(t, json.Unmarshal(run("list", "--target-job", "producer"), &page))
	require.Empty(t, page.Waits)
	require.NoError(t, json.Unmarshal(run("list", "--consumer-job", "consumer"), &page))
	require.Len(t, page.Waits, 1)
	require.Equal(t, jobdb.DependencyFailed, page.Waits[0].State)
}
