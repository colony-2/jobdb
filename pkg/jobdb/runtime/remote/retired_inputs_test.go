package remote

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/celltest"
	"github.com/stretchr/testify/require"
)

func TestRejectRetiredJobInputsHTTPAndDirect(t *testing.T) {
	for _, backendName := range []string{"toy", "sqlite"} {
		t.Run(backendName, func(t *testing.T) {
			backend := consumerBackend(t, backendName)
			ctx := celltest.Context(context.Background())
			request := jobdb.SubmitJobRequest{Job: jobdb.SubmitJob{TenantId: "team", JobID: "existing", Cell: "work", CellRepo: "example.test/work", JobType: "work", Data: jobdb.NewTaskDataOrPanic(nil)}}
			first, err := celltest.Submit(backend, ctx, request)
			require.NoError(t, err)
			restart := jobdb.SubmitRestartJobRequest{RequestID: "repeat", Job: jobdb.SubmitRestartJob{PriorJobKey: first.JobKey, Cell: "work"}}
			destination, err := backend.SubmitRestartJob(ctx, restart)
			require.NoError(t, err)
			application := NewServer(consumerFixture(t, backend))
			peer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				application.ServeHTTP(w, r.WithContext(celltest.Context(r.Context())))
			}))
			t.Cleanup(peer.Close)
			client, err := New(peer.URL, peer.Client())
			require.NoError(t, err)
			for _, runtime := range []jobdb.WorkflowRuntime{backend, client} {
				for _, id := range []string{"existing", "new"} {
					selected := request
					selected.Job.JobID, selected.Job.GoalID = id, "retired"
					handle, err := runtime.SubmitJob(ctx, selected)
					require.ErrorIs(t, err, jobdb.ErrPrimaryGoalSelectionUnsupported)
					require.True(t, handle.JobKey.IsZero())
					selected.Job.GoalID = ""
					selected.Job.Dependencies = []jobdb.Dependency{{Target: jobdb.DependencyTarget{GoalID: "retired", JobID: "existing"}, Condition: jobdb.JobPrereqSuccess}}
					handle, err = runtime.SubmitJob(ctx, selected)
					require.ErrorIs(t, err, jobdb.ErrInvalidDependency)
					require.True(t, handle.JobKey.IsZero())
				}
				shared := restart
				shared.Job.ShareGoal = true
				handle, err := runtime.SubmitRestartJob(ctx, shared)
				require.ErrorIs(t, err, jobdb.ErrJobGoalSemanticsUnsupported)
				require.True(t, handle.JobKey.IsZero())
				handle, err = runtime.SubmitRestartJob(ctx, restart)
				require.NoError(t, err)
				require.Equal(t, destination.JobKey, handle.JobKey)
			}
			for _, scope := range []string{"tenants", "projects"} {
				for _, test := range []struct{ path, method, body, code string }{
					{"/jobs/existing", http.MethodPut, `{"job":{"cell":"work","jobType":"work","goalId":"retired"}}`, "primary_goal_selection_unsupported"},
					{"/jobs/new", http.MethodPut, `{"job":{"cell":"work","jobType":"work","goalId":"retired"}}`, "primary_goal_selection_unsupported"},
					{"/jobs/query", http.MethodPost, `{"goalIds":[""]}`, "job_goal_semantics_unsupported"},
					{"/lease-events/query", http.MethodPost, `{"goalIds":[""]}`, "job_goal_semantics_unsupported"},
				} {
					req, err := http.NewRequest(test.method, peer.URL+"/v1/"+scope+"/team"+test.path, strings.NewReader(test.body))
					require.NoError(t, err)
					req.Header.Set("Content-Type", "application/json")
					resp, err := peer.Client().Do(req)
					require.NoError(t, err)
					var failure struct{ Code string }
					err = json.NewDecoder(resp.Body).Decode(&failure)
					require.NoError(t, resp.Body.Close())
					require.NoError(t, err, "%s %s: %d", test.method, req.URL, resp.StatusCode)
					require.Equal(t, test.code, failure.Code, "%s %s", test.method, req.URL)
				}
			}
			_, err = backend.GetJob(ctx, jobdb.JobKey{TenantId: "team", JobId: "new"})
			require.ErrorIs(t, err, jobdb.ErrJobNotFound)
			handle, err := backend.SubmitJob(ctx, request)
			require.NoError(t, err)
			require.Equal(t, first.JobKey, handle.JobKey)
		})
	}
}
