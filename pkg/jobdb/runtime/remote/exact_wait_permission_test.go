package remote

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/celltest"
	"github.com/stretchr/testify/require"
)

func TestExactWaitHistoryAuthorizationAndCursor(t *testing.T) {
	for _, backendName := range []string{"toy", "sqlite"} {
		t.Run(backendName, func(t *testing.T) {
			ctx := celltest.Context(context.Background())
			backend := consumerBackend(t, backendName)
			allowed := goalSubmit(t, backend, "producer")
			private := goalSubmit(t, backend, "private-producer")
			dependency := func(id string) jobdb.Dependency {
				return jobdb.Dependency{Target: jobdb.DependencyTarget{JobID: id}, Condition: jobdb.JobPrereqSuccess}
			}
			goalSubmit(t, backend, "a-denied", dependency(allowed.JobKey.JobId))
			first := goalSubmit(t, backend, "b-allowed", dependency(private.JobKey.JobId), dependency(allowed.JobKey.JobId))
			goalSubmit(t, backend, "c-denied", dependency(allowed.JobKey.JobId))
			last := goalSubmit(t, backend, "d-allowed", dependency(allowed.JobKey.JobId))
			handler := NewServer(backend)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				policy := jobdb.WithJobReadAuthorizer(celltest.Context(r.Context()), func(_ context.Context, key jobdb.JobKey) error {
					if key.TenantId != "tenant" || key.JobId == "a-denied" || key.JobId == "c-denied" || key == private.JobKey || r.Header.Get("X-Test-Deny") == key.JobId {
						return jobdb.ErrCellForbidden
					}
					return nil
				})
				handler.ServeHTTP(w, r.WithContext(policy))
			}))
			t.Cleanup(server.Close)
			client, err := NewProjectRuntime(server.URL, server.Client())
			require.NoError(t, err)
			query := jobdb.ListDependencyWaitsRequest{TenantId: "tenant", Target: &jobdb.DependencyTarget{JobID: allowed.JobKey.JobId}, PageSize: 1}
			page, err := client.ListDependencyWaits(ctx, query)
			require.NoError(t, err)
			require.Len(t, page.Waits, 1)
			require.Equal(t, first.JobKey, page.Waits[0].JobKey)
			require.Len(t, page.Waits[0].Dependencies, 1)
			require.Equal(t, allowed.JobKey.JobId, page.Waits[0].Dependencies[0].Target.JobID)
			require.NotEmpty(t, page.NextPageToken)
			query.PageToken = page.NextPageToken
			page, err = client.ListDependencyWaits(ctx, query)
			require.NoError(t, err)
			require.Len(t, page.Waits, 1)
			require.Equal(t, last.JobKey, page.Waits[0].JobKey)
			require.Empty(t, page.NextPageToken)
			unreadable := query
			unreadable.Target = &jobdb.DependencyTarget{JobID: private.JobKey.JobId}
			page, err = client.ListDependencyWaits(ctx, unreadable)
			require.ErrorIs(t, err, jobdb.ErrCellForbidden)
			require.Empty(t, page)
			changed := query
			changed.Target = nil
			_, err = client.ListDependencyWaits(ctx, changed)
			require.ErrorIs(t, err, jobdb.ErrInvalidDependency)
			denied := jobdb.DependencyWaitKey{JobKey: jobdb.JobKey{TenantId: "tenant", JobId: "a-denied"}, WaitID: "submission"}
			_, err = client.GetDependencyWait(ctx, denied)
			require.ErrorIs(t, err, jobdb.ErrCellForbidden)
			denied.JobKey.JobId = "private-producer"
			_, err = client.ListDependencyWaits(ctx, jobdb.ListDependencyWaitsRequest{TenantId: "tenant", ConsumerJobID: denied.JobKey.JobId})
			require.ErrorIs(t, err, jobdb.ErrCellForbidden)
			require.NoError(t, backend.CancelJob(ctx, jobdb.CancelJobRequest{JobKey: private.JobKey}))
			waitKey := jobdb.DependencyWaitKey{JobKey: first.JobKey, WaitID: "submission"}
			wait, err := client.GetDependencyWait(ctx, waitKey)
			require.NoError(t, err)
			require.Equal(t, jobdb.DependencyFailed, wait.State)
			require.Nil(t, wait.Failure)
			require.Nil(t, wait.FailedDependencyIndex)
			raw, err := json.Marshal(wait)
			require.NoError(t, err)
			require.NotContains(t, string(raw), private.JobKey.JobId)
			history, err := client.ListDependencyWaits(ctx, jobdb.ListDependencyWaitsRequest{TenantId: "tenant", ConsumerJobID: first.JobKey.JobId})
			require.NoError(t, err)
			require.Equal(t, []jobdb.DependencyWaitInfo{wait}, history.Waits)
			request, err := http.NewRequest(http.MethodGet, server.URL+"/v1/projects/tenant/jobs/"+first.JobKey.JobId+"/dependency-waits/submission", nil)
			require.NoError(t, err)
			request.Header.Set("X-Test-Deny", first.JobKey.JobId)
			response, err := server.Client().Do(request)
			require.NoError(t, err)
			require.NoError(t, response.Body.Close())
			require.Equal(t, http.StatusForbidden, response.StatusCode)
		})
	}
}
