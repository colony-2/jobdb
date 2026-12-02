package remote

import (
	"context"
	"database/sql"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/celltest"
	"github.com/stretchr/testify/require"
)

func TestRestartSourceHTTPProjection(t *testing.T) {
	for _, surface := range []string{"tenants", "projects"} {
		t.Run(surface, func(t *testing.T) {
			ctx := celltest.Context(context.Background())
			path := loadLegacyConsumerFixture(t, "../sqlite/testdata/retirement-format-15-restarts.sql")
			backend := retireConsumerFixture(t, ctx, path)
			application := NewServer(backend)
			server := httptest.NewServer(celltest.Handler(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
				policyCtx := jobdb.WithJobReadAuthorizer(request.Context(), func(_ context.Context, key jobdb.JobKey) error {
					if key.TenantId != "tenant" || key.JobId == request.Header.Get("X-Test-Deny") {
						return jobdb.ErrCellForbidden
					}
					return nil
				})
				application.ServeHTTP(writer, request.WithContext(policyCtx))
			})))
			t.Cleanup(server.Close)
			makeClient := New
			scopeField := "tenantId"
			if surface == "projects" {
				makeClient = NewProjectRuntime
				scopeField = "projectId"
			}
			transport := func(denied string) *http.Client {
				return &http.Client{Transport: projectTestTransport(func(request *http.Request) (*http.Response, error) {
					request = request.Clone(request.Context())
					request.Header.Set("X-Test-Deny", denied)
					return server.Client().Transport.RoundTrip(request)
				})}
			}
			key := func(id string) jobdb.JobKey { return jobdb.JobKey{TenantId: "tenant", JobId: id} }
			check := func(id, denied, expected string) {
				t.Helper()
				httpClient := transport(denied)
				client, err := makeClient(server.URL, httpClient)
				require.NoError(t, err)
				detail, err := client.GetJob(ctx, key(id))
				require.NoError(t, err)
				response, err := httpClient.Get(server.URL + "/v1/" + surface + "/tenant/jobs/" + id)
				require.NoError(t, err)
				defer response.Body.Close()
				require.Equal(t, http.StatusOK, response.StatusCode)
				var raw map[string]json.RawMessage
				require.NoError(t, json.NewDecoder(response.Body).Decode(&raw))
				if expected == "" {
					require.Nil(t, detail.RestartSource)
					require.NotContains(t, raw, "restartSource")
					return
				}
				source := key(expected)
				require.Equal(t, &source, detail.RestartSource)
				require.JSONEq(t, `{"`+scopeField+`":"tenant","jobId":"`+expected+`"}`, string(raw["restartSource"]))
			}
			check("a", "", "")
			check("b", "", "a")
			check("c", "", "b")
			check("c", "b", "")
			check("c", "c", "")
			response, err := server.Client().Post(server.URL+"/v1/"+surface+"/tenant/jobs/query", "application/json", strings.NewReader(`{}`))
			require.NoError(t, err)
			body, err := io.ReadAll(response.Body)
			require.NoError(t, err)
			require.NoError(t, response.Body.Close())
			require.Equal(t, http.StatusOK, response.StatusCode, "%s", body)
			require.NotContains(t, string(body), "restartSource")
			database, err := sql.Open("sqlite", path)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, database.Close()) })
			_, err = database.Exec(`UPDATE jobdb_jobs SET hidden_at_ns=? WHERE tenant_id='tenant' AND job_id='b'`, time.Now().UnixNano())
			require.NoError(t, err)
			check("c", "", "")
			_, err = database.Exec(`UPDATE jobdb_restart_sources SET source_job_id='missing' WHERE tenant_id='tenant' AND job_id='c'`)
			require.NoError(t, err)
			check("c", "", "")
		})
	}
}
