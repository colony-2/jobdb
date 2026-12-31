package cli

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestBundledServePathsPrimaryGoalSelection(t *testing.T) {
	original := serveHTTPFunc
	t.Cleanup(func() { serveHTTPFunc = original })
	for _, backend := range []struct{ name, arg string }{{"toy", "toy"}, {"sqlite", "sqlite"}, {"default-sqlite", ""}} {
		t.Run(backend.name, func(t *testing.T) {
			called := false
			serveHTTPFunc = func(ctx context.Context, _ string, handler http.Handler, cleanup func(context.Context) error) error {
				called = true
				if cleanup != nil {
					defer func() { require.NoError(t, cleanup(ctx)) }()
				}
				server := httptest.NewServer(withHealthCheck(handler))
				defer server.Close()
				do := func(method, path, body string, status int) []byte {
					t.Helper()
					request, err := http.NewRequestWithContext(ctx, method, server.URL+path, strings.NewReader(body))
					require.NoError(t, err)
					request.Header.Set("Content-Type", "application/json")
					response, err := server.Client().Do(request)
					require.NoError(t, err)
					defer response.Body.Close()
					payload, err := io.ReadAll(response.Body)
					require.NoError(t, err)
					require.Equal(t, status, response.StatusCode, "%s %s: %s", method, path, payload)
					return payload
				}
				require.Equal(t, "ok\n", string(do("GET", "/healthz", "", 200)))
				var project struct {
					ID string `json:"id"`
				}
				require.NoError(t, json.Unmarshal(do("POST", "/v1/projects", `{"name":"test","requestId":"server-wire"}`, 201), &project))
				require.NotEmpty(t, project.ID)
				prefix := "/v1/tenants/" + project.ID
				do("POST", prefix+"/cells", `{"name":"work","repo":"example.test/work"}`, 201)
				base := `"jobType":"work","cell":"work","data":{"data":null,"artifacts":[]}`
				do("PUT", prefix+"/jobs/source", `{"job":{`+base+`}}`, 200)
				info := do("GET", prefix+"/jobs/source", "", 200)
				var fields map[string]json.RawMessage
				require.NoError(t, json.Unmarshal(info, &fields))
				require.NotContains(t, fields, "goalId")
				err := do("PUT", prefix+"/jobs/selected", `{"job":{`+base+`,"goalId":"retired"}}`, 501)
				require.Contains(t, string(err), "primary_goal_selection_unsupported")
				return nil
			}
			dbPath := filepath.Join(t.TempDir(), "serve.db")
			args := []string{"--db", dbPath}
			if backend.name != "toy" {
				initializeCLIProjectFixture(t, dbPath)
			}
			if backend.arg != "" {
				args = append([]string{backend.arg}, args...)
			}
			command := NewServerRootCmd("jobdb-server")
			command.SetArgs(args)
			require.NoError(t, command.ExecuteContext(context.Background()))
			require.True(t, called)
		})
	}
}
