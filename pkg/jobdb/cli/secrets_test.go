package cli

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/celltest"
	"github.com/colony-2/jobdb/pkg/jobdb/projectcatalog"
	"github.com/colony-2/jobdb/pkg/jobdb/runtime/remote"

	sqliteruntime "github.com/colony-2/jobdb/pkg/jobdb/runtime/sqlite"
	"github.com/colony-2/jobdb/pkg/jobdb/runtime/toy"
	sqlitesecrets "github.com/colony-2/jobdb/pkg/jobdb/secrets/sqlite"
	"github.com/stretchr/testify/require"
)

func TestSecretsListCLIActiveProject(t *testing.T) {
	for _, mode := range []string{"sqlite-default", "sqlite-selected", "toy-selected"} {
		t.Run(mode, func(t *testing.T) {
			const stale = "stale-name-do-not-disclose"
			const sentinel = "do-not-disclose-secret-value"
			ctx := jobdb.WithProjectAdministration(t.Context(), func(context.Context) error { return nil })
			catalog := &projectcatalog.Service{Store: &projectcatalog.MemoryStore{}, CanDelete: func(context.Context, string) error { return nil }}
			require.NoError(t, catalog.Install(ctx, projectcatalog.Installation{Manifest: projectcatalog.InstallationDigest([]byte("secret list fixture"))}))
			unused, err := catalog.CreateProject(ctx, jobdb.CreateProjectRequest{Name: "unused", RequestID: "create-unused"})
			require.NoError(t, err)
			active, err := catalog.CreateProject(ctx, jobdb.CreateProjectRequest{Name: "active", RequestID: "create-active"})
			require.NoError(t, err)
			jobsPath := filepath.Join(t.TempDir(), "jobs.db")
			storePath := jobsPath + ".secrets.db"
			provider := &configuredSecrets{}
			if mode != "sqlite-default" {
				storePath = filepath.Join(t.TempDir(), "selected.db")
				provider.admin, err = sqlitesecrets.Open(ctx, storePath, jobdb.SecretLimits{})
				require.NoError(t, err)
				t.Cleanup(func() { require.NoError(t, provider.admin.Close()) })
				provider.provider = provider.admin
			}
			var runtime jobdb.WorkflowRuntime
			if mode == "toy-selected" {
				runtime = toy.New(toy.WithProjects(catalog), toy.WithSecretProvider(provider.provider))
			} else {
				backend, err := sqliteruntime.NewFromConfig(ctx, sqliteruntime.Config{DBPath: jobsPath, Projects: catalog, SecretProvider: provider.provider})
				require.NoError(t, err)
				t.Cleanup(func() { require.NoError(t, backend.Close(context.Background())) })
				runtime = backend
			}
			runtime = provider.wrap(runtime)
			server := httptest.NewServer(bundledRuntimeHandler("127.0.0.1:0", runtime))
			defer server.Close()
			check := func(project string, status int, want string) {
				t.Helper()
				resp, err := server.Client().Get(server.URL + "/dev/v1/tenants/" + project + "/secrets/list")
				require.NoError(t, err)
				defer resp.Body.Close()
				raw, err := io.ReadAll(resp.Body)
				require.NoError(t, err)
				require.Equal(t, status, resp.StatusCode)
				require.Equal(t, "no-store", resp.Header.Get("Cache-Control"))
				stdout, stderr, err := runListCLI(server.URL, "secrets", "list", "--tenant", project)
				if status == 200 {
					require.NoError(t, err)
					require.Empty(t, stderr)
					require.Equal(t, want, string(raw))
					require.Equal(t, want+"\n", stdout)
				} else {
					require.Error(t, err)
					require.Empty(t, stdout)
					require.NotContains(t, err.Error(), stale)
					require.NotContains(t, string(raw)+stderr+err.Error(), "selected-token")
				}
				require.NotContains(t, string(raw)+stdout+stderr, sentinel)
				require.NotContains(t, string(raw)+stdout+stderr, stale)
			}
			check(unused.Project.ID, 200, `[]`)
			require.NoError(t, catalog.DeleteProject(ctx, jobdb.DeleteProjectRequest{ID: unused.Project.ID, IfMatch: unused.ETag}))
			seed, err := sqlitesecrets.Open(ctx, storePath, jobdb.SecretLimits{})
			require.NoError(t, err)
			defer seed.Close()
			for _, id := range []string{unused.Project.ID, "never-created"} {
				require.NoError(t, seed.Set(ctx, id, stale, sentinel))
				check(id, 404, "")
			}
			cmd := NewRootCmd()
			cmd.SetOut(io.Discard)
			cmd.SetIn(strings.NewReader(sentinel))
			cmd.SetArgs([]string{"secrets", "set", "selected-token", "--project", active.Project.ID, "-f", "-", "-u", server.URL})
			require.NoError(t, cmd.Execute())
			check(active.Project.ID, 200, `["selected-token"]`)
			for _, listen := range []string{"0.0.0.0:9047", "[::]:9047", "localhost:9047", "192.0.2.1:9047"} {
				request := httptest.NewRequest(http.MethodGet, "/dev/v1/tenants/"+active.Project.ID+"/secrets/list", nil)
				request.Host = "localhost"
				request.RemoteAddr = "127.0.0.1:5555"
				request.Header.Set("X-Forwarded-For", "127.0.0.1")
				request.Header.Set("Forwarded", "for=127.0.0.1;host=localhost")
				response := httptest.NewRecorder()
				bundledRuntimeHandler(listen, runtime).ServeHTTP(response, request)
				require.Equal(t, 404, response.Code)
				require.NotContains(t, response.Body.String(), "selected-token")
				response = httptest.NewRecorder()
				remote.NewServer(runtime).ServeHTTP(response, request)
				require.Equal(t, 404, response.Code)
			}
			server.Close()
			catalog.Store = &projectcatalog.MemoryStore{}
			server = httptest.NewServer(bundledRuntimeHandler("[::1]:0", runtime))
			defer server.Close()
			check(active.Project.ID, 503, "")
		})
	}
}

func TestSecretsListCLIRejectsUnsafeResponses(t *testing.T) {
	const sentinel = "do-not-disclose-secret-response"
	for _, test := range []struct {
		status int
		body   string
	}{
		{302, sentinel}, {500, sentinel}, {200, `{"value":"` + sentinel + `"}`},
		{200, `["` + sentinel + strings.Repeat("x", int((jobdb.SecretLimits{}).WithDefaults().MaxResponseBytes)) + `"]`},
		{200, `["` + sentinel + `",null]`}, {200, `["` + sentinel + `"] []`},
	} {
		var requests atomic.Int32
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			requests.Add(1)
			w.Header().Set("Location", "/must-not-follow")
			w.WriteHeader(test.status)
			_, _ = io.WriteString(w, test.body)
		}))
		stdout, stderr, err := runListCLI(server.URL, "secrets", "list", "--project", "demo")
		server.Close()
		require.Error(t, err)
		require.Empty(t, stdout)
		require.NotContains(t, stderr+err.Error(), sentinel)
		require.EqualValues(t, 1, requests.Load())
	}
}

func TestSecretsCLIEndToEnd(t *testing.T) {
	dir := t.TempDir()
	ctx := celltest.Context(context.Background())
	r, err := sqliteruntime.NewFromConfig(ctx, sqliteruntime.Config{Projects: celltest.UnrestrictedProjects{}, DBPath: filepath.Join(dir, "jobs.db")})
	require.NoError(t, err)
	defer r.Close(ctx)
	server := httptest.NewServer(celltest.Handler(remote.NewServer(r)))
	defer server.Close()
	run := func(stdin string, args ...string) string {
		t.Helper()
		cmd := NewRootCmd()
		cmd.SetArgs(append([]string{"secrets"}, args...))
		var output bytes.Buffer
		cmd.SetOut(&output)
		cmd.SetErr(&output)
		cmd.SetIn(strings.NewReader(stdin))
		require.NoError(t, cmd.ExecuteContext(ctx))
		require.NotContains(t, output.String(), "unique-secret-content")
		return output.String()
	}
	h, err := celltest.Submit(r, ctx, jobdb.SubmitJobRequest{Job: jobdb.SubmitJob{Cell: "test", CellRepo: "example.test/test", TenantId: "a", JobType: "job", Data: jobdb.NewTaskDataOrPanic(1)}})
	require.NoError(t, err)
	l, err := r.GetJobLease(ctx, jobdb.GetJobLeaseRequest{JobKey: h.JobKey, WorkerID: "w", Routes: []jobdb.Route{{JobType: "job"}}, LeaseDuration: time.Minute})
	require.NoError(t, err)
	run("unique-secret-content\n", "add", "token", "-t", "a", "-u", server.URL, "-f", "-")
	result, err := l.ResolveSecrets(ctx, []string{"token"})
	require.NoError(t, err)
	require.Equal(t, "unique-secret-content\n", result.Secrets["token"].Value)
	file := filepath.Join(dir, "codex.key")
	require.NoError(t, os.WriteFile(file, []byte("unique-secret-content-from-file\n"), 0600))
	run("", "set", "codex_api_key", "-t", "a", "-u", server.URL, "-f", file)
	result, err = l.ResolveSecrets(ctx, []string{"codex_api_key"})
	require.NoError(t, err)
	require.Equal(t, "unique-secret-content-from-file\n", result.Secrets["codex_api_key"].Value)
	require.NoError(t, os.WriteFile(file, []byte(""), 0600))
	run("", "set", "token", "--tenant", "a", "--url", server.URL, "--value-file", file)
	result, err = l.ResolveSecrets(ctx, []string{"token"})
	require.NoError(t, err)
	require.Contains(t, result.Secrets, "token")
	require.Empty(t, result.Secrets["token"].Value)
	run("", "remove", "token", "-t", "a", "-u", server.URL)
	run("", "remove", "token", "--tenant", "a", "--url", server.URL)
	result, err = l.ResolveSecrets(ctx, []string{"token"})
	require.NoError(t, err)
	require.Empty(t, result.Secrets)
}

func TestSecretsCLIConfigurationAndSafeFailures(t *testing.T) {
	server := httptest.NewServer(celltest.Handler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(500)
		fmt.Fprint(w, "do-not-leak-provider-response")
	})))
	defer server.Close()
	cmd := NewRootCmd()
	var output bytes.Buffer
	cmd.SetOut(&output)
	cmd.SetErr(&output)
	cmd.SetArgs([]string{"secrets", "remove", "token", "-t", "a", "-u", server.URL})
	err := cmd.Execute()
	require.ErrorIs(t, err, jobdb.ErrSecretResolutionFailed)
	require.ErrorContains(t, err, "server returned HTTP 500")
	require.NotContains(t, output.String(), "do-not-leak")
	require.NotContains(t, err.Error(), "do-not-leak")
}

// Invalid local input must explain what to fix without reading secret values
// into diagnostics or making an HTTP request.
func TestSecretsCLILocalValidationDiagnostics(t *testing.T) {
	server := httptest.NewServer(celltest.Handler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Error("invalid local input reached the server")
		w.WriteHeader(http.StatusInternalServerError)
	})))
	defer server.Close()
	invalidUTF8 := "do-not-leak-secret" + string([]byte{255})
	for _, tc := range []struct {
		name           string
		args           []string
		stdin          string
		message        string
		invalidRequest bool
	}{
		{"set missing tenant", []string{"set", "codex_api_key", "-f", "codex.key"}, "", "--project is required", true},
		{"add missing tenant", []string{"add", "token", "-f", "-"}, "", "--project is required", true},
		{"remove missing tenant", []string{"remove", "token"}, "", "--project is required", true},
		{"empty tenant", []string{"set", "token", "-t", "", "-f", "-"}, "", "--project is required", true},
		{"invalid tenant", []string{"remove", "token", "-t", invalidUTF8}, "", "--project must be valid UTF-8", true},
		{"empty name", []string{"remove", "", "-t", "a"}, "", "secret name must be nonempty UTF-8", true},
		{"invalid name", []string{"remove", invalidUTF8, "-t", "a"}, "", "secret name must be nonempty UTF-8", true},
		{"missing file option", []string{"set", "token", "-t", "a"}, "", "--value-file (-f) is required", true},
		{"missing file", []string{"set", "token", "-t", "a", "-f", filepath.Join(t.TempDir(), "missing")}, "", "secret value file could not be opened", false},
		{"invalid value", []string{"set", "token", "-t", "a", "-f", "-"}, invalidUTF8, "secret value must be valid UTF-8", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cmd := NewRootCmd()
			cmd.SetArgs(append([]string{"secrets", "-u", server.URL}, tc.args...))
			cmd.SetIn(strings.NewReader(tc.stdin))
			var output bytes.Buffer
			cmd.SetOut(&output)
			cmd.SetErr(&output)
			err := cmd.Execute()
			require.ErrorContains(t, err, tc.message)
			if tc.invalidRequest {
				require.ErrorIs(t, err, jobdb.ErrInvalidSecretRequest)
			}
			require.Contains(t, output.String(), tc.message)
			require.NotContains(t, output.String(), "do-not-leak-secret")
			require.NotContains(t, err.Error(), "do-not-leak-secret")
		})
	}
}
