package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/celltest"
	"github.com/colony-2/jobdb/pkg/jobdb/runtime/remote"
	sqliteruntime "github.com/colony-2/jobdb/pkg/jobdb/runtime/sqlite"
	"github.com/stretchr/testify/require"
)

func TestCellSecretCLIProtectedForms(t *testing.T) {
	ctx := celltest.Context(context.Background())
	runtime, err := sqliteruntime.NewFromConfig(ctx, sqliteruntime.Config{Projects: celltest.UnrestrictedProjects{}, DBPath: filepath.Join(t.TempDir(), "jobs.db")})
	require.NoError(t, err)
	defer runtime.Close(ctx)
	cell, err := runtime.CreateCell(ctx, jobdb.CreateCellRequest{TenantID: "p", Name: "owning", Repo: "example.test/owning"})
	require.NoError(t, err)
	const auth = "AUTH-CANARY"
	t.Setenv("JOBDB_BEARER_TOKEN", auth)
	handler := remote.NewServer(runtime)
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if request.Header.Get("Authorization") == "Bearer "+auth {
			operation := jobdb.CellSecretEdit
			if request.Method == http.MethodGet {
				operation = jobdb.CellSecretInventory
			}
			caller := jobdb.WithCellSecretAdminCaller(request.Context(), "verified")
			request = request.WithContext(jobdb.WithCellSecretAdministration(caller, "verified", "p", operation))
		}
		handler.ServeHTTP(writer, request)
	}))
	defer server.Close()
	run := func(stdin string, args ...string) (string, error) {
		t.Helper()
		cmd := NewRootCmd()
		cmd.SetArgs(append([]string{"secrets", "--project", "p", "--cell-id", cell.ID, "--url", server.URL}, args...))
		var output bytes.Buffer
		cmd.SetOut(&output)
		cmd.SetErr(&output)
		cmd.SetIn(strings.NewReader(stdin))
		err := cmd.ExecuteContext(ctx)
		require.NotContains(t, output.String(), auth)
		require.NotContains(t, output.String(), "VALUE-CANARY")
		return output.String(), err
	}
	empty := filepath.Join(t.TempDir(), "empty")
	require.NoError(t, os.WriteFile(empty, nil, 0600))
	output, err := run("", "set", "escaped/name%2f", "--if-absent", "--value-file", empty)
	require.NoError(t, err)
	var first jobdb.CellSecretOverride
	require.NoError(t, json.Unmarshal([]byte(output), &first))
	require.Equal(t, "escaped/name%2f", first.Name)
	_, err = run("", "set", first.Name, "--if-absent", "--value-file", empty)
	require.ErrorIs(t, err, jobdb.ErrCellSecretPreconditionFailed)
	output, err = run("VALUE-CANARY", "set", first.Name, "--if-match", first.Revision, "--value-file", "-")
	require.NoError(t, err)
	var second jobdb.CellSecretOverride
	require.NoError(t, json.Unmarshal([]byte(output), &second))
	require.NotEqual(t, first.Revision, second.Revision)
	output, err = run("", "list")
	require.NoError(t, err)
	var inventory []jobdb.CellSecretOverride
	require.NoError(t, json.Unmarshal([]byte(output), &inventory))
	require.Equal(t, []jobdb.CellSecretOverride{second}, inventory)
	_, err = run("", "remove", first.Name, "--if-match", first.Revision)
	require.ErrorIs(t, err, jobdb.ErrCellSecretPreconditionFailed)
	_, err = run("", "remove", first.Name, "--if-match", second.Revision)
	require.NoError(t, err)
	_, err = run("", "remove", first.Name)
	require.NoError(t, err)
	_, err = run("", "set", first.Name, "--if-absent", "--if-match", first.Revision, "--value-file", empty)
	require.Error(t, err)
}

func TestCellSecretProviderOptInConfiguration(t *testing.T) {
	ctx := context.Background()
	for _, mode := range []string{"toy", "unknown", "non-first", "plugin-first", "valid", "absent"} {
		t.Run(mode, func(t *testing.T) {
			dir := t.TempDir()
			local := providerEntry{ID: "local", Type: "sqlite", Path: "secrets.db"}
			later := providerEntry{ID: "later", Type: "sqlite", Path: "later.db"}
			cfg := providerFile{Version: 1, CellSecretAdminProvider: local.ID, DevelopmentAdminProvider: local.ID, Providers: []providerEntry{local, later}}
			switch mode {
			case "unknown":
				cfg.CellSecretAdminProvider = "unknown"
			case "non-first":
				cfg.CellSecretAdminProvider = later.ID
			case "plugin-first":
				plugin := cliPlugin(t)
				cfg.Providers[0], cfg.Providers[1] = plugin, local
				cfg.CellSecretAdminProvider = plugin.ID
			case "absent":
				cfg.CellSecretAdminProvider = ""
			}
			configured, err := openSecretProviders(ctx, writeProviderFile(t, dir, cfg), mode != "toy")
			if mode != "valid" && mode != "absent" {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			defer configured.close()
			runtime, err := sqliteruntime.NewFromConfig(ctx, sqliteruntime.Config{DSN: ":memory:", Projects: celltest.UnrestrictedProjects{}, CellSecretBinding: configured.binding, SecretProvider: configured.provider})
			require.NoError(t, err)
			defer runtime.Close(ctx)
			cell, err := runtime.CreateCell(celltest.Context(ctx), jobdb.CreateCellRequest{TenantID: "p", Name: "owning", Repo: "example.test/owning"})
			require.NoError(t, err)
			decorated := configured.wrap(runtime)
			admin := decorated.(jobdb.CellSecretAdmin)
			caller := jobdb.WithCellSecretAdminCaller(ctx, "verified")
			inventory := jobdb.WithCellSecretAdministration(caller, "verified", "p", jobdb.CellSecretInventory)
			items, err := admin.ListCellSecretOverrides(inventory, jobdb.CellKey{TenantID: "p", CellID: cell.ID})
			if mode == "valid" {
				require.NoError(t, err)
				require.NotNil(t, items)
			} else {
				require.ErrorIs(t, err, jobdb.ErrCellSecretAdminUnsupported)
			}
		})
	}
}
