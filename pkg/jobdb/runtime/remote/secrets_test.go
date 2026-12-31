package remote

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"path/filepath"
	"strings"
	"testing"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/celltest"
	"github.com/colony-2/jobdb/pkg/jobdb/internal/leaseauth"

	sqliteruntime "github.com/colony-2/jobdb/pkg/jobdb/runtime/sqlite"
	"github.com/stretchr/testify/require"
)

func secretsSQLite(t *testing.T) *sqliteruntime.Runtime {
	t.Helper()
	dir := t.TempDir()
	r, err := sqliteruntime.NewFromConfig(celltest.Context(context.Background()), sqliteruntime.Config{Projects: celltest.UnrestrictedProjects{}, DBPath: filepath.Join(dir, "jobs.db")})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, r.Close(celltest.Context(context.Background()))) })
	return r
}
func secretHTTP(t *testing.T, server, path, token, body string) (int, string) {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, server+path, strings.NewReader(body))
	require.NoError(t, err)
	req.Header.Set("Content-Type", "application/json")
	if token != "" {
		req.Header.Set("X-JobDB-Lease-Token", token)
	}
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	require.Equal(t, "no-store", resp.Header.Get("Cache-Control"))
	raw, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	return resp.StatusCode, string(raw)
}
func secretsPath(l jobdb.ExecutionLease) string {
	return fmt.Sprintf("/v1/tenants/%s/jobs/%s/leases/%s/secrets/resolve", l.Job().JobKey.TenantId, l.Job().JobKey.JobId, l.LeaseID())
}

type principalRuntime struct {
	*sqliteruntime.Runtime
	principal *string
	calls     int
}

func (r *principalRuntime) ResolveSecrets(ctx context.Context, req jobdb.ResolveSecretsRequest) (jobdb.SecretResolveResult, error) {
	claims, _ := leaseauth.ClaimsFromContext(ctx)
	r.principal = claims.Principal
	r.calls++
	return r.Runtime.ResolveSecrets(ctx, req)
}

func secretString(s string) *string { return &s }

func TestSecretDiagnosticsRedacted(t *testing.T) {
	value := jobdb.SecretValue{Value: "sensitive-value"}
	result := jobdb.SecretResolveResult{Secrets: map[string]jobdb.SecretValue{"token": value}}
	for _, v := range []any{value, &value, result, &result, jobdb.ResolveSecretsRequest{LeaseToken: "sensitive-value"}} {
		for _, format := range []string{"%v", "%+v", "%#v"} {
			require.NotContains(t, fmt.Sprintf(format, v), "sensitive-value")
		}
	}
	raw, err := json.Marshal(result)
	require.NoError(t, err)
	require.Contains(t, string(raw), "sensitive-value", "explicit response serialization must expose the requested value")
}
