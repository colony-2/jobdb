package remote

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/celltest"

	sqliteruntime "github.com/colony-2/jobdb/pkg/jobdb/runtime/sqlite"
	"github.com/colony-2/jobdb/pkg/jobdb/runtime/toy"

	"github.com/stretchr/testify/require"
)

type testSecretProvider func(context.Context, jobdb.SecretResolveRequest) (jobdb.SecretResolveResult, error)

func (f testSecretProvider) ResolveSecrets(ctx context.Context, req jobdb.SecretResolveRequest) (jobdb.SecretResolveResult, error) {
	return f(ctx, req)
}

func providerRuntime(t *testing.T, backend string, provider jobdb.SecretProvider) jobdb.WorkflowRuntime {
	t.Helper()
	if backend == "toy" {
		return toy.New(toy.WithSecretProvider(provider), toy.WithProjects(celltest.UnrestrictedProjects{}))
	}
	r, err := sqliteruntime.NewFromConfig(celltest.Context(context.Background()), sqliteruntime.Config{Projects: celltest.UnrestrictedProjects{}, DBPath: filepath.Join(t.TempDir(), "jobs.db"), SecretProvider: provider})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, r.Close(celltest.Context(context.Background()))) })
	return r
}
