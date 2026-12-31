package cli

import (
	"context"
	"testing"

	"github.com/colony-2/jobdb/pkg/jobdb/projectcatalog"
	"github.com/stretchr/testify/require"
)

func initializeCLIProjectFixture(t *testing.T, path string) {
	t.Helper()
	cmd := NewServerRootCmd("jobdb-server")
	cmd.SetArgs([]string{"project", "installation", "initialize", "--database", path, "--participants-sha256", projectcatalog.InstallationDigest([]byte("explicit CLI test fixture participant inventory"))})
	require.NoError(t, cmd.ExecuteContext(context.Background()))
}
