package cli

import (
	"bytes"
	"encoding/json"
	"path/filepath"
	"testing"

	"github.com/colony-2/jobdb/pkg/jobdb/projectcatalog"
	"github.com/stretchr/testify/require"
)

func TestProjectInitializeAndInspectCLI(t *testing.T) {
	path := filepath.Join(t.TempDir(), "fresh.db")
	initializeCLIProjectFixture(t, path)
	cmd := newProjectsCmd()
	var out bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetArgs([]string{"installation", "inspect", "--database", path, "--participants-sha256", projectcatalog.InstallationDigest([]byte("explicit CLI test fixture participant inventory"))})
	require.NoError(t, cmd.Execute())
	var inventory struct {
		Format int `json:"format"`
	}
	require.NoError(t, json.Unmarshal(out.Bytes(), &inventory))
	require.Equal(t, 17, inventory.Format)
	require.Contains(t, out.String(), `"scopes":[]`)
	cmd = newProjectsCmd()
	cmd.SetArgs([]string{"installation", "initialize", "--database", path, "--participants-sha256", projectcatalog.InstallationDigest([]byte("fixture"))})
	require.ErrorContains(t, cmd.Execute(), "new database path")
}
