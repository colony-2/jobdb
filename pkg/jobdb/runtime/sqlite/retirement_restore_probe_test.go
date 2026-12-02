package sqlite

import (
	"archive/tar"
	"bytes"
	"context"
	_ "embed"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

//go:embed testdata/retirement_restore_probe.go.txt
var retirementRestoreProbe string

func probeRestoredRuntime(test *testing.T, path string, format int) {
	test.Helper()
	pin := map[int]string{
		11: "47b4a9518ae2037781480f9c6cdf55a658cf8914",
		12: "47b4a9518ae2037781480f9c6cdf55a658cf8914",
		13: "05238600e743697cb902630ad9dfc6e1728ba744",
		14: "86f7ba9bc009ca5dc851a7e8a0057c63d788bc8b",
		15: "96420cb21738e6702dca0b9d8afb622733a23a4e",
	}[format]
	require.NotEmpty(test, pin)
	projectConfig := ""
	if format >= 14 {
		projectConfig = "cfg.Projects = celltest.UnrestrictedProjects{}"
	}
	probe := strings.Replace(retirementRestoreProbe, "PROJECT_CONFIG", projectConfig, 1)
	output := runPinnedRetirementProbe(test, pin, probe, path)
	require.Contains(test, string(output), "restored job, chapter, artifact, submit and retry verified")
	test.Logf("format %d old runtime %s: %s", format, pin, bytes.TrimSpace(output))
}

func runPinnedRetirementProbe(test *testing.T, pin, probe string, args ...string) []byte {
	test.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	root, err := exec.CommandContext(ctx, "git", "rev-parse", "--show-toplevel").CombinedOutput()
	require.NoError(test, err, "%s", root)
	archiveCommand := exec.CommandContext(ctx, "git", "archive", "--format=tar", pin, "go.mod", "go.sum", "pkg")
	archiveCommand.Dir = strings.TrimSpace(string(root))
	var archiveErrors bytes.Buffer
	archiveCommand.Stderr = &archiveErrors
	archive, err := archiveCommand.Output()
	require.NoError(test, err, "archive old runtime %s: %s", pin, archiveErrors.String())
	dir := test.TempDir()
	reader := tar.NewReader(bytes.NewReader(archive))
	for {
		entry, err := reader.Next()
		if err == io.EOF {
			break
		}
		require.NoError(test, err)
		if entry.Typeflag != tar.TypeReg || !filepath.IsLocal(entry.Name) {
			continue
		}
		destination := filepath.Join(dir, entry.Name)
		require.NoError(test, os.MkdirAll(filepath.Dir(destination), 0700))
		content, err := io.ReadAll(reader)
		require.NoError(test, err)
		require.NoError(test, os.WriteFile(destination, content, 0600))
	}
	const probePath = "pkg/retirement_probe/main.go"
	require.NoError(test, os.MkdirAll(filepath.Join(dir, filepath.Dir(probePath)), 0700))
	require.NoError(test, os.WriteFile(filepath.Join(dir, probePath), []byte(probe), 0600))
	cmd := exec.CommandContext(ctx, "go", append([]string{"run", "-mod=readonly", probePath}, args...)...)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "GOWORK=off", "GOFLAGS=")
	output, err := cmd.CombinedOutput()
	require.NoError(test, err, "old runtime %s: %s", pin, output)
	return output
}
