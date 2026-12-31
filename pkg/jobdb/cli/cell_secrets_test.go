package cli

import (
	"context"
	"testing"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/celltest"
	sqliteruntime "github.com/colony-2/jobdb/pkg/jobdb/runtime/sqlite"
	"github.com/stretchr/testify/require"
)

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
