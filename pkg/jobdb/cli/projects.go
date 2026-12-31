package cli

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"os"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/projectcatalog"
	"github.com/colony-2/jobdb/pkg/jobdb/runtime/sqlite"
	"github.com/spf13/cobra"
)

func newProjectsCmd() *cobra.Command {
	root := &cobra.Command{Use: "project", Short: "Maintain the local project catalog", Args: cobra.NoArgs}
	root.AddCommand(newProjectMaintenanceCmd())
	return root
}

func newProjectMaintenanceCmd() *cobra.Command {
	var dbPath, participants, inventoryPath string
	var seedIDs []string
	root := &cobra.Command{Use: "installation", Short: "Inspect or install a fenced SQLite project catalog", Long: "Run only with resource writers and independent providers fenced. Inventory all independent stores, backups and keys separately. These commands neither discover external stores nor establish a deployment fence."}
	root.PersistentFlags().StringVar(&dbPath, "database", "", "existing SQLite database path (required)")
	open := func() (*sql.DB, error) {
		if dbPath == "" {
			return nil, fmt.Errorf("--database is required")
		}
		if _, e := os.Stat(dbPath); e != nil {
			return nil, e
		}
		return sql.Open("sqlite", dbPath)
	}
	inspect := &cobra.Command{Use: "inspect", Short: "Hash current SQLite records without changing them", Args: cobra.NoArgs, RunE: func(cmd *cobra.Command, _ []string) error {
		db, e := open()
		if e != nil {
			return e
		}
		defer db.Close()
		inv, e := sqlite.InspectProjectInstallation(cmd.Context(), db, participants)
		if e != nil {
			return e
		}
		return json.NewEncoder(cmd.OutOrStdout()).Encode(inv)
	}}
	inspect.Flags().StringVar(&participants, "participants-sha256", "", "SHA-256 of the separately verified independent participant inventory")
	install := &cobra.Command{Use: "install", Short: "Recheck the saved inventory and atomically install legacy identities", Args: cobra.NoArgs, RunE: func(cmd *cobra.Command, _ []string) error {
		if inventoryPath == "" {
			return fmt.Errorf("--inventory is required")
		}
		f, e := os.Open(inventoryPath)
		if e != nil {
			return e
		}
		defer f.Close()
		var inv sqlite.ProjectInventory
		d := json.NewDecoder(io.LimitReader(f, 1<<20))
		d.DisallowUnknownFields()
		if e = d.Decode(&inv); e != nil {
			return e
		}
		if d.Decode(new(any)) != io.EOF {
			return fmt.Errorf("invalid inventory")
		}
		var seeds []projectcatalog.Seed
		for _, id := range seedIDs {
			seeds = append(seeds, projectcatalog.Seed{ID: id, Name: id})
		}
		db, e := open()
		if e != nil {
			return e
		}
		defer db.Close()
		ctx := jobdb.WithProjectAdministration(cmd.Context(), func(context.Context) error { return nil })
		return sqlite.InstallProjectCatalog(ctx, db, inv, seeds)
	}}
	install.Flags().StringVar(&inventoryPath, "inventory", "", "saved inspect output to recheck (required)")
	install.Flags().StringSliceVar(&seedIDs, "seed", nil, "approved legacy IDs, each kept as its creation name (c2 and/or 0)")
	initialize := &cobra.Command{Use: "initialize", Short: "Explicitly initialize a fresh SQLite database with an empty catalog", Args: cobra.NoArgs, RunE: func(cmd *cobra.Command, _ []string) error {
		if dbPath == "" || participants == "" {
			return fmt.Errorf("--database and --participants-sha256 are required")
		}
		if _, e := os.Stat(dbPath); !os.IsNotExist(e) {
			return fmt.Errorf("initialize requires a new database path")
		}
		file, e := os.OpenFile(dbPath, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0600)
		if e != nil {
			return e
		}
		if e = file.Close(); e != nil {
			return e
		}
		db, e := sql.Open("sqlite", dbPath)
		if e != nil {
			return e
		}
		defer db.Close()
		if e = sqlite.InitializeProjectStorage(cmd.Context(), db); e != nil {
			return e
		}

		inv, e := sqlite.InspectProjectInstallation(cmd.Context(), db, participants)
		if e != nil {
			return e
		}
		ctx := jobdb.WithProjectAdministration(cmd.Context(), func(context.Context) error { return nil })
		return sqlite.InstallProjectCatalog(ctx, db, inv, nil)
	}}
	initialize.Flags().StringVar(&participants, "participants-sha256", "", "SHA-256 of the verified independent participant inventory")
	root.AddCommand(initialize)

	root.AddCommand(inspect, install)
	return root
}
