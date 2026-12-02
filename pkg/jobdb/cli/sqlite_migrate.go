package cli

import (
	"encoding/json"
	"fmt"
	"os"
	"strings"

	sqliteruntime "github.com/colony-2/jobdb/pkg/jobdb/runtime/sqlite"
	"github.com/spf13/cobra"
)

func newSQLiteCheckMigrateCmd() *cobra.Command { return newSQLiteGoalMigrationCmd(false) }
func newSQLiteMigrateCmd() *cobra.Command      { return newSQLiteGoalMigrationCmd(true) }
func newSQLiteRetirementCmd(convert bool) *cobra.Command {
	name := "check-retire-goals"
	usage := " --db PATH"
	if convert {
		name = "retire-goals"
		usage += " --backup BACKUP --writers-stopped"
	}
	var opts sqliteruntime.RetirementOptions
	cmd := &cobra.Command{
		Use: name + usage, Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if !cmd.Flags().Changed("db") && !cmd.InheritedFlags().Changed("db") {
				return fmt.Errorf("%s requires an explicit --db PATH", name)
			}
			path, err := cmd.Flags().GetString("db")
			if err != nil {
				return err
			}
			dsn, err := cmd.Flags().GetString("sqlite-dsn")
			if err != nil {
				return err
			}
			if strings.TrimSpace(dsn) != "" || strings.TrimSpace(os.Getenv(sqliteDSNEnvVar)) != "" {
				return fmt.Errorf("%s uses --db PATH; remove --sqlite-dsn and %s overrides", name, sqliteDSNEnvVar)
			}
			encoder := json.NewEncoder(cmd.OutOrStdout())
			encoder.SetIndent("", "  ")
			if convert {
				report, err := sqliteruntime.RetireGoals(cmd.Context(), path, opts)
				if encodeErr := encoder.Encode(report); encodeErr != nil {
					return encodeErr
				}
				return err
			}
			report, err := sqliteruntime.CheckGoalRetirement(cmd.Context(), path)
			if encodeErr := encoder.Encode(report); encodeErr != nil {
				return encodeErr
			}
			return err
		},
	}
	if convert {
		cmd.Flags().StringVar(&opts.Backup, "backup", "", "separate consistent SQLite snapshot of the stopped source")
		cmd.Flags().BoolVar(&opts.WritersStopped, "writers-stopped", false, "attest that all writers and their supervisors are stopped")
	}
	return cmd
}
func newSQLiteGoalMigrationCmd(convert bool) *cobra.Command {
	name := "check-migrate"
	short := "Inspect an existing SQLite database for offline format conversion"
	if convert {
		name = "migrate"
		short = "Convert an existing SQLite database after stopping every writer and backing it up"
	}
	return &cobra.Command{
		Use:   name + " --db PATH",
		Short: short,
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if !cmd.Flags().Changed("db") && !cmd.InheritedFlags().Changed("db") {
				return fmt.Errorf("%s requires an explicit --db PATH", name)
			}
			path, err := cmd.Flags().GetString("db")
			if err != nil {
				return err
			}
			dsn, err := cmd.Flags().GetString("sqlite-dsn")
			if err != nil {
				return err
			}
			if strings.TrimSpace(dsn) != "" || strings.TrimSpace(os.Getenv(sqliteDSNEnvVar)) != "" {
				return fmt.Errorf("%s uses --db PATH; remove --sqlite-dsn and %s overrides", name, sqliteDSNEnvVar)
			}
			var report sqliteruntime.GoalMigrationReport
			var checkErr error
			if convert {
				report, checkErr = sqliteruntime.MigrateGoals(cmd.Context(), path)
			} else {
				report, checkErr = sqliteruntime.CheckGoalMigration(cmd.Context(), path)
			}
			encoder := json.NewEncoder(cmd.OutOrStdout())
			encoder.SetIndent("", "  ")
			if err := encoder.Encode(report); err != nil {
				return err
			}
			return checkErr
		},
	}
}
