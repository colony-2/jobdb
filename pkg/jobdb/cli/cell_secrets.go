package cli

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/internal/secretsutil"
	"github.com/colony-2/jobdb/pkg/jobdb/runtime/remote"
	"github.com/spf13/cobra"
)

func runCellSecretAdmin(cmd *cobra.Command, baseURL string, key jobdb.CellKey, op, name, valueFile string, ifAbsent bool, revision string) error {
	if !secretsutil.CellAdminSegment(key.CellID) {
		return fmt.Errorf("--cell-id must be nonempty UTF-8: %w", jobdb.ErrInvalidSecretRequest)
	}
	base, err := administrationServerURL(baseURL)
	if err != nil {
		return err
	}
	client, err := remote.New(base, &http.Client{Transport: configurationAuthTransport{token: os.Getenv("JOBDB_BEARER_TOKEN")}})
	if err != nil {
		return jobdb.ErrInvalidSecretRequest
	}
	ctx := cmd.Context()
	switch op {
	case "list":
		items, err := client.ListCellSecretOverrides(ctx, key)
		if err != nil {
			return fmt.Errorf("list cell secret overrides: %w", err)
		}
		return json.NewEncoder(cmd.OutOrStdout()).Encode(items)
	case "set":
		value, err := readCellSecretValue(cmd, valueFile)
		if err != nil {
			return err
		}
		item, err := client.SetCellSecretOverride(ctx, jobdb.SetCellSecretOverrideRequest{CellKey: key, Name: name, Value: value, IfAbsent: ifAbsent, ExpectedRevision: revision})
		if err != nil {
			return fmt.Errorf("set cell secret override: %w", err)
		}
		return json.NewEncoder(cmd.OutOrStdout()).Encode(item)
	case "remove":
		if err := client.RemoveCellSecretOverride(ctx, jobdb.RemoveCellSecretOverrideRequest{CellKey: key, Name: name, ExpectedRevision: revision}); err != nil {
			return fmt.Errorf("remove cell secret override: %w", err)
		}
		_, err := fmt.Fprintf(cmd.OutOrStdout(), "removed cell secret override %q for project %q, cell %q\n", name, key.TenantID, key.CellID)
		return err
	}
	return jobdb.ErrInvalidSecretRequest
}

func readCellSecretValue(cmd *cobra.Command, path string) (string, error) {
	if path == "" {
		return "", fmt.Errorf("--value-file (-f) is required: %w", jobdb.ErrInvalidSecretRequest)
	}
	var reader io.Reader = cmd.InOrStdin()
	if path != "-" {
		file, err := os.Open(path)
		if err != nil {
			return "", fmt.Errorf("secret value file could not be opened; check --value-file (-f), file existence, and read permissions")
		}
		defer file.Close()
		reader = file
	}
	limit := jobdb.SecretLimits{}.WithDefaults().MaxResponseBytes
	value, err := io.ReadAll(io.LimitReader(reader, limit+1))
	if err != nil {
		return "", fmt.Errorf("secret value could not be read; check --value-file (-f) or stdin")
	}
	if int64(len(value)) > limit {
		return "", jobdb.ErrSecretRequestTooLarge
	}
	return string(value), nil
}
