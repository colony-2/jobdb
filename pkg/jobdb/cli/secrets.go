package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/internal/secretsutil"
	"github.com/spf13/cobra"
)

func newSecretsCmd() *cobra.Command {
	var tenant, baseURL, cellID string
	root := &cobra.Command{Use: "secrets", Short: "Manage SQLite development secrets or authorized cell overrides", Args: cobra.NoArgs}
	addProjectSelector(root, &tenant, true)
	root.PersistentFlags().StringVar(&cellID, "cell-id", "", "immutable cell ID for protected secret override administration")
	root.PersistentFlags().StringVarP(&baseURL, "url", "u", "http://127.0.0.1:9047", "SQLite runtime server URL")
	root.AddCommand(&cobra.Command{
		Use: "list", Short: "List SQLite development secret names as JSON (no values)", Args: cobra.NoArgs,
		Long: "With --cell-id, print explicit override names, scope and revisions; requires trusted deployment authorization. Without --cell-id, print project default names only from a trusted development listener; do not expose that route on public ingress.",
		RunE: func(cmd *cobra.Command, _ []string) error {
			if tenant == "" {
				return fmt.Errorf("--project is required: %w", jobdb.ErrInvalidSecretRequest)
			}
			if !utf8.ValidString(tenant) {
				return fmt.Errorf("--project must be valid UTF-8: %w", jobdb.ErrInvalidSecretRequest)
			}
			if cmd.Flags().Changed("cell-id") {
				return runCellSecretAdmin(cmd, baseURL, jobdb.CellKey{TenantID: tenant, CellID: cellID}, "list", "", "", false, "")
			}
			target, err := devSecretURL(baseURL, tenant, "list")
			if err != nil {
				return err
			}
			ctx, cancel := context.WithTimeout(cmd.Context(), 10*time.Second)
			defer cancel()
			req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
			if err != nil {
				return jobdb.ErrInvalidSecretRequest
			}
			resp, err := devSecretHTTPClient().Do(req)
			if err != nil {
				return fmt.Errorf("secret list request could not complete; check --url (-u) and server availability: %w", secretsutil.SafeError(err))
			}
			defer resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				return fmt.Errorf("secret listing returned HTTP %d; check the project ID, trusted listener, and SQLite administration store: %w", resp.StatusCode, secretsutil.StatusError(resp.StatusCode))
			}
			limit := (jobdb.SecretLimits{}).WithDefaults().MaxResponseBytes
			raw, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
			if err != nil {
				return secretsutil.SafeError(err)
			}
			if int64(len(raw)) > limit {
				return jobdb.ErrSecretRequestTooLarge
			}
			var names []string
			if !utf8.Valid(raw) || json.Unmarshal(raw, &names) != nil || names == nil {
				return jobdb.ErrSecretResolutionFailed
			}
			for index, name := range names {
				if name == "" || index > 0 && names[index-1] >= name {
					return jobdb.ErrSecretResolutionFailed
				}
			}
			return json.NewEncoder(cmd.OutOrStdout()).Encode(names)
		},
	})
	for _, op := range []string{"set", "remove"} {
		var valueFile, expectedRevision string
		var ifAbsent bool
		cmd := &cobra.Command{Use: op + " NAME", Short: op + " a development project secret or a protected cell override", Args: cobra.ExactArgs(1)}
		cmd.Flags().StringVar(&expectedRevision, "if-match", "", "require this override revision (requires --cell-id)")
		if op == "set" {
			cmd.Flags().BoolVar(&ifAbsent, "if-absent", false, "only create a new override (requires --cell-id)")
			cmd.MarkFlagsMutuallyExclusive("if-match", "if-absent")
			cmd.Aliases = []string{"add"}
			cmd.Flags().StringVarP(&valueFile, "value-file", "f", "", "UTF-8 value file, or - for stdin (required)")
		}
		cmd.RunE = func(cmd *cobra.Command, args []string) error {
			if tenant == "" {
				return fmt.Errorf("--project is required: %w", jobdb.ErrInvalidSecretRequest)
			}
			if !utf8.ValidString(tenant) {
				return fmt.Errorf("--project must be valid UTF-8: %w", jobdb.ErrInvalidSecretRequest)
			}
			if args[0] == "" || !utf8.ValidString(args[0]) {
				return fmt.Errorf("secret name must be nonempty UTF-8: %w", jobdb.ErrInvalidSecretRequest)
			}
			if cmd.Flags().Changed("cell-id") {
				if cmd.Flags().Changed("if-match") && !secretsutil.CellAdminRevision(expectedRevision) {
					return fmt.Errorf("--if-match requires an opaque revision from the cell secret API: %w", jobdb.ErrInvalidSecretRequest)
				}
				return runCellSecretAdmin(cmd, baseURL, jobdb.CellKey{TenantID: tenant, CellID: cellID}, op, args[0], valueFile, ifAbsent, expectedRevision)
			}
			if cmd.Flags().Changed("if-match") || cmd.Flags().Changed("if-absent") {
				return fmt.Errorf("secret override preconditions require --cell-id: %w", jobdb.ErrInvalidSecretRequest)
			}
			body := map[string]string{"name": args[0]}
			if op == "set" {
				if valueFile == "" {
					return fmt.Errorf("--value-file (-f) is required: %w", jobdb.ErrInvalidSecretRequest)
				}
				var reader io.Reader = cmd.InOrStdin()
				if valueFile != "-" {
					file, err := os.Open(valueFile)
					if err != nil {
						return fmt.Errorf("secret value file could not be opened; check --value-file (-f), file existence, and read permissions")
					}
					defer file.Close()
					reader = file
				}
				limit := (jobdb.SecretLimits{}).WithDefaults().MaxResponseBytes
				value, err := io.ReadAll(io.LimitReader(reader, limit+1))
				if err != nil {
					return fmt.Errorf("secret value could not be read; check --value-file (-f) or stdin")
				}
				if int64(len(value)) > limit {
					return jobdb.ErrSecretRequestTooLarge
				}
				if !utf8.Valid(value) {
					return fmt.Errorf("secret value must be valid UTF-8: %w", jobdb.ErrInvalidSecretRequest)
				}
				body["value"] = string(value)
			}
			raw, _ := json.Marshal(body)
			if int64(len(raw)) > (jobdb.SecretLimits{}).WithDefaults().MaxResponseBytes {
				return jobdb.ErrSecretRequestTooLarge
			}
			target, err := devSecretURL(baseURL, tenant, op)
			if err != nil {
				return err
			}
			ctx, cancel := context.WithTimeout(cmd.Context(), 10*time.Second)
			defer cancel()
			req, err := http.NewRequestWithContext(ctx, http.MethodPost, target, bytes.NewReader(raw))
			if err != nil {
				return jobdb.ErrInvalidSecretRequest
			}
			req.Header.Set("Content-Type", "application/json")
			resp, err := devSecretHTTPClient().Do(req)
			if err != nil {
				return fmt.Errorf("secret administration request could not complete; check --url (-u) and server availability: %w", secretsutil.SafeError(err))
			}
			defer resp.Body.Close()
			if resp.StatusCode != http.StatusNoContent {
				return fmt.Errorf("secret administration server returned HTTP %d: %w", resp.StatusCode, secretsutil.StatusError(resp.StatusCode))
			}
			_, err = fmt.Fprintf(cmd.OutOrStdout(), "%s secret %q for project %q\n", op, args[0], tenant)
			return err
		}
		root.AddCommand(cmd)
	}
	return root
}

func devSecretURL(baseURL, tenant, op string) (string, error) {
	base, err := url.Parse(baseURL)
	if err != nil || (base.Scheme != "http" && base.Scheme != "https") || base.Host == "" || base.User != nil || base.RawQuery != "" || base.Fragment != "" {
		return "", fmt.Errorf("invalid server URL")
	}
	return strings.TrimRight(base.String(), "/") + "/dev/v1/tenants/" + url.PathEscape(tenant) + "/secrets/" + op, nil
}

func devSecretHTTPClient() *http.Client {
	return &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
}
