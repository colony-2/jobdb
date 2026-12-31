package cli

import (
	"context"
	"errors"
	"fmt"
	"log"
	"log/slog"
	"net"
	"net/http"
	"os"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/projectcatalog"
	remoteruntime "github.com/colony-2/jobdb/pkg/jobdb/runtime/remote"
	sqliteruntime "github.com/colony-2/jobdb/pkg/jobdb/runtime/sqlite"
	toyruntime "github.com/colony-2/jobdb/pkg/jobdb/runtime/toy"
	"github.com/spf13/cobra"

	_ "github.com/colony-2/jobdb/pkg/jobdb/blobstore/gocdk"
)

const (
	defaultListenAddr      = "127.0.0.1:9047"
	sqliteDSNEnvVar        = "JOBDB_SQLITE_DSN"
	defaultShutdownTimeout = 10 * time.Second
)

var serveHTTPFunc = ServeHTTP

// NewServerRootCmd assembles the in-process runtime and local maintenance command.
func NewServerRootCmd(name string) *cobra.Command {
	var listenAddr string
	var dbPath string
	var sqliteDSN string
	var blobDir string
	var blobStoreURI string
	var secretProvidersFile string

	cmd := &cobra.Command{
		Use:          name,
		Short:        "Run local jobdb runtime servers",
		SilenceUsage: true,
		Args:         cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			cfg := sqliteConfigFromFlags(dbPath, sqliteDSN, blobDir, blobStoreURI)
			cfg.MaxChapterApplicationPayloadBytes, _ = cmd.Flags().GetInt64("max-chapter-application-payload-bytes")
			return runSQLite(cmd.Context(), listenAddr, cfg, secretProvidersFile)
		},
	}

	cmd.AddCommand(
		newProjectsCmd(),
		newSQLiteCmd(&listenAddr, &dbPath, &sqliteDSN, &blobDir, &blobStoreURI, &secretProvidersFile),
		newToyCmd(&listenAddr, &secretProvidersFile),
		newHealthcheckCmd(),
	)
	cmd.PersistentFlags().Int64("max-chapter-application-payload-bytes", 262144, "maximum application payload bytes per chapter (excludes metadata and artifacts)")
	cmd.PersistentFlags().StringVar(&listenAddr, "listen", defaultListenAddr, "listen address for the HTTP API")
	cmd.PersistentFlags().StringVar(&dbPath, "db", "jobdb.db", "SQLite database path for the default embedded runtime")
	cmd.PersistentFlags().StringVar(&sqliteDSN, "sqlite-dsn", "", "SQLite DSN for the default embedded runtime (overrides --db and "+sqliteDSNEnvVar+")")
	cmd.PersistentFlags().StringVar(&blobDir, "blob-dir", "", "blobfs directory for large artifacts (defaults to <db>.blobs)")
	cmd.PersistentFlags().StringVar(&blobStoreURI, "blob-store-uri", "", "Go CDK blob bucket URL for large artifacts (overrides --blob-dir)")
	cmd.PersistentFlags().StringVar(&secretProvidersFile, "secret-providers-file", "", "JSON file selecting ordered secret providers and optional local development administration")

	return cmd
}

func newSQLiteCmd(listenAddr *string, dbPath *string, sqliteDSN *string, blobDir *string, blobStoreURI *string, secretProvidersFile *string) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "sqlite",
		Short: "Run a SQLite-backed embedded workflow runtime over HTTP",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			cfg := sqliteConfigFromFlags(*dbPath, *sqliteDSN, *blobDir, *blobStoreURI)
			cfg.MaxChapterApplicationPayloadBytes, _ = cmd.Flags().GetInt64("max-chapter-application-payload-bytes")
			return runSQLite(cmd.Context(), *listenAddr, cfg, *secretProvidersFile)
		},
	}
	cmd.AddCommand(newSQLiteCheckMigrateCmd(), newSQLiteMigrateCmd())
	cmd.AddCommand(newSQLiteRetirementCmd(false), newSQLiteRetirementCmd(true))
	return cmd
}

func newToyCmd(listenAddr *string, secretProvidersFile *string) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "toy",
		Short: "Run a toy workflow runtime over HTTP",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			limit, _ := cmd.Flags().GetInt64("max-chapter-application-payload-bytes")
			return runToy(cmd.Context(), *listenAddr, *secretProvidersFile, limit)
		},
	}

	return cmd
}

func runToy(ctx context.Context, listenAddr string, providersFile string, limits ...int64) error {
	var limit int64
	if len(limits) > 0 {
		limit = limits[0]
	}
	if limit < 0 {
		return fmt.Errorf("chapter application payload limit cannot be negative")
	}
	providers, err := openSecretProviders(ctx, providersFile)
	if err != nil {
		return err
	}
	defer providers.close()
	catalog := &projectcatalog.Service{Store: &projectcatalog.MemoryStore{}}
	admin := jobdb.WithProjectAdministration(ctx, func(context.Context) error { return nil })
	if err := catalog.Install(admin, projectcatalog.Installation{Manifest: projectcatalog.InstallationDigest([]byte("explicit fresh in-memory toy runtime; no retained stores"))}); err != nil {
		return err
	}
	runtime := toyruntime.New(toyruntime.WithProjects(catalog), toyruntime.WithSecretProvider(providers.provider), toyruntime.WithMaxChapterApplicationPayloadBytes(limit))
	if providers.provider == nil {
		slog.Info("no secret providers configured", "development_admin_provider", "none")
	}
	return serveHTTPFunc(ctx, listenAddr, bundledRuntimeHandler(listenAddr, providers.wrap(runtime)), nil)
}

func runSQLite(ctx context.Context, listenAddr string, cfg sqliteruntime.Config, providersFile string) error {
	providers, err := openSecretProviders(ctx, providersFile, true)
	if err != nil {
		return err
	}
	defer providers.close()
	if providers.binding != nil {
		cfg.CellSecretBinding = providers.binding
	} else if providers.provider != nil {
		cfg.SecretProvider = providers.provider
	}
	runtime, err := sqliteruntime.NewFromConfig(ctx, cfg)
	if err != nil {
		return fmt.Errorf("build SQLite runtime: %w", err)
	}
	// Also closes resources when listener creation fails before ServeHTTP cleanup.
	defer runtime.Close(context.Background())
	if providers.provider == nil && providers.binding == nil && cfg.SecretProvider == nil && cfg.CellSecretBinding == nil {
		slog.Info("secret provider ready", "provider", "sqlite", "type", "sqlite", "automatic", true, "development_admin", true)
	}
	log.Printf("using SQLite runtime")
	return serveHTTPFunc(ctx, listenAddr, bundledRuntimeHandler(listenAddr, providers.wrap(runtime)), runtime.Close)
}

func bundledRuntimeHandler(listenAddr string, runtime jobdb.WorkflowRuntime) http.Handler {
	host, _, err := net.SplitHostPort(listenAddr)
	if err == nil && net.ParseIP(host).IsLoopback() {
		return localCellAdministration(remoteruntime.NewDevelopmentServer(runtime))
	}
	return localCellAdministration(remoteruntime.NewServer(runtime))
}

func sqliteConfigFromFlags(dbPath string, sqliteDSN string, blobDir string, blobStoreURI string) sqliteruntime.Config {
	cfg := sqliteruntime.Config{
		DBPath:       dbPath,
		BlobDir:      blobDir,
		BlobStoreURI: blobStoreURI,
	}
	if sqliteDSN != "" {
		cfg.DSN = sqliteDSN
		cfg.DBPath = ""
		return cfg
	}
	if envValue := os.Getenv(sqliteDSNEnvVar); envValue != "" {
		cfg.DSN = envValue
		cfg.DBPath = ""
	}
	return cfg
}

// ServeHTTP runs the runtime HTTP server with a health endpoint and graceful shutdown.
func ServeHTTP(ctx context.Context, listenAddr string, handler http.Handler, cleanup func(context.Context) error) (err error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if cleanup != nil {
		defer func() {
			cleanupCtx, cancel := context.WithTimeout(context.Background(), defaultShutdownTimeout)
			defer cancel()
			err = errors.Join(err, cleanup(cleanupCtx))
		}()
	}

	listener, err := net.Listen("tcp", listenAddr)
	if err != nil {
		return fmt.Errorf("listen on %s: %w", listenAddr, err)
	}
	defer listener.Close()

	server := &http.Server{Handler: withHealthCheck(handler)}
	stopShutdown := make(chan struct{})
	shutdownDone := make(chan struct{})

	go func() {
		defer close(shutdownDone)
		select {
		case <-ctx.Done():
			shutdownCtx, cancel := context.WithTimeout(context.Background(), defaultShutdownTimeout)
			defer cancel()
			if server.Shutdown(shutdownCtx) != nil {
				_ = server.Close()
			}
		case <-stopShutdown:
		}
	}()

	log.Printf("serving runtime API on http://%s", listener.Addr().String())
	err = server.Serve(listener)
	if errors.Is(err, http.ErrServerClosed) {
		err = nil
	}

	if err != nil {
		_ = server.Close()
	}
	close(stopShutdown)
	<-shutdownDone

	return err
}

func withHealthCheck(handler http.Handler) http.Handler {
	if handler == nil {
		handler = http.NotFoundHandler()
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok\n"))
	})
	mux.Handle("/", handler)
	return mux
}

// The bundled development server exposes its existing administrative ingress.
// Production embedding supplies verified CellAuthority in authentication
// middleware instead of installing this local-development policy.
func localCellAdministration(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx := jobdb.WithCellAuthority(r.Context(), jobdb.CellAuthority{Principal: "local-administrator", TenantID: "*", Permissions: map[string]bool{"cells.create": true, "cells.get": true, "cells.list": true, "cells.update": true, "cells.retire": true, "cells.restore": true, "jobs.submit": true, "jobs.get": true, "jobs.list": true, "jobs.acquire": true}})
		ctx = jobdb.WithProjectAdministration(ctx, func(context.Context) error { return nil })
		ctx = jobdb.WithJobCancellationAuthorizer(ctx, func(context.Context, jobdb.JobKey) error { return nil })
		ctx = jobdb.WithJobReadAuthorizer(ctx, func(context.Context, jobdb.JobKey) error { return nil })
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}
