package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"github.com/colony-2/jobdb/pkg/jobdb/runtime/sqlite/internal/catalogstore"
	"github.com/colony-2/jobdb/pkg/jobdb/runtime/sqlite/internal/configstore"
	"log/slog"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/blobstore"
	"github.com/colony-2/jobdb/pkg/jobdb/configuration"
	"github.com/colony-2/jobdb/pkg/jobdb/projectcatalog"
	"github.com/colony-2/jobdb/pkg/jobdb/provider/workwait"
	"github.com/colony-2/jobdb/pkg/jobdb/runtime/sqlite/internal/chapterstore"
	sqliterowstore "github.com/colony-2/jobdb/pkg/jobdb/runtime/sqlite/internal/chapterstore/sqlite"
	sqlitesecrets "github.com/colony-2/jobdb/pkg/jobdb/runtime/sqlite/secretstore"
	"github.com/segmentio/ksuid"
	_ "modernc.org/sqlite"
)

const (
	sqliteDriverName             = "sqlite"
	defaultRemoteLeaseDuration   = 30 * time.Second
	defaultSQLiteBusyTimeoutMS   = 5000
	defaultInlineArtifactMaxSize = 256
)

// Config describes a local SQLite-backed jobdb runtime.
type Config struct {
	// Projects provides the catalog and durable write admission. Constructors never import projects.
	Projects jobdb.ProjectControl

	// MaxChapterApplicationPayloadBytes limits summed application bytes per chapter.
	// Zero uses 256 KiB; negative values are invalid. Metadata and artifacts are excluded.
	MaxChapterApplicationPayloadBytes int64
	ConfigurationLimits               jobdb.ConfigurationLimits
	// SecretProvider is independent of job storage and remains caller-owned.
	// If nil and no binding is supplied, a development store opens at <main database>.secrets.db (or in memory).
	SecretProvider jobdb.SecretProvider
	// CellSecretBinding is an alternative to SecretProvider. Its members are caller-owned.
	CellSecretBinding *CellSecretBinding
	SecretLimits      jobdb.SecretLimits
	// DSN is passed to modernc.org/sqlite. If empty, DBPath is used.
	DSN string
	// DBPath is the durable SQLite database path used when DSN is empty.
	DBPath string
	// BlobDir stores large chapter artifacts on local blobfs. If empty, it is derived from DBPath.
	BlobDir string
	// BlobStoreURI is a blob bucket URL for large chapter artifacts. If set, it overrides BlobDir.
	// blobfs:// is supported by default. Other schemes require an explicit provider import.
	BlobStoreURI string
	// MaxInlineArtifactBytes controls when artifacts move from rows to blobstore.
	MaxInlineArtifactBytes int64
	// Logger is used for runtime diagnostics.
	Logger *slog.Logger
	// WorkerID overrides the runtime's fallback worker id.
	WorkerID string
}

// Runtime is a SQLite WorkflowRuntime that composes scheduler rows, chapter
// rows, and Go CDK blob artifact storage.
type Runtime struct {
	workHints      workwait.Broker
	clock          func() time.Time
	resourceSample func() float64
	resourceFault  func(string) error
	jobdb.ProjectCatalog
	commentOperations
	projects jobdb.ProjectAdmission

	maxChapterApplicationPayloadBytes int64
	*configuration.Service
	configurationStore *configstore.SQLStore
	secretProvider     jobdb.SecretProvider
	devSecrets         *sqlitesecrets.Store
	cellSecretStore    *sqlitesecrets.Store
	secretLimits       jobdb.SecretLimits
	db                 *sql.DB
	ownsDB             bool
	catalogDB          *sql.DB
	resourceWriteErr   error
	chapterStore       *chapterstore.Store
	logger             *slog.Logger
	workerID           string

	closeOnce sync.Once
	closeErr  error
}

var _ jobdb.WorkflowRuntime = (*Runtime)(nil)

// New builds a runtime around a caller-owned SQLite handle.
func New(db *sql.DB, opts ...Option) (*Runtime, error) {
	if db == nil {
		return nil, fmt.Errorf("sqlite runtime: db is required")
	}
	cfg := runtimeOptions{
		logger:       slog.Default(),
		blobStoreURI: defaultBlobStoreURI(),
	}
	for _, opt := range opts {
		opt(&cfg)
	}
	if err := validateCellSecretBinding(cfg.secretProvider, cfg.cellSecretBinding); err != nil {
		return nil, err
	}
	if cfg.maxChapterApplicationPayloadBytes < 0 {
		return nil, fmt.Errorf("chapter application payload limit cannot be negative")
	}
	if cfg.workerID == "" {
		cfg.workerID = defaultWorkerID()
	}
	if err := migrate(ctxOrBackground(nil), db); err != nil {
		return nil, err
	}
	chapterStore, err := buildChapterStore(db, cfg.blobStoreURI, cfg.maxInlineArtifactBytes, cfg.logger)
	if err != nil {
		return nil, err
	}
	if cfg.projects == nil {
		catalogStore, e := catalogstore.New(db)
		if e != nil {
			return nil, e
		}
		cfg.projects = &projectcatalog.Service{Store: catalogStore}
	}
	storeConfig, err := configstore.New(context.Background(), db, cfg.projects)
	if err != nil {
		_ = chapterStore.Close(context.Background())
		return nil, err
	}

	rt := &Runtime{
		ProjectCatalog: cfg.projects, projects: cfg.projects,
		maxChapterApplicationPayloadBytes: cfg.maxChapterApplicationPayloadBytes,
		Service:                           &configuration.Service{Store: storeConfig, Limits: cfg.configurationLimits, Projects: cfg.projects},
		configurationStore:                storeConfig,
		db:                                db,
		chapterStore:                      chapterStore,
		logger:                            cfg.logger,
		workerID:                          cfg.workerID,
		secretProvider:                    cfg.secretProvider,
		secretLimits:                      cfg.secretLimits,
	}
	if cfg.secretProvider == nil && cfg.cellSecretBinding == nil {
		rt.devSecrets, err = openDefaultSecrets(context.Background(), db, cfg.secretLimits)
		if err != nil {
			_ = chapterStore.Close(context.Background())
			return nil, err
		}
	}
	rt.initComments()
	rt.bindCellSecrets(cfg.cellSecretBinding)
	return rt, nil
}

// NewFromConfig opens a SQLite database, creates a chapter store over the same
// *sql.DB rowstore, and returns the composed runtime.
func NewFromConfig(ctx context.Context, cfg Config) (*Runtime, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := validateCellSecretBinding(cfg.SecretProvider, cfg.CellSecretBinding); err != nil {
		return nil, err
	}
	if cfg.MaxChapterApplicationPayloadBytes < 0 {
		return nil, fmt.Errorf("chapter application payload limit cannot be negative")
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}
	dsn, dbPath, err := resolveDSN(cfg)
	if err != nil {
		return nil, err
	}
	if dbPath != "" {
		if err := os.MkdirAll(filepath.Dir(dbPath), 0o755); err != nil {
			return nil, fmt.Errorf("sqlite runtime: create db dir: %w", err)
		}
	}
	db, err := sql.Open(sqliteDriverName, dsn)
	if err != nil {
		return nil, fmt.Errorf("sqlite runtime: open db: %w", err)
	}
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	cleanupDB := true
	defer func() {
		if cleanupDB {
			_ = db.Close()
		}
	}()

	if err := migrate(ctx, db); err != nil {
		return nil, err
	}
	if err := configureSQLite(ctx, db); err != nil {
		return nil, err
	}

	blobURI, err := resolveConfiguredBlobStoreURI(cfg, dbPath)
	if err != nil {
		return nil, err
	}
	chapterStore, err := buildChapterStore(db, blobURI, cfg.MaxInlineArtifactBytes, logger)
	if err != nil {
		return nil, err
	}

	workerID := cfg.WorkerID
	if workerID == "" {
		workerID = defaultWorkerID()
	}
	var store *sqlitesecrets.Store
	if cfg.SecretProvider == nil && cfg.CellSecretBinding == nil {
		store, err = openDefaultSecrets(ctx, db, cfg.SecretLimits)
		if err != nil {
			_ = chapterStore.Close(ctx)
			return nil, err
		}
	}
	if cfg.Projects == nil {
		catalogStore, e := catalogstore.New(db)
		if e != nil {
			return nil, e
		}
		cfg.Projects = &projectcatalog.Service{Store: catalogStore}
	}
	storeConfig, err := configstore.New(ctx, db, cfg.Projects)
	if err != nil {
		_ = chapterStore.Close(ctx)
		if store != nil {
			_ = store.Close()
		}
		return nil, err
	}

	cleanupDB = false
	rt := &Runtime{
		ProjectCatalog: cfg.Projects, projects: cfg.Projects,
		maxChapterApplicationPayloadBytes: cfg.MaxChapterApplicationPayloadBytes,
		Service:                           &configuration.Service{Store: storeConfig, Limits: cfg.ConfigurationLimits, Projects: cfg.Projects},
		configurationStore:                storeConfig,
		db:                                db,
		ownsDB:                            true,
		chapterStore:                      chapterStore,
		logger:                            logger,
		workerID:                          workerID,
		devSecrets:                        store,
		secretProvider:                    cfg.SecretProvider,
		secretLimits:                      cfg.SecretLimits,
	}
	rt.initComments()
	rt.bindCellSecrets(cfg.CellSecretBinding)
	return rt, nil
}

// Close releases runtime-owned resources, including the default secrets store.
// Caller-supplied database handles and secret providers remain open.
func (r *Runtime) Close(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if r == nil {
		return nil
	}
	r.closeOnce.Do(func() {
		var errs []error
		if r.devSecrets != nil {
			errs = append(errs, r.devSecrets.Close())
		}
		if r.chapterStore != nil {
			errs = append(errs, r.chapterStore.Close(ctx))
		}
		if r.ownsDB && r.db != nil {
			errs = append(errs, r.db.Close())
		}
		if r.catalogDB != nil {
			errs = append(errs, r.catalogDB.Close())
		}
		r.closeErr = errors.Join(errs...)
	})
	return r.closeErr
}

type runtimeOptions struct {
	projects jobdb.ProjectControl

	maxChapterApplicationPayloadBytes int64
	configurationLimits               jobdb.ConfigurationLimits
	secretProvider                    jobdb.SecretProvider
	cellSecretBinding                 *CellSecretBinding
	secretLimits                      jobdb.SecretLimits
	logger                            *slog.Logger
	workerID                          string
	blobStoreURI                      string
	maxInlineArtifactBytes            int64
}

// Option customizes New.
type Option func(*runtimeOptions)

func WithLogger(logger *slog.Logger) Option {
	return func(o *runtimeOptions) {
		if logger != nil {
			o.logger = logger
		}
	}
}

func WithWorkerID(workerID string) Option {
	return func(o *runtimeOptions) {
		o.workerID = workerID
	}
}

func WithBlobStoreURI(uri string) Option {
	return func(o *runtimeOptions) {
		if strings.TrimSpace(uri) != "" {
			o.blobStoreURI = uri
		}
	}
}

func WithMaxInlineArtifactBytes(limit int64) Option {
	return func(o *runtimeOptions) {
		o.maxInlineArtifactBytes = limit
	}
}

func (r *Runtime) validate() error {
	if r == nil {
		return fmt.Errorf("sqlite runtime is required")
	}
	if r.db == nil {
		return fmt.Errorf("sqlite runtime db is required")
	}
	if r.chapterStore == nil {
		return fmt.Errorf("sqlite runtime chapter store is required")
	}
	return nil
}

func (r *Runtime) requestWorkerID(workerID string) string {
	if workerID != "" {
		return workerID
	}
	return r.workerID
}

func defaultWorkerID() string {
	host, err := os.Hostname()
	if err != nil || host == "" {
		host = "jobdb"
	}
	return fmt.Sprintf("%s:%d-%s", host, os.Getpid(), ksuid.New().String())
}

func buildChapterStore(db *sql.DB, blobURI string, maxInline int64, logger *slog.Logger) (*chapterstore.Store, error) {
	rows, err := sqliterowstore.New(db)
	if err != nil {
		return nil, fmt.Errorf("sqlite runtime: create chapter rowstore: %w", err)
	}
	blobs, err := blobstore.OpenURI(blobURI)
	if err != nil {
		return nil, fmt.Errorf("sqlite runtime: create chapter blobstore: %w", err)
	}
	store, err := chapterstore.New(rows, blobs, chapterstore.Config{
		MaxInlineArtifactBytes: maxInline,
		Logger:                 logger,
	})
	if err != nil {
		return nil, fmt.Errorf("sqlite runtime: create chapter store: %w", err)
	}
	return store, nil
}

func resolveConfiguredBlobStoreURI(cfg Config, dbPath string) (string, error) {
	if strings.TrimSpace(cfg.BlobStoreURI) != "" {
		return cfg.BlobStoreURI, nil
	}
	blobDir, err := resolveBlobDir(cfg, dbPath)
	if err != nil {
		return "", err
	}
	if err := os.MkdirAll(blobDir, 0o755); err != nil {
		return "", fmt.Errorf("sqlite runtime: create blob dir: %w", err)
	}
	return "blobfs://" + filepath.ToSlash(blobDir), nil
}

func defaultBlobStoreURI() string {
	path, err := filepath.Abs("jobdb-blobs")
	if err != nil {
		path = "jobdb-blobs"
	}
	return "blobfs://" + filepath.ToSlash(path)
}

func resolveDSN(cfg Config) (dsn string, dbPath string, err error) {
	if strings.TrimSpace(cfg.DSN) != "" {
		return cfg.DSN, "", nil
	}
	path := strings.TrimSpace(cfg.DBPath)
	if path == "" {
		path = "jobdb.db"
	}
	abs, err := filepath.Abs(path)
	if err != nil {
		return "", "", fmt.Errorf("sqlite runtime: resolve db path: %w", err)
	}
	return (&url.URL{Scheme: "file", Path: abs}).String(), abs, nil
}

func resolveBlobDir(cfg Config, dbPath string) (string, error) {
	if strings.TrimSpace(cfg.BlobDir) != "" {
		return filepath.Abs(cfg.BlobDir)
	}
	if dbPath != "" {
		return dbPath + ".blobs", nil
	}
	return filepath.Abs("jobdb.blobs")
}

func configureSQLite(ctx context.Context, db *sql.DB) error {
	pragmas := []string{
		"PRAGMA foreign_keys = ON",
		fmt.Sprintf("PRAGMA busy_timeout = %d", defaultSQLiteBusyTimeoutMS),
		"PRAGMA journal_mode = WAL",
		"PRAGMA synchronous = NORMAL",
	}
	for _, pragma := range pragmas {
		if _, err := db.ExecContext(ctx, pragma); err != nil {
			return fmt.Errorf("sqlite runtime: %s: %w", pragma, err)
		}
	}
	return nil
}

func ctxOrBackground(ctx context.Context) context.Context {
	if ctx == nil {
		return context.Background()
	}
	return ctx
}

// WithSecretProvider sets a caller-owned provider independently of job storage.
func WithSecretProvider(provider jobdb.SecretProvider) Option {
	return func(o *runtimeOptions) { o.secretProvider = provider }
}

// WithSecretLimits bounds provider calls and their results.
func WithSecretLimits(limits jobdb.SecretLimits) Option {
	return func(o *runtimeOptions) { o.secretLimits = limits }
}

// WithConfigurationLimits bounds tenant configuration reads and writes.
func WithConfigurationLimits(limits jobdb.ConfigurationLimits) Option {
	return func(o *runtimeOptions) { o.configurationLimits = limits }
}

func WithMaxChapterApplicationPayloadBytes(limit int64) Option {
	return func(o *runtimeOptions) { o.maxChapterApplicationPayloadBytes = limit }
}
func (r *Runtime) ChapterApplicationPayloadLimit() int64 { return r.maxChapterApplicationPayloadBytes }

// WithProjects composes an explicit catalog, primarily for independent stores.
func WithProjects(projects jobdb.ProjectControl) Option {
	return func(o *runtimeOptions) { o.projects = projects }
}
