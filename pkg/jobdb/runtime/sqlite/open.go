package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/url"
	"path/filepath"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/blobstore"
	"github.com/colony-2/jobdb/pkg/jobdb/configuration"
	"github.com/colony-2/jobdb/pkg/jobdb/projectcatalog"
	"github.com/colony-2/jobdb/pkg/jobdb/runtime/sqlite/internal/catalogstore"
	"github.com/colony-2/jobdb/pkg/jobdb/runtime/sqlite/internal/chapterstore"
	rowsqlite "github.com/colony-2/jobdb/pkg/jobdb/runtime/sqlite/internal/chapterstore/sqlite"
	"github.com/colony-2/jobdb/pkg/jobdb/runtime/sqlite/internal/configstore"
)

// OpenOptions selects an existing SQLite database by literal file path and mode.
// Optional provider bindings must already be configured and remain caller-owned.
type OpenOptions struct {
	DBPath                            string
	Mode                              jobdb.OpenMode
	BlobStore                         blobstore.BlobStore
	SecretProvider                    jobdb.SecretProvider
	CellSecretBinding                 *CellSecretBinding
	MaxInlineArtifactBytes            int64
	MaxChapterApplicationPayloadBytes int64
	ConfigurationLimits               jobdb.ConfigurationLimits
	SecretLimits                      jobdb.SecretLimits
	Logger                            *slog.Logger
	WorkerID                          string
}

// Open uses installed storage without creating, migrating, or repairing it.
// Read-write mode refuses a database SQLite can only open for reading.
// SQLite may update its internal shared-memory coordination files on reads.
// Open does not provision blob or secret storage. A missing or incompatible
// resource schema does not prevent project administration; resource mutation
// requires a compatible runtime schema. Open owns the database handles it opens.
func Open(ctx context.Context, opts OpenOptions) (*Runtime, error) {
	ctx = ctxOrBackground(ctx)
	if opts.Mode != jobdb.OpenReadOnly && opts.Mode != jobdb.OpenReadWrite {
		return nil, fmt.Errorf("sqlite runtime: invalid open mode %q", opts.Mode)
	}
	if opts.DBPath == "" {
		return nil, errors.New("sqlite runtime: database path is required")
	}
	if opts.MaxChapterApplicationPayloadBytes < 0 {
		return nil, errors.New("chapter application payload limit cannot be negative")
	}
	if err := validateCellSecretBinding(opts.SecretProvider, opts.CellSecretBinding); err != nil {
		return nil, err
	}
	path, err := filepath.Abs(opts.DBPath)
	if err != nil {
		return nil, fmt.Errorf("sqlite runtime: resolve database path: %w", err)
	}
	var reader, writer *sql.DB
	opened := false
	defer func() {
		if !opened {
			if reader != nil {
				_ = reader.Close()
			}
			if writer != nil {
				_ = writer.Close()
			}
		}
	}()
	if opts.Mode == jobdb.OpenReadWrite {
		writer, err = existingDB(path, "rw")
		if err == nil {
			err = checkOpenWritable(ctx, writer)
		}
		if err != nil {
			return nil, fmt.Errorf("sqlite runtime: open existing database for writing: %w", err)
		}
	}
	reader, err = existingDB(path, "ro")
	if err != nil {
		return nil, err
	}
	if err = reader.PingContext(ctx); err != nil {
		return nil, fmt.Errorf("sqlite runtime: open existing database: %w", err)
	}
	readStore, err := catalogstore.New(reader)
	if err != nil {
		return nil, err
	}
	catalog := &projectcatalog.Service{Store: readStore}
	if err = catalog.CheckInstalled(ctx); err != nil {
		return nil, err
	}

	resourceDB := reader
	resourceWriteErr := jobdb.ErrReadOnly
	var writeStore *catalogstore.SQLStore
	if writer != nil {
		resourceWriteErr = checkOpenResourceSchema(ctx, reader)
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		writeStore, err = catalogstore.New(writer)
		if err != nil {
			return nil, err
		}
		if resourceWriteErr == nil {
			resourceDB = writer
		}
	}
	catalog.Store = openCatalog{reader: readStore, writer: writeStore}

	projects := openAdmission{catalog, resourceWriteErr}
	rows, err := rowsqlite.UseExisting(resourceDB)
	if err != nil {
		return nil, err
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}
	chapters, err := chapterstore.New(rows, openBlobs{opts.BlobStore, resourceWriteErr}, chapterstore.Config{
		MaxInlineArtifactBytes: opts.MaxInlineArtifactBytes, Logger: logger,
	})
	if err != nil {
		return nil, err
	}
	config, err := configstore.UseExisting(resourceDB, projects)
	if err != nil {
		return nil, err
	}
	workerID := opts.WorkerID
	if workerID == "" {
		workerID = defaultWorkerID()
	}
	runtime := &Runtime{
		ProjectCatalog: struct{ jobdb.ProjectCatalog }{catalog}, projects: projects,
		maxChapterApplicationPayloadBytes: opts.MaxChapterApplicationPayloadBytes,
		Service:                           &configuration.Service{Store: config, Limits: opts.ConfigurationLimits, Projects: projects},
		configurationStore:                config, secretProvider: opts.SecretProvider, secretLimits: opts.SecretLimits,
		db: resourceDB, ownsDB: true, resourceWriteErr: resourceWriteErr,
		chapterStore: chapters, logger: logger, workerID: workerID,
	}
	if resourceDB == writer {
		runtime.catalogDB = reader
	} else {
		runtime.catalogDB = writer
	}
	runtime.initComments()
	runtime.bindCellSecrets(opts.CellSecretBinding)
	opened = true
	return runtime, nil
}

func existingDB(path, mode string) (*sql.DB, error) {
	query := url.Values{"mode": {mode}, "_pragma": {"foreign_keys(ON)", "busy_timeout(5000)"}}
	dsn := (&url.URL{Scheme: "file", Path: filepath.ToSlash(path), RawQuery: query.Encode()}).String()
	db, err := sql.Open(sqliteDriverName, dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	return db, nil
}

// checkOpenWritable inspects the driver's main-database access mode without
// reading through the writer, which could make it checkpoint the WAL on close.
func checkOpenWritable(ctx context.Context, db *sql.DB) error {
	conn, err := db.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	return conn.Raw(func(driverConn any) error {
		connection, ok := driverConn.(interface {
			IsReadOnly(schema string) (bool, error)
		})
		if !ok {
			return errors.New("SQLite driver cannot report database access mode")
		}
		readOnly, err := connection.IsReadOnly("main")
		if err != nil {
			return err
		}
		if readOnly {
			return jobdb.ErrReadOnly
		}
		return nil
	})
}

func checkOpenResourceSchema(ctx context.Context, db *sql.DB) error {
	tx, err := db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var version int
	if err = tx.QueryRowContext(ctx, "PRAGMA user_version").Scan(&version); err != nil {
		return err
	}
	if version != currentFormat {
		return fmt.Errorf("%w: SQLite runtime schema version %d, need %d", ErrMigrationRequired, version, currentFormat)
	}
	return validateRetainedSchemaForFormat(ctx, tx, version)
}

type openCatalog struct {
	reader *catalogstore.SQLStore
	writer *catalogstore.SQLStore
}

func (catalog openCatalog) Read(ctx context.Context) (*projectcatalog.State, error) {
	return catalog.reader.Read(ctx)
}

func (catalog openCatalog) Update(ctx context.Context, update func(**projectcatalog.State) error) error {
	if catalog.writer == nil {
		return jobdb.ErrReadOnly
	}
	return catalog.writer.Update(ctx, update)
}

type openAdmission struct {
	jobdb.ProjectControl
	writeErr error
}

func (provider openAdmission) AdmitWrite(ctx context.Context, id string) error {
	if provider.writeErr != nil {
		return provider.writeErr
	}
	return provider.ProjectControl.AdmitWrite(ctx, id)
}

type openBlobs struct {
	store    blobstore.BlobStore
	writeErr error
}

var errOpenBlobUnavailable = errors.New("sqlite runtime: blob store is unavailable")

func (blobs openBlobs) Save(ctx context.Context, body io.Reader) (string, error) {
	if blobs.writeErr != nil {
		return "", blobs.writeErr
	}
	if blobs.store == nil {
		return "", errOpenBlobUnavailable
	}
	return blobs.store.Save(ctx, body)
}

func (blobs openBlobs) Open(path string) (io.ReadCloser, error) {
	if blobs.store == nil {
		return nil, errOpenBlobUnavailable
	}
	return blobs.store.Open(path)
}

func (blobs openBlobs) Delete(path string) error {
	if blobs.writeErr != nil {
		return blobs.writeErr
	}
	if blobs.store == nil {
		return errOpenBlobUnavailable
	}
	return blobs.store.Delete(path)
}
