package sqlite

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/binary"
	"errors"
	"fmt"
	"hash"
	"math"
	"net/url"
	"os"
	"path/filepath"
	"strings"
)

const retiredGoalFormat = 16

type RetirementOptions struct {
	Backup         string
	WritersStopped bool
}

type RetirementReport struct {
	GoalMigrationReport
	CommittedFormat int                  `json:"committedFormat,omitempty"`
	PinnedStage     *GoalMigrationReport `json:"pinnedStage,omitempty"`
}

func CheckGoalRetirement(ctx context.Context, path string) (GoalMigrationReport, error) {
	report, err := checkMigrationPath(ctx, path, inspectRetirementInput)
	report.TargetFormat = currentFormat
	return report, err
}

func RetireGoals(ctx context.Context, path string, opts RetirementOptions) (RetirementReport, error) {
	return retireGoals(ctx, path, opts, func(string) error { return ctxOrBackground(ctx).Err() })
}

func retireGoals(ctx context.Context, path string, opts RetirementOptions, checkpoint func(string) error) (report RetirementReport, err error) {
	ctx = ctxOrBackground(ctx)
	report.GoalMigrationReport = newGoalMigrationReport()
	report.TargetFormat = currentFormat
	defer func() {
		if err != nil && !errors.Is(err, ErrGoalMigrationBlocked) {
			report.Verdict = "ERROR"
			report.issue("retirement_failed", "", "", "", "", err.Error())
		}
	}()
	if !opts.WritersStopped {
		return report, errors.New("SQLite retirement requires attestation that all writers are stopped")
	}
	source, sourceFile, err := retirementFile(path)
	if err != nil {
		return report, err
	}
	preflight, err := CheckGoalRetirement(ctx, source)
	report.GoalMigrationReport = preflight
	if err != nil {
		return report, err
	}
	backup, backupFile, err := retirementFile(opts.Backup)
	if err != nil {
		return report, err
	}
	if os.SameFile(sourceFile, backupFile) {
		return report, errors.New("SQLite retirement requires a separate backup")
	}
	backupDB, err := retirementDB(backup, false)
	if err != nil {
		return report, err
	}
	defer backupDB.Close()
	backupTx, err := backupDB.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return report, err
	}
	defer backupTx.Rollback()
	backupReport := newGoalMigrationReport()
	if err := inspectRetirementInput(ctx, backupTx, &backupReport); err != nil {
		return report, errors.New("SQLite retirement backup does not pass preflight")
	}
	backupDigest, err := retirementDigest(ctx, backupTx)
	if err != nil {
		return report, fmt.Errorf("cannot digest SQLite backup: %w", err)
	}
	if err := checkpoint("retirement_before_lock"); err != nil {
		return report, err
	}
	db, err := retirementDB(source, true)
	if err != nil {
		return report, err
	}
	defer db.Close()
	conn, err := db.Conn(ctx)
	if err != nil {
		return report, err
	}
	defer conn.Close()
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return report, fmt.Errorf("cannot lock SQLite source for retirement: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	for _, file := range []struct {
		path string
		info os.FileInfo
	}{{source, sourceFile}, {backup, backupFile}} {
		if current, err := os.Stat(file.path); err != nil || !os.SameFile(file.info, current) {
			return report, errors.New("SQLite source or backup identity changed before locking")
		}
	}
	locked := newGoalMigrationReport()
	locked.TargetFormat, locked.Path = currentFormat, source
	err = inspectRetirementInput(ctx, tx, &locked)
	report.GoalMigrationReport = locked
	if err != nil {
		return report, err
	}
	if locked.SourceFormat != preflight.SourceFormat {
		return report, errors.New("SQLite source format changed after preflight")
	}
	if locked.SourceFormat == currentFormat {
		report.CommittedFormat = currentFormat
		return report, nil
	}
	if digest, err := retirementDigest(ctx, tx); err != nil {
		return report, err
	} else if digest != backupDigest {
		return report, errors.New("SQLite backup does not match locked source contents")
	}
	if err := checkpoint("retirement_locked"); err != nil {
		return report, err
	}
	report.CommittedFormat = locked.SourceFormat
	if locked.SourceFormat < retainedGoalFormat {
		stage := locked
		stage.TargetFormat = retainedGoalFormat
		report.PinnedStage = &stage
		if err := convertToRetainedGoalFormat(ctx, tx, &stage, checkpoint); err != nil {
			return report, err
		}
		convertedDigest, err := retirementDigest(ctx, tx)
		if err != nil {
			return report, err
		}
		if err := tx.Commit(); err != nil {
			return report, err
		}
		stage.Verdict = "MIGRATED"
		report.CommittedFormat = retainedGoalFormat
		if err := checkpoint("format_15_committed"); err != nil {
			return report, err
		}
		next, err := conn.BeginTx(ctx, nil)
		if err != nil {
			return report, err
		}
		tx = next
		if digest, err := retirementDigest(ctx, tx); err != nil {
			return report, err
		} else if digest != convertedDigest {
			return report, errors.New("SQLite stage-one contents changed between commits")
		}
		staged := newGoalMigrationReport()
		if err := inspectRetirementInput(ctx, tx, &staged); err != nil {
			report.Verdict = staged.Verdict
			report.Issues = append(report.Issues, staged.Issues...)
			return report, err
		}
	}
	if locked.SourceFormat < retiredGoalFormat {
		if err := installRetirementSchema(ctx, tx); err != nil {
			return report, err
		}
		if err := backfillRestartSources(ctx, tx); err != nil {
			return report, err
		}
	}
	if err := installCreationSchema(ctx, tx); err != nil {
		return report, err
	}
	if err := checkpoint("retirement_marked"); err != nil {
		return report, err
	}
	if err := tx.Commit(); err != nil {
		return report, err
	}
	report.CommittedFormat = currentFormat
	report.Verdict = "RETIRED"
	return report, nil
}

func retirementFile(path string) (string, os.FileInfo, error) {
	if strings.TrimSpace(path) == "" {
		return "", nil, errors.New("SQLite retirement requires explicit source and backup paths")
	}
	abs, err := filepath.Abs(path)
	if err != nil {
		return "", nil, err
	}
	info, err := os.Stat(abs)
	if err != nil {
		return "", nil, err
	}
	if !info.Mode().IsRegular() {
		return "", nil, fmt.Errorf("SQLite retirement requires a regular database file: %s", abs)
	}
	return abs, info, nil
}

func retirementDB(path string, write bool) (*sql.DB, error) {
	location := url.URL{Scheme: "file", Path: path}
	values := url.Values{"mode": {"ro"}, "_pragma": {"query_only(1)", "busy_timeout(0)"}}
	if write {
		values = url.Values{"mode": {"rw"}, "_txlock": {"exclusive"}, "_pragma": {"foreign_keys(0)", "locking_mode(EXCLUSIVE)", "busy_timeout(0)"}}
	}
	location.RawQuery = values.Encode()
	db, err := sql.Open(sqliteDriverName, location.String())
	if err == nil {
		db.SetMaxOpenConns(1)
	}
	return db, err
}

func retirementDigest(ctx context.Context, tx *sql.Tx) ([32]byte, error) {
	var empty [32]byte
	digest := sha256.New()
	var version int64
	if err := tx.QueryRowContext(ctx, "PRAGMA user_version").Scan(&version); err != nil {
		return empty, err
	}
	retirementHash(digest, 'i', binary.BigEndian.AppendUint64(nil, uint64(version)))
	var tables []string
	if err := migrationRows(ctx, tx, `SELECT type,name,tbl_name,sql FROM sqlite_schema ORDER BY type,name`, func(rows *sql.Rows) error {
		var kind, name, table string
		var ddl sql.NullString
		if err := rows.Scan(&kind, &name, &table, &ddl); err != nil {
			return err
		}
		for _, text := range []string{kind, name, table, ddl.String} {
			retirementHash(digest, 's', []byte(text))
		}
		if kind == "table" {
			tables = append(tables, name)
		}
		return nil
	}); err != nil {
		return empty, err
	}
	quote := func(name string) string { return `"` + strings.ReplaceAll(name, `"`, `""`) + `"` }
	for _, table := range tables {
		retirementHash(digest, 't', []byte(table))
		query := `SELECT * FROM ` + quote(table)
		probe, err := tx.QueryContext(ctx, query+` LIMIT 0`)
		if err != nil {
			return empty, err
		}
		columns, err := probe.Columns()
		closeErr := probe.Close()
		if err := errors.Join(err, closeErr); err != nil {
			return empty, err
		}
		var order []string
		values, args := make([]any, len(columns)), make([]any, len(columns))
		for i, column := range columns {
			identifier := quote(column)
			order = append(order, `typeof(`+identifier+`)`, identifier+` COLLATE BINARY`)
			args[i] = &values[i]
		}
		if err := migrationRows(ctx, tx, query+` ORDER BY `+strings.Join(order, ","), func(rows *sql.Rows) error {
			if err := rows.Scan(args...); err != nil {
				return err
			}
			retirementHash(digest, 'r', nil)
			for _, value := range values {
				switch value := value.(type) {
				case nil:
					retirementHash(digest, 'n', nil)
				case int64:
					retirementHash(digest, 'i', binary.BigEndian.AppendUint64(nil, uint64(value)))
				case float64:
					retirementHash(digest, 'f', binary.BigEndian.AppendUint64(nil, math.Float64bits(value)))
				case []byte:
					retirementHash(digest, 'b', value)
				case string:
					retirementHash(digest, 's', []byte(value))
				default:
					return fmt.Errorf("cannot compare SQLite value type %T in table %q", value, table)
				}
			}
			return nil
		}); err != nil {
			return empty, err
		}
	}
	return [32]byte(digest.Sum(nil)), nil
}

func retirementHash(digest hash.Hash, tag byte, value []byte) {
	_, _ = digest.Write(binary.BigEndian.AppendUint64([]byte{tag}, uint64(len(value))))
	_, _ = digest.Write(value)
}
