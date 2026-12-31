package catalogstore

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"github.com/colony-2/jobdb/pkg/jobdb/projectcatalog"
)

// SQLStore serializes the small administrative catalog through one installation
// row. Resource data stays in its existing stores.
// SQLite obtains its writer lock before reading, including on borrowed handles.
// The database is caller-owned. Opening a store does not install or import it.
type SQLStore struct {
	db *sql.DB
}

func New(db *sql.DB) (*SQLStore, error) {
	if db == nil {
		return nil, fmt.Errorf("project catalog requires a database")
	}
	return &SQLStore{db: db}, nil
}

// CreateSchema is an explicit upgrader step. A crash here leaves an uninstalled
// catalog; resource writers must remain fenced until Install succeeds.
func (s *SQLStore) CreateSchema(ctx context.Context) error {
	_, err := s.db.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS jobdb_project_catalog (singleton INTEGER PRIMARY KEY CHECK(singleton=1), payload BLOB)`)
	if err != nil {
		return err
	}
	_, err = s.db.ExecContext(ctx, `INSERT INTO jobdb_project_catalog(singleton,payload) VALUES(1,NULL) ON CONFLICT(singleton) DO NOTHING`)
	return err
}
func decode(raw []byte) (*projectcatalog.State, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	var s projectcatalog.State
	if err := json.Unmarshal(raw, &s); err != nil {
		return nil, err
	}
	return &s, nil
}
func (s *SQLStore) Read(ctx context.Context) (*projectcatalog.State, error) {
	conn, err := s.db.Conn(ctx)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	{
		if _, err = conn.ExecContext(ctx, `PRAGMA busy_timeout=5000`); err != nil {
			return nil, err
		}
	}
	var raw []byte
	err = conn.QueryRowContext(ctx, `SELECT payload FROM jobdb_project_catalog WHERE singleton=1`).Scan(&raw)
	if err != nil {
		return nil, err
	}
	return decode(raw)
}
func (s *SQLStore) Update(ctx context.Context, f func(**projectcatalog.State) error) error {
	conn, err := s.db.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	// PRAGMA is connection-local. A caller-owned pool may contain connections
	// that have never been configured by a runtime constructor.
	if _, err = conn.ExecContext(ctx, `PRAGMA busy_timeout=5000`); err != nil {
		return err
	}
	if _, err = conn.ExecContext(ctx, `PRAGMA synchronous=FULL`); err != nil {
		return err
	}
	if _, err = conn.ExecContext(ctx, `BEGIN IMMEDIATE`); err != nil {
		return err
	}
	defer conn.ExecContext(context.WithoutCancel(ctx), `ROLLBACK`)
	var raw []byte
	if err = conn.QueryRowContext(ctx, `SELECT payload FROM jobdb_project_catalog WHERE singleton=1`).Scan(&raw); err != nil {
		return err
	}
	state, err := decode(raw)
	if err != nil {
		return err
	}
	if err = f(&state); err != nil {
		return err
	}
	if state == nil {
		return fmt.Errorf("catalog cannot be uninstalled")
	}
	next, err := json.Marshal(state)
	if err != nil {
		return err
	}
	if _, err = conn.ExecContext(ctx, `UPDATE jobdb_project_catalog SET payload=? WHERE singleton=1`, next); err != nil {
		return err
	}
	_, err = conn.ExecContext(ctx, `COMMIT`)
	return err
}
