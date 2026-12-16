package sqlite

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/internal/workwait"
	sqlitedriver "modernc.org/sqlite"
	sqlite3 "modernc.org/sqlite/lib"
)

type probeDB interface {
	queryer
	BeginTx(context.Context, *sql.TxOptions) (*sql.Tx, error)
}

// Bounded probes bypass SQLite's non-interruptible busy sleep. Retry outside
// the pinned connection so other operations can use it between attempts.
func probeSQLite[Result any](ctx context.Context, db *sql.DB, probe func(probeDB) (Result, error)) (Result, error) {
	if !workwait.IsBounded(ctx) {
		return probe(db)
	}
	for {
		result, err := probeSQLiteOnce(ctx, db, probe)
		var sqliteErr *sqlitedriver.Error
		if !errors.As(err, &sqliteErr) || sqliteErr.Code()&0xff != sqlite3.SQLITE_BUSY {
			return result, err
		}
		timer := time.NewTimer(10 * time.Millisecond)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			var zero Result
			return zero, ctx.Err()
		}
	}
}

func probeSQLiteOnce[Result any](ctx context.Context, db *sql.DB, probe func(probeDB) (Result, error)) (Result, error) {
	var zero Result
	conn, err := db.Conn(ctx)
	if err != nil {
		return zero, err
	}
	defer conn.Close()
	var timeout int
	if err := conn.QueryRowContext(ctx, "PRAGMA busy_timeout").Scan(&timeout); err != nil {
		return zero, err
	}
	if timeout != 0 {
		defer func() {
			if _, err := conn.ExecContext(context.Background(), fmt.Sprintf("PRAGMA busy_timeout = %d", timeout)); err != nil {
				_ = conn.Raw(func(any) error { return driver.ErrBadConn })
			}
		}()
		if _, err := conn.ExecContext(ctx, "PRAGMA busy_timeout = 0"); err != nil {
			return zero, err
		}
	}
	if err := workwait.ProbeErr(ctx); err != nil {
		return zero, err
	}
	return probe(conn)
}

func (r *Runtime) withWorkTx(ctx context.Context, tenant string, route jobdb.Route, change func(*sql.Tx) error) error {
	if err := r.withTx(ctx, change); err != nil {
		return err
	}
	r.workHints.Publish(workwait.Hint{TenantID: tenant, Route: route})
	return nil
}

type sqliteWorkSource struct{ runtime *Runtime }

func (s sqliteWorkSource) SubscribeRoutes(ctx context.Context, tenants []string, routes []jobdb.Route) <-chan workwait.Hint {
	return s.runtime.workHints.SubscribeRoutes(ctx, tenants, routes)
}

func (s sqliteWorkSource) NextEligibleAt(ctx context.Context, tenant string, routes []jobdb.Route, now time.Time) (time.Time, bool, error) {
	at, err := probeSQLite(ctx, s.runtime.db, func(db probeDB) (time.Time, error) {
		return sqliteNextEligibleAt(ctx, db, tenant, routes, now)
	})
	return at, !at.IsZero(), err
}

func sqliteNextEligibleAt(ctx context.Context, db queryer, tenant string, routes []jobdb.Route, now time.Time) (time.Time, error) {
	rows, err := db.QueryContext(ctx, `SELECT j.route_job_type, j.route_task_type,
		j.alternate_job_type, j.alternate_task_type, j.alternate_at_ns, j.available_at_ns,
		j.lease_expires_at_ns, j.wait_deadline_ns, j.resource_not_before_ns,
		CASE WHEN w.state='PENDING' THEN json_extract(CAST(w.payload AS TEXT), '$.deadline') END
		FROM jobdb_enabled_jobs j LEFT JOIN jobdb_dependency_waits w
		ON w.tenant_id=j.tenant_id AND w.job_id=j.job_id AND w.wait_id=j.dependency_wait_id
		WHERE j.tenant_id=? AND j.archived_at_ns IS NULL AND j.cancel_requested=0 AND j.hidden_at_ns IS NULL
		AND (j.alternate_at_ns>?2 OR j.available_at_ns>?2 OR j.lease_expires_at_ns>?2
			OR j.wait_deadline_ns>?2 OR j.resource_not_before_ns>?2 OR w.state='PENDING')`, tenant, timeToNS(now))
	if err != nil {
		return time.Time{}, err
	}
	defer rows.Close()
	next := workwait.Transition{Now: now}
	for rows.Next() {
		var primary jobdb.Route
		var altJob, altTask, structured sql.NullString
		var alternate, available, expires, wait, resource sql.NullInt64
		if err := rows.Scan(&primary.JobType, &primary.TaskType, &altJob, &altTask, &alternate, &available, &expires, &wait, &resource, &structured); err != nil {
			return time.Time{}, err
		}
		altMatches := alternate.Valid && slices.Contains(routes, jobdb.Route{JobType: altJob.String, TaskType: altTask.String})
		if !altMatches && !(slices.Contains(routes, primary) && (!alternate.Valid || timeFromNS(alternate.Int64).After(now))) {
			continue
		}
		if altMatches {
			next.Add(timeFromNS(alternate.Int64))
		}
		for _, stamp := range []sql.NullInt64{available, expires, wait, resource} {
			if stamp.Valid {
				next.Add(timeFromNS(stamp.Int64))
			}
		}
		if structured.Valid {
			at, err := time.Parse(time.RFC3339Nano, structured.String)
			if err != nil {
				return time.Time{}, err
			}
			next.Add(at)
		}
	}
	return next.At, rows.Err()
}
