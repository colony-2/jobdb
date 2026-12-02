package sqlite

import (
	"context"
	"database/sql"
	"encoding/json"
	"slices"
	"strings"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/internal/waitstate"
)

func (r *Runtime) ListDependencyWaits(ctx context.Context, req jobdb.ListDependencyWaitsRequest) (jobdb.ListDependencyWaitsResponse, error) {
	out := jobdb.ListDependencyWaitsResponse{Waits: []jobdb.DependencyWaitInfo{}}
	if err := req.Validate(); err != nil {
		return out, err
	}
	if err := waitstate.AuthorizeQuery(ctx, req); err != nil {
		return out, err
	}
	size := jobdb.DiscoveryPageSize(req.PageSize)
	filter := req
	filter.PageToken = ""
	filter.PageSize = 0
	scope, err := jobdb.DiscoveryPageScope(filter)
	if err != nil {
		return out, err
	}
	after, err := jobdb.DecodeDiscoveryPage(req.PageToken, scope, 2)
	if err != nil {
		return out, err
	}
	ctx = ctxOrBackground(ctx)
	tx, err := r.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return out, err
	}
	defer tx.Rollback()
	now := time.Now().UTC()
	engine := waitEngine(ctx, tx, now)
	for len(out.Waits) <= size {
		from := "jobdb_dependency_waits w"
		where := []string{"w.tenant_id=?", "(w.job_id,w.wait_id)>(?,?)"}
		args := []any{req.TenantId, after[0], after[1]}
		if req.ConsumerJobID != "" {
			where = append(where, "w.job_id=?")
			args = append(args, req.ConsumerJobID)
		}
		if req.Target != nil {
			from += " JOIN jobdb_dependency_targets t USING(tenant_id,job_id,wait_id)"
			kind, id := targetParts(*req.Target)
			where = append(where, "t.target_kind=?", "t.target_id=?", "w.state='PENDING'")
			args = append(args, kind, id)
		}
		args = append(args, size+1)
		rows, e := tx.QueryContext(ctx, "SELECT w.payload FROM "+from+" WHERE "+strings.Join(where, " AND ")+" ORDER BY w.job_id,w.wait_id LIMIT ?", args...)
		if e != nil {
			return out, e
		}
		batch := []waitstate.Record{}
		for rows.Next() {
			var raw []byte
			var w waitstate.Record
			if e = rows.Scan(&raw); e != nil {
				rows.Close()
				return out, e
			}
			if e = json.Unmarshal(raw, &w); e != nil {
				rows.Close()
				return out, e
			}
			batch = append(batch, w)
		}
		e = rows.Err()
		rows.Close()
		if e != nil {
			return out, e
		}
		for _, w := range batch {
			after = []string{w.JobKey.JobId, w.WaitID}
			if req.ConsumerJobID == "" && jobdb.AuthorizeDependencyRead(ctx, w.JobKey) != nil {
				continue
			}
			w, e = engine.Evaluate(w)
			if e != nil {
				return out, e
			}
			if req.Target != nil {
				pending := false
				for _, d := range w.Dependencies {
					if d.Target == *req.Target && d.State == jobdb.DependencyPending {
						pending = true
					}
				}
				if w.State != jobdb.DependencyPending || !pending {
					continue
				}
			}
			if len(req.States) > 0 && !slices.Contains(req.States, w.State) {
				continue
			}
			out.Waits = append(out.Waits, waitstate.ProjectReadable(ctx, w))
			if len(out.Waits) > size {
				break
			}
		}
		if len(batch) < size+1 {
			break
		}
	}
	if len(out.Waits) > size {
		out.Waits = out.Waits[:size]
		last := out.Waits[size-1]
		out.NextPageToken = jobdb.EncodeDiscoveryPage(scope, last.JobKey.JobId, last.WaitID)
	}
	return out, nil
}

func blockingWait(ctx context.Context, q goalQuery, row jobRow, now time.Time) (*jobdb.DependencyWaitInfo, error) {
	if row.dependencyWaitID == "" || row.archivedAtNS.Valid {
		return nil, nil
	}
	w, err := (goalStore{ctx, q}).Wait(jobdb.DependencyWaitKey{JobKey: jobdb.JobKey{TenantId: row.tenantID, JobId: row.jobID}, WaitID: row.dependencyWaitID})
	if err != nil {
		return nil, err
	}
	w, err = waitEngine(ctx, q, now).Evaluate(w)
	if err != nil {
		return nil, err
	}
	if w.State != jobdb.DependencyPending {
		return nil, nil
	}
	out := waitstate.ProjectReadable(ctx, w)
	return &out, nil
}

// goalDiscoveryQuery is shared by execution and query-plan checks. All filters
// apply before the stable goal-ID pagination limit, including hidden membership.
