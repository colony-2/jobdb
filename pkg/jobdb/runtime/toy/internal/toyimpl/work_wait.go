package toyimpl

import (
	"context"
	"slices"
	"sync"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/internal/workwait"
)

func lockProbe(ctx context.Context, mu *sync.Mutex) error {
	if ctx.Done() == nil {
		mu.Lock()
		return nil
	}
	if err := workwait.ProbeErr(ctx); err != nil {
		return err
	}
	var retry *time.Ticker
	for !mu.TryLock() {
		if retry == nil {
			retry = time.NewTicker(5 * time.Millisecond)
			defer retry.Stop()
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-retry.C:
		}
	}
	if err := workwait.ProbeErr(ctx); err != nil {
		mu.Unlock()
		return err
	}
	return nil
}

func (e *ToyEngine) hintWork(tenant string, route jobdb.Route) {
	e.workHints.Publish(workwait.Hint{TenantID: tenant, Route: route})
}

func (e *ToyEngine) hintOnSuccess(err *error, tenant string, route jobdb.Route) {
	if *err == nil {
		e.hintWork(tenant, route)
	}
}

type toyWorkSource struct{ engine *ToyEngine }

func (s toyWorkSource) SubscribeRoutes(ctx context.Context, tenants []string, routes []jobdb.Route) <-chan workwait.Hint {
	return s.engine.workHints.SubscribeRoutes(ctx, tenants, routes)
}

func (s toyWorkSource) NextEligibleAt(ctx context.Context, tenant string, routes []jobdb.Route, now time.Time) (time.Time, bool, error) {
	if err := lockProbe(ctx, &s.engine.mu); err != nil {
		return time.Time{}, false, err
	}
	defer s.engine.mu.Unlock()
	next := workwait.Transition{Now: now}
	for key, record := range s.engine.jobRecords {
		if err := ctx.Err(); err != nil {
			return time.Time{}, false, err
		}
		if key.TenantId != tenant {
			continue
		}
		if err := lockProbe(ctx, &record.mu); err != nil {
			return time.Time{}, false, err
		}
		if record.archived == nil && !record.cancelled && !record.hidden {
			altMatches := record.alternateRoute != nil && slices.Contains(routes, *record.alternateRoute)
			if altMatches || slices.Contains(routes, effectiveRoute(record, now)) {
				if altMatches {
					next.Add(record.alternateAt)
				}
				next.Add(record.availableAt)
				next.Add(record.waitDeadline)
				next.Add(record.leaseExpiresAt)
				next.Add(record.resourceNotBefore)
				wait := s.engine.goalWaits[jobdb.DependencyWaitKey{JobKey: key, WaitID: record.dependencyWaitID}]
				if wait.State == jobdb.DependencyPending && wait.Deadline != nil {
					next.Add(*wait.Deadline)
				}
			}
		}
		record.mu.Unlock()
	}
	return next.At, !next.At.IsZero(), nil
}
