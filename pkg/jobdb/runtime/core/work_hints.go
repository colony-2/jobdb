package runtimecore

import (
	"context"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/internal/workwait"
)

// WorkHint identifies a route in a tenant that may have work at NotBefore
// (or now when NotBefore is zero). A hint does not reserve or grant a lease.
type WorkHint = workwait.Hint

// WorkHintSource is an optional Scheduler extension. See the provider contract
// in docs/GUIDE-READY-WORK-POLLING.md.
type WorkHintSource interface {
	// SubscribeWorkHints returns promptly with a stream for this subscriber. The
	// stream is scoped to ctx and may be closed on failure. Send only after the
	// relevant commit; writes must not wait for subscribers to receive a hint.
	SubscribeWorkHints(ctx context.Context) (<-chan WorkHint, error)

	// NextEligibleAt is a read-only query for the earliest future eligibility
	// transition affecting these routes. A conservative early recheck is fine.
	// Return ok=false to leave time-based discovery to safety polling.
	NextEligibleAt(ctx context.Context, tenantID string, routes []jobdb.Route, now time.Time) (at time.Time, ok bool, err error)
}
