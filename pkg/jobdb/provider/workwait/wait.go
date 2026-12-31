package workwait

import (
	"context"
	"slices"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb"
)

const (
	MaxWait  = 30 * time.Second
	Safety   = 5 * time.Second
	Fallback = 250 * time.Millisecond
)

// Hint identifies a tenant and route that may have work, now or at NotBefore.
type Hint struct {
	TenantID  string
	Route     jobdb.Route
	NotBefore time.Time
}

type streamingSource interface {
	SubscribeWorkHints(ctx context.Context) (<-chan Hint, error)
}

type TimedSource interface {
	NextEligibleAt(ctx context.Context, tenantID string, routes []jobdb.Route, now time.Time) (at time.Time, ok bool, err error)
}

type scopedSource interface {
	SubscribeRoutes(ctx context.Context, tenants []string, routes []jobdb.Route) <-chan Hint
}

type testKey struct{}
type boundedKey struct{}

func IsBounded(ctx context.Context) bool {
	return ctx.Value(boundedKey{}) != nil
}

func ProbeErr(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if deadline, ok := ctx.Deadline(); ok && !time.Now().Before(deadline) {
		return context.DeadlineExceeded
	}
	return nil
}

type TestOptions struct {
	Safety    time.Duration
	MaxWait   time.Duration
	DropHints bool
	SkipTimes bool
	Waiting   func()
}

func WithTestOptions(ctx context.Context, options TestOptions) context.Context {
	return context.WithValue(ctx, testKey{}, options)
}

// Run subscribes before the first probe, so commits racing with that probe
// cannot be missed. Every wakeup reruns the authoritative operation.
func Run[T any](ctx context.Context, until *time.Time, tenants []string, routes []jobdb.Route, now func() time.Time, source TimedSource, probe func(context.Context) (T, bool, error)) (T, error) {
	var zero T
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	started := time.Now()
	if until == nil || !started.Before(*until) {
		result, _, err := probe(ctx)
		return result, err
	}
	options, _ := ctx.Value(testKey{}).(TestOptions)
	maxWait := MaxWait
	if options.MaxWait > 0 {
		maxWait = options.MaxWait
	}
	deadline := minTime(*until, started.Add(maxWait))
	waitCtx, cancel := context.WithDeadline(context.WithValue(ctx, boundedKey{}, true), deadline)
	defer cancel()
	var hints <-chan Hint
	if scoped, ok := source.(scopedSource); ok {
		hints = scoped.SubscribeRoutes(waitCtx, tenants, routes)
	} else if external, ok := source.(streamingSource); ok {
		if stream, err := external.SubscribeWorkHints(waitCtx); err == nil {
			hints = stream
		}
	}
	interval := func() time.Duration {
		if options.Safety > 0 {
			return options.Safety
		}
		if hints == nil {
			return Fallback
		}
		return Safety
	}
	var futureHint time.Time
	for {
		if ProbeErr(waitCtx) != nil {
			return zero, ctx.Err()
		}
		wallNow, storeNow := time.Now(), now()
		result, ready, err := probe(waitCtx)
		if ready {
			return result, err
		}
		if ProbeErr(waitCtx) != nil {
			return zero, ctx.Err()
		}
		if err != nil {
			return result, err
		}
		next := time.Now().Add(interval())
		if !futureHint.IsZero() {
			if futureHint.After(wallNow) {
				next = minTime(next, futureHint)
			} else {
				futureHint = time.Time{}
			}
		}
		if source != nil && !options.SkipTimes {
			for _, tenant := range tenants {
				at, ok, err := source.NextEligibleAt(waitCtx, tenant, routes, storeNow)
				if err == nil && ok && at.After(storeNow) {
					next = minTime(next, wallNow.Add(at.Sub(storeNow)))
				}
			}
		}
		if options.Waiting != nil {
			options.Waiting()
		}
		timer := time.NewTimer(time.Until(next))
	wait:
		for {
			select {
			case <-waitCtx.Done():
				timer.Stop()
				return zero, ctx.Err()
			case <-timer.C:
				break wait
			case hint, open := <-hints:
				if !open {
					hints = nil
					if fallback := time.Now().Add(interval()); fallback.Before(next) {
						next = fallback
						timer.Reset(time.Until(next))
					}
					continue
				}
				if options.DropHints || !slices.Contains(tenants, hint.TenantID) || !slices.Contains(routes, hint.Route) {
					continue
				}
				if delay := hint.NotBefore.Sub(now()); delay > 0 {
					at := time.Now().Add(delay)
					if futureHint.IsZero() || at.Before(futureHint) {
						futureHint = at
					}
					if at.Before(next) {
						next = at
						timer.Reset(time.Until(at))
					}
					continue
				}
				break wait
			}
		}
		timer.Stop()
	}
}

func minTime(first, second time.Time) time.Time {
	if first.Before(second) {
		return first
	}
	return second
}
