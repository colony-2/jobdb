package workwait

import (
	"context"
	"slices"
	"sync"

	"github.com/colony-2/jobdb/pkg/jobdb"
)

type Broker struct {
	mu   sync.Mutex
	subs map[chan Hint]subscription
}

type subscription struct {
	tenants []string
	routes  []jobdb.Route
}

func (b *Broker) SubscribeRoutes(ctx context.Context, tenants []string, routes []jobdb.Route) <-chan Hint {
	ch := make(chan Hint, 1)
	b.mu.Lock()
	if b.subs == nil {
		b.subs = make(map[chan Hint]subscription)
	}
	b.subs[ch] = subscription{slices.Clone(tenants), slices.Clone(routes)}
	b.mu.Unlock()
	context.AfterFunc(ctx, func() {
		b.mu.Lock()
		defer b.mu.Unlock()
		delete(b.subs, ch)
		close(ch)
	})
	return ch
}

// Publish coalesces hints without blocking the writer. A tenant-wide native
// invalidation emits route hints for active subscribers; settlement can release
// dependents on unrelated routes.
func (b *Broker) Publish(hint Hint) {
	if !b.mu.TryLock() {
		return
	}
	defer b.mu.Unlock()
	for ch, sub := range b.subs {
		if !slices.Contains(sub.tenants, hint.TenantID) {
			continue
		}
		wake := hint
		if hint.Route == (jobdb.Route{}) && len(sub.routes) > 0 {
			wake.Route = sub.routes[0]
		} else if !slices.Contains(sub.routes, hint.Route) {
			continue
		}
		select {
		case ch <- wake:
		default:
		}
	}
}
