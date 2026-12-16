package workwait

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/stretchr/testify/require"
)

type closingSource struct {
	stream chan Hint
	at     time.Time
}

func (source closingSource) SubscribeRoutes(context.Context, []string, []jobdb.Route) <-chan Hint {
	return source.stream
}

func (source closingSource) NextEligibleAt(context.Context, string, []jobdb.Route, time.Time) (time.Time, bool, error) {
	return source.at, !source.at.IsZero(), nil
}

func TestLongPollPhaseBHintClosure(t *testing.T) {
	for _, test := range []struct {
		name     string
		hasTimer bool
	}{
		{name: "missing-timer"},
		{name: "with-timer", hasTimer: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				start := time.Now()
				eligible := start.Add(500 * time.Millisecond)
				until := start.Add(time.Second)
				source := closingSource{stream: make(chan Hint)}
				closeAfter := 550 * time.Millisecond
				if test.hasTimer {
					source.at = eligible
					closeAfter = 350 * time.Millisecond
				}
				closed := false
				ctx := WithTestOptions(t.Context(), TestOptions{Safety: time.Minute, DropHints: true, Waiting: func() {
					if !closed {
						closed = true
						time.AfterFunc(closeAfter, func() { close(source.stream) })
					}
				}})
				got, err := Run(ctx, &until, []string{"tenant"}, nil, time.Now, source, func(context.Context) (bool, bool, error) {
					ready := !time.Now().Before(eligible)
					return ready, ready, nil
				})
				require.NoError(t, err)
				require.Equal(t, test.hasTimer, got, "hint closure must not stand in for Phase B's timer")
				if test.hasTimer {
					require.Equal(t, eligible, time.Now())
				} else {
					require.Equal(t, until, time.Now())
				}
			})
		})
	}
}

func TestLongPollHintClosureUsesFallback(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		closedAt := time.Now().Add(10 * time.Millisecond)
		until := time.Now().Add(time.Second)
		source := closingSource{stream: make(chan Hint)}
		time.AfterFunc(time.Until(closedAt), func() { close(source.stream) })
		got, err := Run(t.Context(), &until, []string{"tenant"}, nil, time.Now, source, func(context.Context) (bool, bool, error) {
			ready := !time.Now().Before(closedAt)
			return ready, ready, nil
		})
		require.NoError(t, err)
		require.True(t, got)
		require.Equal(t, closedAt.Add(Fallback), time.Now())
	})
}
