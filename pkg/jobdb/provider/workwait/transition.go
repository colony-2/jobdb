package workwait

import "time"

// Transition collects the earliest future instant that might change readiness.
// Other gates may still prevent actual acquisition at that instant.
type Transition struct {
	Now time.Time
	At  time.Time
}

func (t *Transition) Add(at time.Time) {
	if at.After(t.Now) && (t.At.IsZero() || at.Before(t.At)) {
		t.At = at
	}
}
