package jobdb

import "errors"

// ErrJobGoalSemanticsUnsupported rejects retired job-goal inputs. Callers must
// not retry by dropping an obsolete option or filter.
var ErrJobGoalSemanticsUnsupported = errors.New("job goal semantics are unsupported")
