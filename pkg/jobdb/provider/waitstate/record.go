package waitstate

import (
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb"
)

// Record is the durable wait shape, including goal-era evidence. Use the exact
// projection for public reads; legacy components must not become live edges.
type Record struct {
	JobKey                jobdb.JobKey          `json:"jobKey"`
	WaitID                string                `json:"waitId"`
	State                 jobdb.DependencyState `json:"state"`
	Deadline              *time.Time            `json:"deadline,omitempty"`
	Dependencies          []Resolution          `json:"dependencies"`
	FailedDependencyIndex *int                  `json:"failedDependencyIndex,omitempty"`
	Failure               *jobdb.GoalFailure    `json:"failure,omitempty"`
}

type Resolution struct {
	Target           jobdb.DependencyTarget   `json:"target"`
	Condition        jobdb.JobPrereqCondition `json:"condition"`
	State            jobdb.DependencyState    `json:"state"`
	SatisfiedByJobID string                   `json:"satisfiedByJobId,omitempty"`
	BlockedReason    string                   `json:"blockedReason,omitempty"`
	Failure          *jobdb.GoalFailure       `json:"failure,omitempty"`
}
