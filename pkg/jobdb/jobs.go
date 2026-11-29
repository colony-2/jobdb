package jobdb

import (
	"encoding/json"
	"time"
)

// SubmitJob defines the parameters for starting a new workflow job.
// If JobID is provided, it will be used as the job identifier; otherwise, a new unique ID will be generated.
type SubmitJob struct {
	Supersede string `json:"supersede,omitempty"`
	// GoalID selects an existing primary goal. It requires an explicit JobID and
	// backend support; omission preserves independent goal creation.
	GoalID              string `json:",omitempty"`
	Cell                string
	CellRepo            string
	Dependencies        []Dependency
	ClientPayloadUpdate *ClientPayloadUpdate
	TenantId            string             // REQUIRED: Tenant for this job
	JobType             string             // The type of job to start
	JobID               string             // Optional job identifier. If empty, a new unique ID will be generated.
	Data                JobData            // Input data for the job
	RunPolicy           RunPolicy          // Runtime policy for retries, timeouts, etc.
	Metadata            json.RawMessage    // Optional metadata persisted with the job
	Schema              *JobSchemaSelector // Optional schema used to validate visible chapters
	AvailableAt         *time.Time         // Optional time before which the job is not leaseable
	Prerequisites       []JobPrerequisite  // Optional prerequisites that must complete before this job starts
}

// ExecutionRestart selects a logical scope or task entry in versioned history.
// ScopeID accepts the opaque invocation ID exposed by execution inspection.
type ExecutionRestart struct {
	ScopeID string          `json:"scopeId"`
	Payload json.RawMessage `json:"payload,omitempty"`
}

// SubmitRestartJob creates a new job with a retained history prefix and a copy
// of PriorJobKey's application metadata. Metadata cannot be overridden.
type SubmitRestartJob struct {
	Supersede           string `json:"supersede,omitempty"`
	Cell                string
	CellRepo            string
	ShareGoal           bool
	Dependencies        []Dependency
	ExecutionRestart    *ExecutionRestart
	ClientPayloadUpdate *ClientPayloadUpdate
	PriorJobKey         JobKey
	LastStepToKeep      int64
	JobID               string             // optional override for new job id
	ExtraTaskInput      TaskData           // optional input used to compute hash for ExtraTaskOutput
	ExtraTaskOutput     TaskData           // optional cached task/job output to append at LastStepToKeep+1
	Schema              *JobSchemaSelector // Optional schema used to validate newly written chapters; retained history is unchanged
	Prerequisites       []JobPrerequisite  // Optional prerequisites that must complete before this job starts
}

// JobPrereqCondition defines how a prerequisite is evaluated.
type JobPrereqCondition string

const (
	JobPrereqComplete JobPrereqCondition = "complete" // job must be archived (any outcome)
	JobPrereqSuccess  JobPrereqCondition = "success"  // job must be archived + succeeded
)

// JobPrerequisite declares a dependency on another job.
type JobPrerequisite struct {
	JobID     string             // required; same tenant as the parent job
	Condition JobPrereqCondition // required; default to JobPrereqComplete if empty
}

type CancelJob struct {
	Superseded string `json:"superseded,omitempty"`
	JobKey     JobKey
	Reason     string
}

type JobStatus string

const (
	JobStatusReady          JobStatus = "READY"
	JobStatusExpired        JobStatus = "EXPIRED"
	JobStatusPendingJobs    JobStatus = "PENDING_JOBS"
	JobStatusAwaitingFuture JobStatus = "AWAITING_FUTURE"
	JobStatusActive         JobStatus = "ACTIVE"
	JobStatusCrashConcern   JobStatus = "CRASH_CONCERN"
	JobStatusCancelled      JobStatus = "CANCELLED"
	JobStatusCompleted      JobStatus = "COMPLETED"
)

type JobInfo struct {
	Superseded       string                      `json:"superseded,omitempty"`
	ExtendedMetadata map[string]JobMetadataEntry `json:"extendedMetadata,omitempty"`
	// ExtendedMetadataComplete attests that the same read returned all entries,
	// including tombstones, for this job and caller. Only then does a missing
	// key imply version 0. HTTP uses its own wire representation.
	ExtendedMetadataComplete bool `json:"-"`
	AppendKey                string
	RecordKind               JobRecordKind
	TerminalFailure          *GoalFailure
	Cell                     string
	CellID                   string
	CellRepo                 string
	NextRoute                *Route
	CompletionStatus         string
	CompletionDetail         string
	WaitFor                  []string
	BlockingWait             *DependencyWaitInfo
	GoalID                   string
	// Deprecated: always empty; membership is the immutable primary GoalID.
	OtherGoalIDs          []string
	ClientPayload         json.RawMessage
	ClientPayloadRevision int64
	ExecutionState        ExecutionState
	Status                JobStatus
	Data                  TaskData
	SchemaHash            string
}

type JobData = TaskData
