package jobdb

import (
	"context"
	"encoding/json"
	"io"
	"time"
)

// WorkflowRuntime and ConsumerRuntime expose the same retained operations.
// Both names remain available to existing consumers.
type WorkflowRuntime = ConsumerRuntime

// ConsumerRuntime is the backend-agnostic runtime used by execution and readers.
// Optional capabilities (for example LeaseDelegator, ConfigurationAdmin,
// and JobSchemaRegistry) must be forwarded
// explicitly by decorators; embedding this interface does not promote them.
type ConsumerRuntime interface {
	ChapterAppender
	InterludeReader
	LeaseEventReader
	CellRuntime
	DependencyWaitReader
	// GetConfiguration reads the current effective configuration using verified owning lease claims.
	GetConfiguration(context.Context, GetConfigurationRequest) (ConfigurationSnapshot, error)

	// ResolveSecrets resolves names using a verified lease capability. Embedded
	// callers use ExecutionLease.ResolveSecrets; raw lease IDs are not authority.
	ResolveSecrets(context.Context, ResolveSecretsRequest) (SecretResolveResult, error)

	// Job lifecycle
	SubmitJob(ctx context.Context, req SubmitJobRequest) (JobHandle, error)
	StartOrAppendJob(ctx context.Context, req StartOrAppendJobRequest) (JobHandle, error)
	SubmitRestartJob(ctx context.Context, req SubmitRestartJobRequest) (JobHandle, error)
	CancelJob(ctx context.Context, req CancelJobRequest) error
	ClearCrashConcern(ctx context.Context, req ClearCrashConcernRequest) error

	// Worker loop
	PollWork(ctx context.Context, req PollWorkRequest) ([]ExecutionLease, error)
	GetJobLease(ctx context.Context, req GetJobLeaseRequest) (ExecutionLease, error)
	CompleteTaskIfWaiting(ctx context.Context, req CompleteTaskIfWaitingRequest) error

	// Read APIs
	GetJob(ctx context.Context, jobKey JobKey) (JobInfo, error)
	ListJobs(ctx context.Context, req ListJobsRequest) (ListJobsResponse, error)

	// Chapter / replay access
	GetChapter(ctx context.Context, ref ChapterRef) (Chapter, error)
	ListChapters(ctx context.Context, req ListChaptersRequest) ([]Chapter, error)
	PutChapter(ctx context.Context, req PutChapterRequest) error

	// Artifact access
	OpenArtifact(ctx context.Context, ref ArtifactRef) (ArtifactReader, error)
}

// JobHandle identifies a job owned by a runtime implementation.
type JobHandle struct {
	SupersedeOutcome *SupersedeOutcome `json:"supersedeOutcome,omitempty"`
	Cell             string
	CellID           string
	CellRepo         string
	JobKey           JobKey
}

// ExecutionLease represents a leased unit of work returned by PollWork or
// GetJobLease.
type ExecutionLease interface {
	// CreateCell explicitly registers a cell in this lease's tenant. It does not
	// expand submission scope. Delegated leases require cells.create authority.
	CreateCell(context.Context, CreateCellRequest) (Cell, error)
	// LookupCell returns the current registered identity and repository for a name
	// or alias in this live lease's tenant. It requires no submission or metadata
	// grant, including for delegated leases, and grants no submission authority.
	LookupCell(context.Context, string) (ResolvedCell, error)
	ResolveCell(context.Context, string) (ResolvedCell, error)
	// GetConfiguration reads tenant configuration overlaid by the owning cell using this live lease.
	GetConfiguration(context.Context) (ConfigurationSnapshot, error)

	// ResolveSecrets retrieves the allowed subset using this live lease.
	ResolveSecrets(context.Context, []string) (SecretResolveResult, error)

	LeaseID() string
	Job() JobHandle
	Route() Route
	ClientPayload() json.RawMessage
	ClientPayloadRevision() int64
	ExecutionState() ExecutionState
	KeepAlive(ctx context.Context) error
	// StopKeepAlive cancels and joins renewal owned by KeepAlive before returning.
	StopKeepAlive()
	Complete(ctx context.Context, req CompleteExecutionRequest) error
	Reschedule(ctx context.Context, req RescheduleExecutionRequest) error
	SubmitJob(ctx context.Context, req SubmitJobRequest) (JobHandle, error)
	StartOrAppendJob(ctx context.Context, req StartOrAppendJobRequest) (JobHandle, error)
	SubmitRestartJob(ctx context.Context, req SubmitRestartJobRequest) (JobHandle, error)
}

type SubmitJobRequest struct {
	Job         SubmitJob
	WorkerID    string
	RequestTime time.Time
}

type SubmitRestartJobRequest struct {
	RequestID   string
	Job         SubmitRestartJob
	WorkerID    string
	RequestTime time.Time
}

type CancelJobRequest struct {
	Superseded string `json:"superseded,omitempty"`
	JobKey     JobKey
	Reason     string
	WorkerID   string
}

type PollWorkRequest struct {
	CellNames []string
	TenantId  string
	WorkerID  string
	Routes    []Route
	Limit     int
	// LongPollUntil bounds the wait for a nonempty acquisition. Nil or past is immediate.
	// A server may apply a shorter cap and return an empty result.
	LongPollUntil  *time.Time
	LeaseDuration  time.Duration
	MetadataEquals []MetadataPredicate
}

type GetJobLeaseRequest struct {
	JobKey        JobKey
	WorkerID      string
	Routes        []Route
	LeaseDuration time.Duration
}

// CompleteTaskIfWaitingRequest completes an external task without changing the
// job's client payload. Update client state through a leased scheduler operation.
// An elapsed execution deadline alone does not reject a completion: the waiting
// generation must still be unclaimed and the job must not be cancelled or final.
// A timeout worker and an external completion compete for the same atomic claim.
type CompleteTaskIfWaitingRequest struct {
	JobKey        JobKey
	Route         Route
	ResumeJobType string
	InputOrdinal  int64
	OutputOrdinal int64
	InputHash     string
	Data          TaskData
}

type ChapterRef struct {
	// Optional remote lease authority; both fields must be set together.
	LeaseID    string
	LeaseToken string
	JobKey     JobKey
	Ordinal    int64
	Attempt    int
	TaskType   string
}

type ListChaptersRequest struct {
	// Optional remote lease authority; both fields must be set together.
	LeaseID      string
	LeaseToken   string
	JobKey       JobKey
	StartOrdinal int64
	EndOrdinal   *int64
}

type StoredArtifact struct {
	Name   string
	Digest string
	Size   int64
}

type ArtifactRef struct {
	JobKey  JobKey
	Ordinal int64
	Name    string
	Digest  string
}

type ArtifactReader interface {
	Open() (io.ReadCloser, error)
	Size() int64
	Name() string
}

type ArtifactUpload struct {
	Name string
	Size int64
	Open func() (io.ReadCloser, error)
}

type CompleteExecutionRequest struct {
	ClientPayloadUpdate *ClientPayloadUpdate
	Status              string
	Detail              string
	Chapter             *Chapter
	ArtifactUploads     []ArtifactUpload
}

type RescheduleExecutionRequest struct {
	DependencyWait *DependencyWait
	NextRoute      Route
	// WaitUntil delays eligibility when no jobs are listed. With WaitForJobIDs,
	// it is a deadline: resume when all listed jobs terminate OR this time arrives.
	WaitUntil           *time.Time
	WaitForJobIDs       []string
	TaskWait            *TaskWait
	ClientPayloadUpdate *ClientPayloadUpdate
	AlternateRoute      *Route
	AlternateAfter      *time.Duration
}
