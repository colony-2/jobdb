package remote

import (
	"context"

	"github.com/colony-2/jobdb/pkg/jobdb"
)

func groupedPolicy() jobdb.DelegationPermissions {
	return jobdb.DelegationPermissions{Submit: &jobdb.DelegationSubmitPermission{
		JobTypes: jobdb.DelegationNames{Any: true}, JobIDs: jobdb.DelegationNames{Any: true},
	}}
}

type groupedStoredState struct {
	Schemas  map[string]jobdb.ListJobSchemasResponse
	Jobs     []jobdb.JobSummary
	Chapters map[jobdb.JobKey][]jobdb.Chapter
}

// Count actual dispatch while retaining real backend semantics and validation.
type groupedDispatchProbe struct {
	jobdb.WorkflowRuntime
	jobdb.ConfigurationAdmin
	leaseOperationRuntime
	calls int
}

func (p *groupedDispatchProbe) ValidateExecutionLeaseByID(ctx context.Context, key jobdb.JobKey, lease, worker string) (jobdb.LeaseValidity, error) {
	return p.WorkflowRuntime.(interface {
		ValidateExecutionLeaseByID(context.Context, jobdb.JobKey, string, string) (jobdb.LeaseValidity, error)
	}).ValidateExecutionLeaseByID(ctx, key, lease, worker)
}
func (p *groupedDispatchProbe) StartOrAppendJobWithLeaseByID(ctx context.Context, key jobdb.JobKey, lease, worker string, q jobdb.StartOrAppendJobRequest) (jobdb.JobHandle, error) {
	p.calls++
	return p.WorkflowRuntime.(interface {
		StartOrAppendJobWithLeaseByID(context.Context, jobdb.JobKey, string, string, jobdb.StartOrAppendJobRequest) (jobdb.JobHandle, error)
	}).StartOrAppendJobWithLeaseByID(ctx, key, lease, worker, q)
}
