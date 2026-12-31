package remote

import (
	"context"

	"github.com/colony-2/jobdb/pkg/jobdb"
)

// Deliberately accepts submissions without checking their lease. The shared
// server must reject invalid authority before reaching these provider methods.
type submissionDispatchProbe struct {
	jobdb.WorkflowRuntime
	jobdb.ConfigurationAdmin
	leaseOperationRuntime
	validate func(context.Context, jobdb.JobKey, string, string) (jobdb.LeaseValidity, error)
	calls    int
	parent   jobdb.JobKey
	worker   string
}

func (p *submissionDispatchProbe) ValidateExecutionLeaseByID(ctx context.Context, key jobdb.JobKey, lease, worker string) (jobdb.LeaseValidity, error) {
	return p.validate(ctx, key, lease, worker)
}
func (p *submissionDispatchProbe) SubmitJobWithLeaseByID(_ context.Context, parent jobdb.JobKey, _, worker string, _ jobdb.SubmitJobRequest) (jobdb.JobHandle, error) {
	p.calls++
	p.parent, p.worker = parent, worker
	return jobdb.JobHandle{JobKey: jobdb.JobKey{TenantId: parent.TenantId, JobId: "child"}}, nil
}
func (p *submissionDispatchProbe) SubmitRestartJobWithLeaseByID(ctx context.Context, parent jobdb.JobKey, lease, worker string, _ jobdb.SubmitRestartJobRequest) (jobdb.JobHandle, error) {
	return p.SubmitJobWithLeaseByID(ctx, parent, lease, worker, jobdb.SubmitJobRequest{})
}
