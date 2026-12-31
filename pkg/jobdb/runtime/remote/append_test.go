package remote

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"testing"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/celltest"
	"github.com/stretchr/testify/require"
)

type appendTransportFunc func(*http.Request) (*http.Response, error)

func (f appendTransportFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func groupedRequest() jobdb.StartOrAppendJobRequest {
	return jobdb.StartOrAppendJobRequest{Job: jobdb.StartOrAppendJob{AppendKey: "errors", Job: jobdb.SubmitJob{TenantId: "tenant", Cell: "test", JobType: "batch", Data: jobdb.NewTaskDataOrPanic("creator")}, Append: json.RawMessage(`{"n":1}`)}}
}
func groupedJobs(t *testing.T, rt jobdb.WorkflowRuntime) []jobdb.JobSummary {
	t.Helper()
	page, err := rt.ListJobs(celltest.Context(context.Background()), jobdb.ListJobsRequest{TenantIds: []string{"tenant"}, JobTypes: []string{"batch"}})
	require.NoError(t, err)
	require.Empty(t, page.NextPageToken)
	return page.Jobs
}

type wrappedGroupedSchemaRuntime struct {
	jobdb.WorkflowRuntime
	jobdb.ConfigurationAdmin
}

func (r wrappedGroupedSchemaRuntime) StartOrAppendJob(context.Context, jobdb.StartOrAppendJobRequest) (jobdb.JobHandle, error) {
	return jobdb.JobHandle{}, fmt.Errorf("schema lookup: %w", jobdb.ErrJobSchemaNotFound)
}
func (r wrappedGroupedSchemaRuntime) StartOrAppendJobWithLeaseByID(context.Context, jobdb.JobKey, string, string, jobdb.StartOrAppendJobRequest) (jobdb.JobHandle, error) {
	return jobdb.JobHandle{}, fmt.Errorf("leased schema lookup: %w", jobdb.ErrJobSchemaNotFound)
}
func (r wrappedGroupedSchemaRuntime) ValidateExecutionLeaseByID(ctx context.Context, key jobdb.JobKey, id, worker string) (jobdb.LeaseValidity, error) {
	return r.WorkflowRuntime.(interface {
		ValidateExecutionLeaseByID(context.Context, jobdb.JobKey, string, string) (jobdb.LeaseValidity, error)
	}).ValidateExecutionLeaseByID(ctx, key, id, worker)
}

// Exercise the existing error boundary without requiring a backend-specific way
// to populate four billion queue generations.
type exhaustedGroupedRuntime struct {
	jobdb.WorkflowRuntime
	jobdb.ConfigurationAdmin
}

func (r exhaustedGroupedRuntime) StartOrAppendJob(context.Context, jobdb.StartOrAppendJobRequest) (jobdb.JobHandle, error) {
	return jobdb.JobHandle{}, fmt.Errorf("%w: append generation exhausted (maximum 4294967295)", jobdb.ErrInvalidAppendRequest)
}
