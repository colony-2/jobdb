package remote

import (
	"context"
	"net/http"

	"github.com/colony-2/jobdb/pkg/jobdb"
)

type infrastructureRuntimeFixture struct {
	jobdb.WorkflowRuntime
	jobdb.ConfigurationAdmin
	failure error
}

func (r infrastructureRuntimeFixture) GetJob(context.Context, jobdb.JobKey) (jobdb.JobInfo, error) {
	return jobdb.JobInfo{}, r.failure
}

type infrastructureTransport func(*http.Request) (*http.Response, error)

func (f infrastructureTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }
