package remote

import (
	"context"
	"errors"

	"github.com/colony-2/jobdb/pkg/jobdb"
)

type failedLeaseEventsRuntime struct {
	calls int
	jobdb.WorkflowRuntime
	jobdb.ConfigurationAdmin
}

func (r *failedLeaseEventsRuntime) ListLeaseEvents(context.Context, jobdb.ListLeaseEventsRequest) (jobdb.ListLeaseEventsResponse, error) {
	r.calls++
	return jobdb.ListLeaseEventsResponse{}, errors.New("injected backend failure")
}
