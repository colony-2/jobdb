package remote

import (
	"context"
	"net/http"
	"sync/atomic"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/celltest"
)

type restoreProjectGate struct {
	celltest.UnrestrictedProjects
	gate atomic.Pointer[func(context.Context, string) error]
}

func (projects *restoreProjectGate) set(gate func(context.Context, string) error) {
	projects.gate.Store(&gate)
}

func (projects *restoreProjectGate) AdmitWrite(ctx context.Context, tenant string) error {
	if gate := projects.gate.Load(); gate != nil && *gate != nil {
		return (*gate)(ctx, tenant)
	}
	return nil
}

type restoreRoundTripper func(*http.Request) (*http.Response, error)

func (roundTrip restoreRoundTripper) RoundTrip(request *http.Request) (*http.Response, error) {
	return roundTrip(request)
}

// A WorkflowRuntime and NewServer caller compiled before restore must still
// work without implementing or forwarding the new optional interface.
type restoreLegacyRuntime struct {
	jobdb.WorkflowRuntime
	jobdb.ConfigurationAdmin
}

var _ jobdb.WorkflowRuntime = restoreLegacyRuntime{}
