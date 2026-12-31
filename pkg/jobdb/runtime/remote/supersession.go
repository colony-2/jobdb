package remote

import (
	"context"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/internal/runtimeapi"
)

const jobSupersessionCapabilityPath = "/v1/capabilities/job-supersession"

func (s *proxyServer) GetJobSupersessionCapability(context.Context, runtimeapi.GetJobSupersessionCapabilityRequestObject) (runtimeapi.GetJobSupersessionCapabilityResponseObject, error) {
	return runtimeapi.GetJobSupersessionCapability200JSONResponse{Supported: supportsSupersession(s.runtime)}, nil
}

func supportsSupersession(runtime jobdb.WorkflowRuntime) bool {
	capability, ok := runtime.(jobdb.JobSupersessionCapability)
	return ok && capability.SupportsJobSupersession()
}

func requireSupersession(runtime jobdb.WorkflowRuntime, target string) error {
	if target == "" {
		return nil
	}
	if !supportsSupersession(runtime) {
		return jobdb.ErrJobSupersessionUnsupported
	}
	return nil
}
