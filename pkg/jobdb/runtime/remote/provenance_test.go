package remote

import (
	"github.com/colony-2/jobdb/pkg/jobdb"
)

type noProvenanceRuntime struct {
	jobdb.WorkflowRuntime
	jobdb.ConfigurationAdmin
}
