package remote

import (
	"github.com/colony-2/jobdb/pkg/jobdb"
)

// These are genuine common optional ports, not a full-runtime embedding. The
// direct backend's transport ports are forwarded separately by consumerFixture.
type retainedConformanceRuntime struct {
	jobdb.ConsumerRuntime
	jobdb.ConfigurationAdmin
	jobdb.JobSchemaRegistry
	jobdb.JobDeletionRuntime
}
