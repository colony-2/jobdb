package remote

import (
	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/internal/runtimeapi"
	"time"
)

func toAPIPrerequisites(prereqs []jobdb.JobPrerequisite) *[]runtimeapi.JobPrerequisite {
	if len(prereqs) == 0 {
		return nil
	}
	out := make([]runtimeapi.JobPrerequisite, 0, len(prereqs))
	for _, prereq := range prereqs {
		out = append(out, runtimeapi.JobPrerequisite{
			Condition: runtimeapi.JobPrerequisiteCondition(prereq.Condition),
			JobId:     prereq.JobID,
		})
	}
	return &out
}

func stringValue(value *string) string {
	if value == nil {
		return ""
	}
	return *value
}

func int64Ptr(value int64) *int64 {
	return &value
}

func timePtr(value time.Time) *time.Time {
	if value.IsZero() {
		return nil
	}
	v := value.UTC()
	return &v
}
