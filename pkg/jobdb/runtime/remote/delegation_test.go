package remote

import (
	"fmt"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb"
)

func delegationPolicy() jobdb.DelegationPermissions {
	return jobdb.DelegationPermissions{
		Submit:  &jobdb.DelegationSubmitPermission{JobTypes: jobdb.DelegationNames{Names: []string{"child"}}, JobIDs: jobdb.DelegationNames{Any: true}},
		Read:    &jobdb.DelegationChapters{Ordinals: []int64{0, 1}},
		Write:   &jobdb.DelegationWritePermission{Ordinals: []int64{1}, TaskTypes: jobdb.DelegationNames{Names: []string{"task"}}, ArtifactNames: jobdb.DelegationNames{Names: []string{"result"}}},
		Secrets: []string{"allowed", "unknown"},
	}
}
func delegationBase(l jobdb.ExecutionLease) string {
	return fmt.Sprintf("/v1/tenants/%s/jobs/%s/leases/%s", l.Job().JobKey.TenantId, l.Job().JobKey.JobId, l.LeaseID())
}
func delegationChapter(ordinal int64) jobdb.Chapter {
	return jobdb.Chapter{Ordinal: ordinal, TaskType: "task", CreatedAt: time.Now().UTC(), Body: jobdb.TaskAttemptOutcomeChapter{Outcome: jobdb.ApplicationOutputOutcome{Output: jobdb.ApplicationOutputBytes{Data: []byte(`{"ok":true}`)}}}}
}
