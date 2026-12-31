package exactinput

import (
	"encoding/json"

	"github.com/colony-2/jobdb/pkg/jobdb"
)

func descriptorV1(raw string) (string, bool) {
	var envelope map[string]json.RawMessage
	if json.Unmarshal([]byte(raw), &envelope) != nil {
		return "", false
	}
	var kind string
	if json.Unmarshal(envelope["Kind"], &kind) != nil {
		return "", false
	}
	var job map[string]json.RawMessage
	if json.Unmarshal(envelope["Job"], &job) != nil || job == nil {
		return "", false
	}
	var dependencies []jobdb.Dependency
	switch kind {
	case "submit":
		var submit jobdb.SubmitJob
		if json.Unmarshal(envelope["Job"], &submit) != nil || submit.TenantId == "" || submit.JobType == "" || Submit(submit) != nil {
			return "", false
		}
		if goal, exists := job["GoalID"]; exists && string(goal) != `""` {
			return "", false
		}
		delete(job, "GoalID")
		dependencies = submit.Dependencies
	case "restart":
		var restart jobdb.SubmitRestartJob
		if json.Unmarshal(envelope["Job"], &restart) != nil || restart.PriorJobKey.Validate() != nil || Restart(restart) != nil {
			return "", false
		}
		if share, exists := job["ShareGoal"]; exists && string(share) != "false" {
			return "", false
		}
		delete(job, "ShareGoal")
		dependencies = restart.Dependencies
	default:
		return "", false
	}
	if len(dependencies) != 0 {
		var records []map[string]json.RawMessage
		if json.Unmarshal(job["Dependencies"], &records) != nil || len(records) != len(dependencies) {
			return "", false
		}
		for _, record := range records {
			var target map[string]json.RawMessage
			if json.Unmarshal(record["target"], &target) != nil || target == nil {
				return "", false
			}
			goal, exists := target["goalId"]
			if !exists {
				continue
			}
			if string(goal) != `""` {
				return "", false
			}
			delete(target, "goalId")
			record["target"], _ = json.Marshal(target)
		}
		job["Dependencies"], _ = json.Marshal(records)
	}
	envelope["Job"], _ = json.Marshal(job)
	result, err := json.Marshal(envelope)
	return string(result), err == nil
}

func EquivalentDescriptors(first, second string) bool {
	left, ok := descriptorV1(first)
	if !ok {
		return false
	}
	right, ok := descriptorV1(second)
	return ok && left == right
}
