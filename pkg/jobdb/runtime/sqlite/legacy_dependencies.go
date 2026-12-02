package sqlite

import (
	"strings"

	"github.com/colony-2/jobdb/pkg/jobdb"
)

func validateLegacyDependencies(dependencies []jobdb.Dependency) bool {
	seen := make(map[jobdb.DependencyTarget]bool, len(dependencies))
	for _, dependency := range dependencies {
		target := dependency.Target
		if (strings.TrimSpace(target.JobID) == "") == (strings.TrimSpace(target.GoalID) == "") ||
			(dependency.Condition != jobdb.JobPrereqSuccess && (dependency.Condition != jobdb.JobPrereqComplete || target.GoalID != "")) ||
			seen[target] {
			return false
		}
		seen[target] = true
	}
	return true
}
