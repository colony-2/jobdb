package exactinput

import "github.com/colony-2/jobdb/pkg/jobdb"

func Submit(job jobdb.SubmitJob) error {
	if job.GoalID != "" {
		return jobdb.ErrPrimaryGoalSelectionUnsupported
	}
	return jobdb.ValidateDependencies(job.Dependencies)
}

func Restart(job jobdb.SubmitRestartJob) error {
	if job.ShareGoal {
		return jobdb.ErrJobGoalSemanticsUnsupported
	}
	return jobdb.ValidateDependencies(job.Dependencies)
}
