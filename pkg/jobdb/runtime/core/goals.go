package runtimecore

import (
	"context"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/internal/goalstate"
)

// JobPreparation reserves an exact destination before chapter creation.
type JobPreparation = goalstate.Preparation
type PreparedJob = goalstate.Prepared

type JobPreparationStore interface {
	PrepareJob(context.Context, JobPreparation) (PreparedJob, error)
	DiscardJobPreparation(context.Context, jobdb.JobKey) error
}

func (r *Runtime) GetDependencyWait(ctx context.Context, k jobdb.DependencyWaitKey) (jobdb.DependencyWaitInfo, error) {
	return r.scheduler.GetDependencyWait(ctx, k)
}

func (r *Runtime) ListDependencyWaits(ctx context.Context, req jobdb.ListDependencyWaitsRequest) (jobdb.ListDependencyWaitsResponse, error) {
	return r.scheduler.ListDependencyWaits(ctx, req)
}
