package runtimecore

import (
	"context"
	"fmt"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/internal/goalstate"
	"github.com/colony-2/jobdb/pkg/jobdb/internal/workwait"
	"github.com/segmentio/ksuid"
)

// CancelJob marks a job cancelled in the scheduler.
func (r *Runtime) CancelJob(ctx context.Context, req jobdb.CancelJobRequest) error {
	if err := r.validate(); err != nil {
		return err
	}
	if err := req.JobKey.Validate(); err != nil {
		return err
	}
	if projectErr := jobdb.RequireProjectWrite(ctx, r.projects, req.JobKey.TenantId); projectErr != nil {
		return projectErr
	}

	workerID := req.WorkerID
	if req.Superseded != "" {
		store := r.handoffStore()
		if store == nil {
			return jobdb.ErrJobSupersessionUnsupported
		}
		if err := goalstate.AuthorizeLinkedCancellation(ctx, req, store.VisibleJob); err != nil {
			return err
		}
	}
	if workerID == "" {
		workerID = "jobdb-core-" + ksuid.New().String()
	}
	_, err := r.scheduler.CancelJob(ctx, CancelJobMutation{
		Superseded: req.Superseded,
		JobKey:     req.JobKey, Reason: req.Reason, WorkerID: workerID,
		Now: r.now(),
	})
	return err
}

// ListJobs reads native scheduler rows and projects the stable JobDB summary.
func (r *Runtime) ListJobs(ctx context.Context, req jobdb.ListJobsRequest) (jobdb.ListJobsResponse, error) {
	if err := req.ValidateRoutes(); err != nil {
		return jobdb.ListJobsResponse{}, err
	}
	if err := r.validate(); err != nil {
		return jobdb.ListJobsResponse{}, err
	}
	if len(req.TenantIds) == 0 {
		return jobdb.ListJobsResponse{}, fmt.Errorf("tenant_ids is required for ListJobs")
	}
	if req.RootOnly && len(req.ParentJobIDs) > 0 {
		return jobdb.ListJobsResponse{}, fmt.Errorf("RootOnly cannot be combined with ParentJobIDs")
	}
	predicates, err := jobdb.MetadataPredicates(req.MetadataFilter)
	if err != nil {
		return jobdb.ListJobsResponse{}, err
	}
	pageSize := req.PageSize
	if pageSize <= 0 {
		pageSize = jobdb.DefaultListJobsPageSize
	} else if pageSize > jobdb.MaxListJobsPageSize {
		pageSize = jobdb.MaxListJobsPageSize
	}
	query := ListJobsRequest{AppendKeys: req.AppendKeys, CellNames: req.CellNames,
		IncludeHidden:   req.IncludeHidden,
		TenantIds:       append([]string(nil), req.TenantIds...),
		Statuses:        append([]jobdb.JobStatus(nil), req.Statuses...),
		Stores:          append([]jobdb.JobStore(nil), req.Stores...),
		JobTypes:        append([]string(nil), req.JobTypes...),
		JobTasks:        append([]jobdb.JobTaskFilter(nil), req.JobTasks...),
		AvailableRoutes: append([]jobdb.Route(nil), req.AvailableRoutes...),
		JobKeys:         append([]jobdb.JobKey(nil), req.JobKeys...),
		ParentJobIDs:    append([]string(nil), req.ParentJobIDs...),
		RootOnly:        req.RootOnly, MetadataEquals: predicates,
		CreatedAfter: req.CreatedAfter, CreatedBefore: req.CreatedBefore,
		PageSize: pageSize, PageToken: req.PageToken,
	}
	source, _ := r.scheduler.(WorkHintSource)
	return workwait.Run(ctx, req.LongPollUntil, req.TenantIds, req.AvailableRoutes, r.now, source, func(ctx context.Context) (jobdb.ListJobsResponse, bool, error) {
		query.Now = r.now()
		page, err := r.listJobsOnce(ctx, query)
		return page, err == nil && len(page.Jobs) > 0, err
	})
}

func (r *Runtime) listJobsOnce(ctx context.Context, query ListJobsRequest) (jobdb.ListJobsResponse, error) {
	stored, err := r.scheduler.ListJobs(ctx, query)
	if err != nil {
		return jobdb.ListJobsResponse{}, err
	}
	out := jobdb.ListJobsResponse{
		Jobs:          make([]jobdb.JobSummary, 0, len(stored.Jobs)),
		NextPageToken: stored.NextPageToken,
	}
	for _, row := range stored.Jobs {
		if _, ok := r.scheduler.(ResourceBackoffScheduler); !ok {
			row.ResourceBackoff = nil
		}
		summary, err := jobListSummaryFromStored(row)
		if err != nil {
			return jobdb.ListJobsResponse{}, err
		}
		summary.Superseded = r.projectSuperseded(ctx, row.JobKey, row.Superseded)
		out.Jobs = append(out.Jobs, summary)
	}
	return out, nil
}

func jobSummaryFromStored(row StoredJob) (jobdb.JobSummary, error) {
	s, err := jobListSummaryFromStored(row)
	if err != nil {
		return s, err
	}
	s.BlockingWait = row.BlockingWait
	return s, nil
}

func jobListSummaryFromStored(row StoredJob) (jobdb.JobSummary, error) {
	nextRoute := jobdb.Route{JobType: row.RouteJobType}
	if row.WorkKind == WorkKindTask && row.TaskWork != nil {
		nextRoute.TaskType = row.TaskWork.TaskType
	}
	summary := jobdb.JobSummary{AppendKey: row.AppendKey, RecordKind: row.RecordKind, TerminalFailure: jobdb.CloneGoalFailure(row.TerminalFailure), Cell: row.Cell.Cell, CellID: row.Cell.CellID, CellRepo: row.Cell.CellRepo, BlockingWaitSummary: row.BlockingWaitSummary,
		JobKey: row.JobKey, Status: row.Status, JobType: row.JobType,
		ClientPayloadRevision: row.ClientPayloadRevision,
		ClientPayload:         append([]byte(nil), row.ClientPayload...),
		ExecutionState:        resourceExecutionState(row.RunPolicy, row.TaskWork, row.CrashBudgetRemaining, row.ResourceBackoff, row.ResourceResume),
		WaitFor:               append([]string(nil), row.WaitForJobIDs...),
		NextRoute:             &nextRoute,
		AvailableAt:           row.AvailableAt, ExpiresAt: row.ExpiresAt,
		LeaseExpiresAt: row.LeaseExpiresAt, LastLeaseUpdatedAt: row.LastLeaseUpdatedAt, CancelRequested: row.CancelRequested,
		CreatedAt: row.CreatedAt, ArchivedAt: row.ArchivedAt,
		Metadata:   append([]byte(nil), row.AppMetadata...),
		SchemaHash: row.SchemaHash, ParentJobID: row.ParentJobID,
	}
	if row.Completion != nil {
		summary.CompletionStatus = row.Completion.Status
		summary.CompletionDetail = row.Completion.Detail
	}
	if row.RecordKind.IsTerminalRecord() {
		if err := validateProtectedStoredJob(row); err != nil {
			return jobdb.JobSummary{}, err
		}
		summary.NextRoute = nil
		summary.ExecutionState = jobdb.ExecutionState{}
	}
	if err := summary.ValidateRecord(); err != nil {
		return jobdb.JobSummary{}, err
	}
	if row.RecordKind.IsTerminalRecord() {
		return summary, nil
	}
	if row.WorkKind == WorkKindTask {
		if row.TaskWork == nil {
			return jobdb.JobSummary{}, fmt.Errorf("task route for %s is missing coordinates", row.JobKey)
		}
	}
	return summary, nil
}

func validateProtectedStoredJob(row StoredJob) error {
	if row.Store != jobdb.JobStoreArchived || row.ArchivedAt == nil || row.JobType != jobdb.GoalFailureJobType ||
		row.Cell.CellID == "" || row.Cell.CellRepo == "" || row.Cell.Cell == "" ||
		row.TaskWork != nil || row.Lease != nil || row.LeaseExpiresAt != nil || row.AlternateRoute != nil ||
		row.RouteJobType != "" || len(row.WaitForJobIDs) != 0 || row.BlockingWait != nil || row.BlockingWaitSummary != nil {
		return fmt.Errorf("%w: protected job must be archived with retained ownership and no executable route, lease or wait", jobdb.ErrInvalidJobRecord)
	}
	return nil
}
