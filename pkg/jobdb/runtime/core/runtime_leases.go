package runtimecore

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"slices"
	"sync"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/clientpayload"
	"github.com/colony-2/jobdb/pkg/jobdb/provider/runtimecodec"
	"github.com/colony-2/jobdb/pkg/jobdb/provider/workwait"
	"github.com/segmentio/ksuid"
)

// PollWork claims typed scheduler routes and returns JobDB execution leases.
func (r *Runtime) PollWork(ctx context.Context, req jobdb.PollWorkRequest) ([]jobdb.ExecutionLease, error) {
	if err := r.validate(); err != nil {
		return nil, err
	}
	if req.TenantId == "" {
		return nil, fmt.Errorf("tenant_id is required for PollWork")
	}
	selector, err := selectorFromRoutes(req.Routes)
	if err != nil {
		return nil, err
	}
	if len(selector.JobTypes) == 0 && len(selector.Tasks) == 0 {
		return nil, nil
	}
	if projectErr := jobdb.RequireProjectWrite(ctx, r.projects, req.TenantId); projectErr != nil {
		var projectZero0 []jobdb.ExecutionLease
		return projectZero0, projectErr
	}

	workerID := req.WorkerID
	if workerID == "" {
		workerID = "jobdb-core-" + ksuid.New().String()
	}
	limit := req.Limit
	if limit <= 0 {
		limit = 1
	}
	source, _ := r.scheduler.(WorkHintSource)
	return workwait.Run(ctx, req.LongPollUntil, []string{req.TenantId}, req.Routes, r.now, source, func(ctx context.Context) ([]jobdb.ExecutionLease, bool, error) {
		leases, err := r.pollOnce(ctx, req, selector, workerID, limit)
		return leases, len(leases) > 0, err
	})
}

func (r *Runtime) pollOnce(ctx context.Context, req jobdb.PollWorkRequest, selector WorkSelector, workerID string, limit int) ([]jobdb.ExecutionLease, error) {
	out := make([]jobdb.ExecutionLease, 0, limit)
	for len(out) < limit {
		snapshots, err := r.scheduler.AcquireWork(ctx, WorkRequest{CellNames: req.CellNames,
			TenantId: req.TenantId, WorkerID: workerID, Selector: selector,
			Limit: limit - len(out), LeaseDuration: req.LeaseDuration,
			MetadataEquals: req.MetadataEquals, Now: r.now(),
		})
		if err != nil {
			if ctx.Err() != nil && len(out) > 0 {
				return out, nil
			}
			return nil, err
		}
		if len(snapshots) == 0 {
			break
		}
		for _, snapshot := range snapshots {
			lease, err := r.wrapLease(snapshot)
			if err != nil {
				return nil, err
			}
			out = append(out, lease)
		}
	}
	return out, nil
}

// GetJobLease claims one eligible job or task route.
func (r *Runtime) GetJobLease(ctx context.Context, req jobdb.GetJobLeaseRequest) (jobdb.ExecutionLease, error) {
	if err := r.validate(); err != nil {
		return nil, err
	}
	if err := req.JobKey.Validate(); err != nil {
		return nil, err
	}
	selector, err := selectorFromRoutes(req.Routes)
	if err != nil {
		return nil, err
	}
	if len(selector.JobTypes) == 0 && len(selector.Tasks) == 0 {
		return nil, nil
	}
	if projectErr := jobdb.RequireProjectWrite(ctx, r.projects, req.JobKey.TenantId); projectErr != nil {
		var projectZero0 jobdb.ExecutionLease
		return projectZero0, projectErr
	}

	workerID := req.WorkerID
	if workerID == "" {
		workerID = "jobdb-core-" + ksuid.New().String()
	}
	snapshot, err := r.scheduler.AcquireJobLease(ctx, JobLeaseRequest{
		JobKey: req.JobKey, WorkerID: workerID, Selector: selector,
		LeaseDuration: req.LeaseDuration, Now: r.now(),
	})
	if err != nil || snapshot == nil {
		return nil, err
	}
	lease, err := r.wrapLease(*snapshot)
	if err != nil {
		return nil, err
	}
	return lease, nil
}

func selectorFromRoutes(routes []jobdb.Route) (WorkSelector, error) {
	var out WorkSelector
	for _, route := range routes {
		if err := route.Validate(); err != nil {
			return WorkSelector{}, err
		}
		if route.TaskType != "" {
			out.Tasks = append(out.Tasks, jobdb.JobTaskFilter{JobType: route.JobType, TaskType: route.TaskType})
		} else {
			out.JobTypes = append(out.JobTypes, route.JobType)
		}
	}
	return out, nil
}

type executionLease struct {
	runtime  *Runtime
	snapshot LeaseSnapshot

	keepAliveMu     sync.Mutex
	keepAliveDone   chan struct{}
	mu              sync.Mutex
	expiresAt       time.Time
	keepAliveCancel context.CancelFunc
}

var _ jobdb.ExecutionLease = (*executionLease)(nil)

func (r *Runtime) wrapLease(snapshot LeaseSnapshot) (*executionLease, error) {
	if _, ok := r.scheduler.(ResourceBackoffScheduler); !ok {
		snapshot.ResourceBackoff = nil
	}
	return &executionLease{runtime: r, snapshot: snapshot, expiresAt: snapshot.Identity.ExpiresAt}, nil
}

func (l *executionLease) LeaseID() string { return l.snapshot.Identity.LeaseID }

func (l *executionLease) Job() jobdb.JobHandle {
	return l.snapshot.Cell.Handle(l.snapshot.Identity.JobKey)
}

func (l *executionLease) Route() jobdb.Route {
	route := jobdb.Route{JobType: l.snapshot.RouteJobType}
	if l.snapshot.WorkKind == WorkKindTask && l.snapshot.TaskWork != nil {
		route.TaskType = l.snapshot.TaskWork.TaskType
	}
	return route
}

func (l *executionLease) ClientPayload() json.RawMessage {
	return append(json.RawMessage(nil), l.snapshot.ClientPayload...)
}
func (l *executionLease) ClientPayloadRevision() int64 { return l.snapshot.ClientPayloadRevision }
func (l *executionLease) ExecutionState() jobdb.ExecutionState {
	return resourceExecutionState(l.snapshot.RunPolicy, l.snapshot.TaskWork, l.snapshot.CrashBudgetRemaining, l.snapshot.ResourceBackoff, l.snapshot.ResourceResume)
}

func (l *executionLease) LeaseWorkerID() string { return l.snapshot.Identity.WorkerID }
func (l *executionLease) LeaseExpiry() time.Time {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.expiresAt
}
func (l *executionLease) checkExpiry() error {
	if !l.LeaseExpiry().After(l.runtime.now()) {
		return jobdb.ErrExecutionLeaseLost
	}
	return nil
}

func (l *executionLease) LeaseSchemaHash() string { return l.snapshot.SchemaHash }

func (l *executionLease) KeepAlive(ctx context.Context) error {

	if l == nil || l.runtime == nil {
		return fmt.Errorf("runtime is required for lease keepalive")
	}
	if projectErr := jobdb.RequireProjectWrite(ctx, l.runtime.projects, l.snapshot.Identity.JobKey.TenantId); projectErr != nil {
		return projectErr
	}

	l.keepAliveMu.Lock()
	defer l.keepAliveMu.Unlock()
	l.mu.Lock()
	defer l.mu.Unlock()
	if !l.expiresAt.After(l.runtime.now()) {
		return jobdb.ErrExecutionLeaseLost
	}
	if l.keepAliveCancel != nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	keepaliveCtx, cancel := context.WithCancel(ctx)
	l.keepAliveCancel = cancel
	interval := l.snapshot.Duration / 2
	if interval < time.Second {
		interval = time.Second
	}
	done := make(chan struct{})
	l.keepAliveDone = done
	go func() { defer close(done); l.renewUntilStopped(keepaliveCtx, interval) }()
	return nil
}

func (l *executionLease) renewUntilStopped(ctx context.Context, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if l.checkExpiry() != nil {
				return
			}
			identity, duration := l.snapshot.Identity, l.snapshot.Duration
			updated, err := l.runtime.scheduler.KeepAliveLease(ctx, LeaseMutation{
				Identity: identity, Duration: duration, Now: l.runtime.now(),
			})
			if err != nil {
				return
			}
			l.mu.Lock()
			l.expiresAt = updated.Identity.ExpiresAt
			l.mu.Unlock()
		}
	}
}

func (l *executionLease) StopKeepAlive() {
	if l == nil {
		return
	}
	l.keepAliveMu.Lock()
	defer l.keepAliveMu.Unlock()
	l.mu.Lock()
	cancel := l.keepAliveCancel
	done := l.keepAliveDone
	l.keepAliveCancel = nil
	l.mu.Unlock()
	if cancel != nil {
		cancel()
		<-done
	}
}

func (l *executionLease) Complete(ctx context.Context, req jobdb.CompleteExecutionRequest) error {

	if _, _, err := clientpayload.Apply(l.snapshot.ClientPayload, l.snapshot.ClientPayloadRevision, req.ClientPayloadUpdate); err != nil {
		return err
	}
	if err := l.requireCurrent(ctx); err != nil {
		return err
	}
	if projectErr := jobdb.RequireProjectWrite(ctx, l.runtime.projects, l.snapshot.Identity.JobKey.TenantId); projectErr != nil {
		return projectErr
	}

	if err := l.runtime.ensureCompletionChapter(ctx, l.snapshot.Identity.JobKey, req); err != nil {
		return err
	}
	status, err := completionStatus(req.Status)
	if err != nil {
		return err
	}
	errorKind, retryable := completionDetails(req.Chapter)
	_, err = l.runtime.scheduler.CompleteLease(ctx, CompletionMutation{
		Identity: l.snapshot.Identity, Status: status, Detail: req.Detail, ClientPayloadUpdate: req.ClientPayloadUpdate,
		ErrorKind: errorKind, Retryable: retryable, Now: l.runtime.now(),
	})
	if err == nil {
		l.StopKeepAlive()
	}
	return err
}

func (l *executionLease) Reschedule(ctx context.Context, req jobdb.RescheduleExecutionRequest) error {

	if err := l.requireCurrent(ctx); err != nil {
		return err
	}
	task, err := jobdb.RescheduleTaskWait(req.NextRoute, req.TaskWait)
	if err != nil {
		return err
	}
	if err := clientpayload.ValidateUpdate(req.ClientPayloadUpdate, false); err != nil {
		return err
	}
	if err := jobdb.ValidateDependencyReschedule(req); err != nil {
		return err
	}
	mutation := RescheduleMutation{DependencyWait: req.DependencyWait,
		Identity: l.snapshot.Identity, RouteJobType: req.NextRoute.JobType, ClientPayloadUpdate: req.ClientPayloadUpdate,
		WorkKind: WorkKindJob, WaitUntil: req.WaitUntil,
		WaitForJobIDs: append([]string(nil), req.WaitForJobIDs...),
		Now:           l.runtime.now(),
	}
	if req.NextRoute.TaskType != "" {
		mutation.WorkKind = WorkKindTask
		mutation.TaskWork = &TaskWork{TaskType: req.NextRoute.TaskType, ResumeJobType: task.ResumeJobType, InputOrdinal: task.InputOrdinal, OutputOrdinal: task.OutputOrdinal, InputHash: task.InputHash}
	}
	if err := jobdb.ValidateAlternateRoute(req.AlternateRoute, req.AlternateAfter, task); err != nil {
		return err
	}
	if req.AlternateRoute != nil {
		mutation.AlternateRoute = &AlternateRoute{JobType: req.AlternateRoute.JobType, TaskType: req.AlternateRoute.TaskType, After: *req.AlternateAfter}
	}
	if projectErr := jobdb.RequireProjectWrite(ctx, l.runtime.projects, l.snapshot.Identity.JobKey.TenantId); projectErr != nil {
		return projectErr
	}

	_, err = l.runtime.scheduler.RescheduleLease(ctx, mutation)
	if err == nil {
		l.StopKeepAlive()
	}
	return err
}

func (l *executionLease) SubmitJob(ctx context.Context, req jobdb.SubmitJobRequest) (jobdb.JobHandle, error) {
	if req.Job.GoalID != "" {
		return jobdb.JobHandle{}, jobdb.ErrPrimaryGoalSelectionUnsupported
	}
	if err := l.requireCurrent(ctx); err != nil {
		return jobdb.JobHandle{}, err
	}
	req.Job.TenantId = l.snapshot.Identity.JobKey.TenantId
	return l.runtime.submitJobWithParent(l.cellContext(ctx), req, l.snapshot.Identity.JobKey.JobId)
}

func (l *executionLease) SubmitRestartJob(ctx context.Context, req jobdb.SubmitRestartJobRequest) (jobdb.JobHandle, error) {
	if err := l.requireCurrent(ctx); err != nil {
		return jobdb.JobHandle{}, err
	}
	if req.Job.PriorJobKey.TenantId != "" && req.Job.PriorJobKey.TenantId != l.snapshot.Identity.JobKey.TenantId {
		return jobdb.JobHandle{}, fmt.Errorf("prior job tenantId must match parent tenantId")
	}
	req.Job.PriorJobKey.TenantId = l.snapshot.Identity.JobKey.TenantId
	return l.runtime.submitRestartJobWithParent(l.cellContext(ctx), req, l.snapshot.Identity.JobKey.JobId)
}

func (l *executionLease) requireCurrent(ctx context.Context) error {
	if l == nil || l.runtime == nil {
		return fmt.Errorf("runtime is required for lease operation")
	}
	if err := l.checkExpiry(); err != nil {
		return err
	}
	_, err := l.runtime.scheduler.ValidateLease(ctx, l.snapshot.Identity)
	return jobdb.ClassifyRuntimeIO(err, "validate_lease", &l.snapshot.Identity.JobKey, nil)
}

func completionStatus(status string) (string, error) {
	switch status {
	case "", "success", "succeeded":
		return "success", nil
	case "failed_app", "failed_system", "failed_timeout", "cancelled":
		return status, nil
	default:
		return "", fmt.Errorf("invalid completion status %q", status)
	}
}

func completionDetails(chapter *jobdb.Chapter) (string, *bool) {
	if chapter == nil {
		return "", nil
	}
	final, ok := chapter.Body.(jobdb.JobAttemptOutcomeChapter)
	if !ok {
		return "", nil
	}
	switch outcome := final.Outcome.(type) {
	case jobdb.AppErrorOutcome:
		if jobdb.ChapterPayloadFailure(*chapter) {
			retryable := false
			return "AppError", &retryable
		}
		return "AppError", nil
	case jobdb.SystemErrorOutcome:
		retryable := outcome.Error.Retryable
		return "SystemError", &retryable
	case jobdb.TimeoutOutcome:
		retryable := outcome.Timeout.Retryable
		return "Timeout", &retryable
	default:
		return "", nil
	}
}

func (r *Runtime) ensureCompletionChapter(ctx context.Context, key jobdb.JobKey,
	req jobdb.CompleteExecutionRequest) error {
	if req.Chapter == nil {
		return fmt.Errorf("complete lease requires final chapter")
	}
	if !runtimecodec.ChapterIs(*req.Chapter, runtimecodec.ChapterTypeJobAttemptOutcome) {
		return fmt.Errorf("complete lease chapter must be JobAttemptOutcome")
	}
	if req.Chapter.Ordinal < 0 {
		return fmt.Errorf("chapter ordinal must be nonnegative")
	}
	stored, err := r.scheduler.GetJob(ctx, key)
	if err != nil {
		return err
	}
	chapter, uploads, err := r.prepareChapterWrite(ctx, *req.Chapter, req.ArtifactUploads)
	if err != nil {
		return err
	}
	logKey := ChapterLogKey{JobKey: key}
	count, err := r.chapters.Count(ctx, logKey)
	if err != nil {
		return err
	}
	if chapter.Ordinal < count {
		existing, err := r.chapters.Get(ctx, logKey, chapter.Ordinal)
		if err != nil {
			return err
		}
		decoded, err := DecodeChapter(existing)
		if err != nil {
			return err
		}
		same, err := sameCompletionChapter(decoded, chapter)
		if err != nil {
			return err
		}
		if !same {
			return fmt.Errorf("%w: completion chapter %d differs", jobdb.ErrConflict, chapter.Ordinal)
		}
		return nil
	}
	if chapter.Ordinal != count {
		return fmt.Errorf("%w: completion chapter ordinal %d is not appendable", jobdb.ErrConflict, chapter.Ordinal)
	}
	if err := ValidateLastChapter(ctx, r.chapterRegistry(),
		jobdb.JobSchemaKey{TenantId: key.TenantId, SchemaHash: stored.SchemaHash}, chapter); err != nil {
		return err
	}
	encoded, err := EncodeChapter(EncodeChapterRequest{Chapter: chapter, ArtifactUploads: uploads})
	if err != nil {
		return err
	}
	return r.chapters.Append(ctx, logKey, encoded)
}

func sameCompletionChapter(left, right jobdb.Chapter) (bool, error) {
	leftEncoded, err := EncodeChapter(EncodeChapterRequest{Chapter: left})
	if err != nil {
		return false, err
	}
	rightEncoded, err := EncodeChapter(EncodeChapterRequest{Chapter: right})
	if err != nil {
		return false, err
	}
	return bytes.Equal(leftEncoded.Payload, rightEncoded.Payload) &&
		slices.Equal(left.Artifacts, right.Artifacts) &&
		reflect.DeepEqual(left.Body, right.Body), nil
}
