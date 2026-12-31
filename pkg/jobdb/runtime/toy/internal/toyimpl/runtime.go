package toyimpl

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"reflect"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/clientpayload"
	"github.com/colony-2/jobdb/pkg/jobdb/configuration"
	"github.com/colony-2/jobdb/pkg/jobdb/projectcatalog"
	"github.com/colony-2/jobdb/pkg/jobdb/provider/exactinput"
	"github.com/colony-2/jobdb/pkg/jobdb/provider/goalstate"
	"github.com/colony-2/jobdb/pkg/jobdb/provider/jobmetadata"
	leaseauth "github.com/colony-2/jobdb/pkg/jobdb/provider/leasecontext"
	"github.com/colony-2/jobdb/pkg/jobdb/provider/runtimecodec"
	"github.com/colony-2/jobdb/pkg/jobdb/provider/waitstate"
	"github.com/colony-2/jobdb/pkg/jobdb/provider/workwait"
	runtimecore "github.com/colony-2/jobdb/pkg/jobdb/runtime/core"
	"github.com/segmentio/ksuid"
)

const defaultToyRemoteLeaseDuration = 30 * time.Second

type workerJobPayload struct {
	RunPolicy jobdb.RunPolicy `json:"run_policy,omitempty"`
	TaskWait  *workerTaskWait `json:"task_wait,omitempty"`
}

type workerTaskWait struct {
	InputStep  int64  `json:"in"`
	OutputStep int64  `json:"out"`
	Next       string `json:"next"`
	InputHash  string `json:"input_hash,omitempty"`
}

// Runtime is an in-memory WorkflowRuntime used by the shared jobdb engine.
type Runtime struct {
	jobdb.ProjectCatalog
	commentOperations
	projects jobdb.ProjectAdmission

	*configuration.Service
	engine *ToyEngine
}

var _ jobdb.WorkflowRuntime = (*Runtime)(nil)

func New(opts ...Option) *Runtime {
	engine := NewToyEngine(opts...)
	if engine.projects == nil {
		engine.projects = &projectcatalog.Service{Store: &projectcatalog.MemoryStore{}}
	}
	runtime := &Runtime{ProjectCatalog: engine.projects, projects: engine.projects, engine: engine, Service: &configuration.Service{Store: &configuration.MemoryStore{Projects: engine.projects}, Limits: engine.configurationLimits, Projects: engine.projects}}
	runtime.commentOperations = commentOperations{Numbered: runtime.appendNumbered, Guard: commentGuard{runtime}, Projects: runtime.projects, PayloadLimit: runtime.ChapterApplicationPayloadLimit(), Now: runtime.now}
	return runtime
}

func (r *Runtime) SubmitJob(ctx context.Context, req jobdb.SubmitJobRequest) (jobdb.JobHandle, error) {
	return r.submitJobWithParent(ctx, req, "")
}

func (r *Runtime) submitJobWithParent(ctx context.Context, req jobdb.SubmitJobRequest, parentJobID string) (handle jobdb.JobHandle, retErr error) {
	if err := exactinput.Submit(req.Job); err != nil {
		return jobdb.JobHandle{}, err
	}
	if err := jobdb.ValidateIdentifier(req.Job.JobType); err != nil {
		return jobdb.JobHandle{}, err
	}
	initial, initialRevision, err := clientpayload.Initial(req.Job.ClientPayloadUpdate)
	if err != nil {
		return jobdb.JobHandle{}, err
	}
	initialDigest, err := clientpayload.Digest(initial)
	if err != nil {
		return jobdb.JobHandle{}, err
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return jobdb.JobHandle{}, err
	}
	if err := runtimecore.ValidateSubmissionApplicationPayload(ctx, req.Job, r.ChapterApplicationPayloadLimit()); err != nil {
		return jobdb.JobHandle{}, err
	}
	if projectErr := jobdb.RequireProjectWrite(ctx, r.projects, req.Job.TenantId); projectErr != nil {
		var projectZero0 jobdb.JobHandle
		return projectZero0, projectErr
	}

	prep, err := goalstate.SubmitPreparation(ctx, req, parentJobID)
	if err != nil {
		return jobdb.JobHandle{}, err
	}
	parentJobID = prep.ParentJobID
	if err = goalstate.CheckHandoff(ctx, r.engine, prep, req.Job.Supersede); err != nil {
		return jobdb.JobHandle{}, err
	}
	reserved, err := r.PrepareJob(ctx, prep)
	if err != nil {
		return jobdb.JobHandle{}, err
	}
	defer func() {
		if retErr != nil {
			_ = r.DiscardJobPreparation(context.WithoutCancel(ctx), reserved.Key)
		}
	}()
	req.Job.JobID = reserved.Key.JobId
	if req.Job.Supersede != "" {
		defer func() {
			handle, retErr = goalstate.FinishHandoff(ctx, r.engine, prep, reserved.Published, handle, retErr)
		}()
	}
	if reserved.Published {
		return reserved.Target.Handle(reserved.Key), nil
	}
	var jobKey jobdb.JobKey
	if req.Job.JobID != "" {
		jobKey = jobdb.JobKey{TenantId: req.Job.TenantId, JobId: req.Job.JobID}
	} else {
		var err error
		jobKey, err = r.engine.idGenerator(req.Job.TenantId)
		if err != nil {
			return jobdb.JobHandle{}, err
		}
	}
	if err := jobKey.Validate(); err != nil {
		return jobdb.JobHandle{}, err
	}
	if err := jobdb.ValidateApplicationMetadata(req.Job.Metadata); err != nil {
		return jobdb.JobHandle{}, err
	}
	schemaHash, err := runtimecore.ResolveActiveSchemaForNewJob(ctx, r, req.Job.TenantId, req.Job.Schema)
	if err != nil {
		return jobdb.JobHandle{}, err
	}
	storedMetadata, err := jobdb.BuildJobMetadataEnvelope(req.Job.Metadata, jobdb.RuntimeJobMetadata{SchemaHash: schemaHash, ParentJobID: parentJobID})
	if err != nil {
		return jobdb.JobHandle{}, err
	}
	if req.Job.JobID != "" && req.Job.GoalID == "" {
		inputHash, err := jobdbInputHash(ctx, req.Job.Data)
		if err != nil {
			return jobdb.JobHandle{}, err
		}
		if handle, ok, err := r.existingEquivalentJob(jobKey, req.Job, inputHash, schemaHash, parentJobID); ok || err != nil {
			return handle, err
		}
	}

	jobData, storedArtifacts, err := r.materializeTaskData(ctx, jobKey, 0, req.Job.Data)
	if err != nil {
		return jobdb.JobHandle{}, err
	}
	inputHash, err := jobdbInputHash(ctx, jobData)
	if err != nil {
		return jobdb.JobHandle{}, err
	}
	now := r.now()
	runPolicy := req.Job.RunPolicy
	metadata, err := marshalChapterMetadata(map[string]any{
		"version":    1,
		"ordinal":    int64(0),
		"task_type":  req.Job.JobType,
		"created_at": now,
		"input_hash": inputHash,
		"attempt":    1,
		"run_policy": runPolicy,
		"prereqs":    req.Job.Prerequisites,
	})
	if err != nil {
		return jobdb.JobHandle{}, err
	}
	payload, err := jobData.GetData()
	if err != nil {
		return jobdb.JobHandle{}, err
	}
	stored := jobdb.Chapter{
		Ordinal:   0,
		TaskType:  req.Job.JobType,
		InputHash: inputHash,
		CreatedAt: now,
		Metadata:  metadata,
		Body:      jobdb.JobStartChapter{Input: jobdb.ApplicationInputBytes{Data: append([]byte(nil), payload...)}},
		Artifacts: storedArtifacts,
	}
	if err := runtimecore.ValidateFirstChapter(ctx, r, jobdb.JobSchemaKey{TenantId: jobKey.TenantId, SchemaHash: schemaHash}, stored); err != nil {
		return jobdb.JobHandle{}, err
	}

	payloadJSON, err := json.Marshal(workerJobPayload{
		RunPolicy: runPolicy,
	})
	if err != nil {
		return jobdb.JobHandle{}, err
	}

	availableAt := now
	if req.Job.AvailableAt != nil {
		availableAt = req.Job.AvailableAt.UTC()
	}
	status := jobdb.JobStatusReady
	if availableAt.After(now) {
		status = jobdb.JobStatusAwaitingFuture
	}
	record := &jobRecord{crashBudgetRemaining: 5,
		clientPayload: initial, clientPayloadRevision: initialRevision, initialPayloadDigest: initialDigest,
		status:      status,
		jobType:     req.Job.JobType,
		createdAt:   now,
		metadata:    cloneJSON(storedMetadata),
		payload:     payloadJSON,
		route:       jobdb.Route{JobType: req.Job.JobType},
		chapters:    make(map[int64]*toyChapter),
		availableAt: availableAt,
	}
	record.chapters[0] = &toyChapter{
		TaskType:  req.Job.JobType,
		CreatedAt: now,
		Input:     jobData,
		Output:    jobData,
		Attempt:   1,
	}

	r.engine.mu.Lock()
	if existing := r.engine.jobRecords[jobKey]; existing != nil {
		h := r.engine.cellHandleLocked(jobKey, existing)
		r.engine.mu.Unlock()
		return h, nil
	}
	r.engine.jobRecords[jobKey] = record
	if err := r.engine.publishGoalLocked(ctx, jobKey, record); err != nil {
		delete(r.engine.jobRecords, jobKey)
		r.engine.mu.Unlock()
		return jobdb.JobHandle{}, err
	}
	if r.engine.runtimeChapters[jobKey] == nil {
		r.engine.runtimeChapters[jobKey] = make(map[int64]jobdb.Chapter)
	}
	r.engine.runtimeChapters[jobKey][0] = stored
	r.engine.recordProvenanceLocked(jobKey, stored)
	route := record.route
	r.engine.mu.Unlock()
	r.engine.hintWork(jobKey.TenantId, route)

	return record.cell.Handle(jobKey), nil
}

func (r *Runtime) existingEquivalentJob(jobKey jobdb.JobKey, job jobdb.SubmitJob, inputHash string, schemaHash string, parentJobID string) (jobdb.JobHandle, bool, error) {
	r.engine.mu.Lock()
	defer r.engine.mu.Unlock()

	record, ok := r.engine.jobRecords[jobKey]
	if !ok {
		return jobdb.JobHandle{}, false, nil
	}
	initial, _, err := clientpayload.Initial(job.ClientPayloadUpdate)
	if err != nil {
		return jobdb.JobHandle{}, false, err
	}
	digest, err := clientpayload.Digest(initial)
	if err != nil {
		return jobdb.JobHandle{}, false, err
	}
	if record.initialPayloadDigest != digest {
		return jobdb.JobHandle{}, false, jobdb.NewExistingJobMismatchError("initial client payload differs")
	}
	start, ok := r.engine.runtimeChapters[jobKey][0]
	if !ok {
		return jobdb.JobHandle{}, false, jobdb.NewExistingJobMismatchError(fmt.Sprintf("job %s already exists without start chapter", jobKey))
	}
	if start.TaskType != job.JobType {
		return jobdb.JobHandle{}, false, jobdb.NewExistingJobMismatchError(fmt.Sprintf("job %s already exists with different job type", jobKey))
	}
	if start.InputHash != inputHash {
		return jobdb.JobHandle{}, false, jobdb.NewExistingJobMismatchError(fmt.Sprintf("job %s already exists with different input", jobKey))
	}
	storedMetadata, err := jobdb.BuildJobMetadataEnvelope(job.Metadata, jobdb.RuntimeJobMetadata{SchemaHash: schemaHash, ParentJobID: parentJobID})
	if err != nil {
		return jobdb.JobHandle{}, false, err
	}
	if !bytes.Equal(record.metadata, storedMetadata) {
		return jobdb.JobHandle{}, false, jobdb.NewExistingJobMismatchError(fmt.Sprintf("job %s already exists with different metadata", jobKey))
	}
	runPolicy, err := extractRunPolicyFromMetadata(start.Metadata)
	if err != nil {
		return jobdb.JobHandle{}, false, err
	}
	if !reflect.DeepEqual(runPolicy, job.RunPolicy) {
		return jobdb.JobHandle{}, false, jobdb.NewExistingJobMismatchError(fmt.Sprintf("job %s already exists with different run policy", jobKey))
	}
	prereqs, err := extractPrerequisitesFromMetadata(start.Metadata)
	if err != nil {
		return jobdb.JobHandle{}, false, err
	}
	if !reflect.DeepEqual(prereqs, job.Prerequisites) {
		return jobdb.JobHandle{}, false, jobdb.NewExistingJobMismatchError(fmt.Sprintf("job %s already exists with different prerequisites", jobKey))
	}
	return record.cell.Handle(jobKey), true, nil
}

func (r *Runtime) SubmitRestartJob(ctx context.Context, req jobdb.SubmitRestartJobRequest) (jobdb.JobHandle, error) {
	return r.submitRestartJobWithParent(ctx, req, "")
}

func (r *Runtime) submitRestartJobWithParent(ctx context.Context, req jobdb.SubmitRestartJobRequest, parentJobID string) (handle jobdb.JobHandle, retErr error) {
	if err := exactinput.Restart(req.Job); err != nil {
		return jobdb.JobHandle{}, err
	}
	if err := runtimecore.ValidateRestartApplicationPayload(ctx, req.Job, r.ChapterApplicationPayloadLimit()); err != nil {
		return jobdb.JobHandle{}, err
	}
	if projectErr := jobdb.RequireProjectWrite(ctx, r.projects, req.Job.PriorJobKey.TenantId); projectErr != nil {
		var projectZero0 jobdb.JobHandle
		return projectZero0, projectErr
	}

	preparation, err := goalstate.RestartPreparation(ctx, req, parentJobID)
	if err != nil {
		return jobdb.JobHandle{}, err
	}
	parentJobID = preparation.ParentJobID
	if err = goalstate.CheckHandoff(ctx, r.engine, preparation, req.Job.Supersede); err != nil {
		return jobdb.JobHandle{}, err
	}
	reserved, err := r.PrepareJob(ctx, preparation)
	if err != nil {
		return jobdb.JobHandle{}, err
	}
	defer func() {
		if retErr != nil {
			_ = r.DiscardJobPreparation(context.WithoutCancel(ctx), reserved.Key)
		}
	}()
	req.Job.JobID = reserved.Key.JobId
	if req.Job.Supersede != "" {
		defer func() {
			handle, retErr = goalstate.FinishHandoff(ctx, r.engine, preparation, reserved.Published, handle, retErr)
		}()
	}
	if reserved.Published {
		return reserved.Target.Handle(reserved.Key), nil
	}

	sourceInfo, err := r.GetJob(ctx, req.Job.PriorJobKey)
	if err != nil {
		return jobdb.JobHandle{}, err
	}
	if err := sourceInfo.ValidateRecord(); err != nil {
		return jobdb.JobHandle{}, err
	}
	if sourceInfo.RecordKind.IsTerminalRecord() {
		return jobdb.JobHandle{}, jobdb.ErrJobRecordOperationUnsupported
	}
	job, executionRestart, resolveErr := runtimecore.ResolveExecutionRestart(ctx, r, req.Job)
	if resolveErr != nil {
		return jobdb.JobHandle{}, resolveErr
	}
	req.Job = job
	initial, initialRevision, err := clientpayload.Initial(req.Job.ClientPayloadUpdate)
	if err != nil {
		return jobdb.JobHandle{}, err
	}
	initialDigest, err := clientpayload.Digest(initial)
	if err != nil {
		return jobdb.JobHandle{}, err
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if req.Job.LastStepToKeep < 0 {
		return jobdb.JobHandle{}, fmt.Errorf("LastStepToKeep must be >= 0 for restart")
	}
	prior := r.engine.getJobRecord(req.Job.PriorJobKey)
	if prior == nil {
		return jobdb.JobHandle{}, jobdb.ErrJobNotFound
	}
	var jobKey jobdb.JobKey
	if req.Job.JobID != "" {
		jobKey = jobdb.JobKey{TenantId: req.Job.PriorJobKey.TenantId, JobId: req.Job.JobID}
	} else {
		genKey, err := r.engine.idGenerator(req.Job.PriorJobKey.TenantId)
		if err != nil {
			return jobdb.JobHandle{}, err
		}
		jobKey = genKey
	}
	if err := jobKey.Validate(); err != nil {
		return jobdb.JobHandle{}, err
	}
	for _, prerequisite := range req.Job.Prerequisites {
		if strings.TrimSpace(prerequisite.JobID) == "" || prerequisite.JobID == jobKey.JobId {
			return jobdb.JobHandle{}, fmt.Errorf("prerequisite job id must be nonempty and distinct from job id")
		}
		if prerequisite.Condition != "" && prerequisite.Condition != jobdb.JobPrereqComplete && prerequisite.Condition != jobdb.JobPrereqSuccess {
			return jobdb.JobHandle{}, fmt.Errorf("invalid prerequisite condition %q", prerequisite.Condition)
		}
	}
	schemaHash, err := runtimecore.ResolveActiveSchemaForNewJob(ctx, r, req.Job.PriorJobKey.TenantId, req.Job.Schema)
	if err != nil {
		return jobdb.JobHandle{}, err
	}
	storedMetadata, err := jobdb.BuildJobMetadataEnvelope(jobdb.AppMetadataFromStoredMetadata(prior.metadata), jobdb.RuntimeJobMetadata{SchemaHash: schemaHash, ParentJobID: parentJobID})
	if err != nil {
		return jobdb.JobHandle{}, err
	}
	if err := runtimecore.PrimeSchema(ctx, r, jobdb.JobSchemaKey{TenantId: jobKey.TenantId, SchemaHash: schemaHash}); err != nil {
		return jobdb.JobHandle{}, err
	}

	var publishedRoute jobdb.Route
	r.engine.mu.Lock()
	defer func() {
		r.engine.mu.Unlock()
		if publishedRoute.JobType != "" {
			r.engine.hintWork(jobKey.TenantId, publishedRoute)
		}
	}()

	sourceChapters := r.engine.runtimeChapters[req.Job.PriorJobKey]
	if sourceChapters == nil {
		return jobdb.JobHandle{}, jobdb.ErrJobNotFound
	}
	nextOrdinal := req.Job.LastStepToKeep + 1
	nextChapter, ok := sourceChapters[nextOrdinal]
	if !ok {
		if executionRestart != nil || int64(len(sourceChapters)) != nextOrdinal || (nextOrdinal > 1 && !runtimecodec.ChapterIs(sourceChapters[nextOrdinal-1], runtimecodec.ChapterTypeAdditionalInput)) ||
			!runtimecodec.ChapterIs(sourceChapters[0], runtimecodec.ChapterTypeJobStart) || sourceChapters[0].TaskType == "" {
			return jobdb.JobHandle{}, fmt.Errorf("LastStepToKeep %d invalid: no chapter at ordinal %d", req.Job.LastStepToKeep, nextOrdinal)
		}
	} else {
		nextAttempt, err := extractAttemptFromMetadata(nextChapter.Metadata)
		if err != nil {
			return jobdb.JobHandle{}, err
		}
		if executionRestart == nil && nextAttempt > 1 {
			return jobdb.JobHandle{}, fmt.Errorf("LastStepToKeep %d cuts into retry chain: next ordinal %d is attempt %d of %s", req.Job.LastStepToKeep, nextOrdinal, nextAttempt, nextChapter.TaskType)
		}
	}
	targetChapters := make(map[int64]jobdb.Chapter)
	for ordinal, chapter := range sourceChapters {
		if ordinal > req.Job.LastStepToKeep {
			continue
		}
		targetChapters[ordinal] = cloneChapter(chapter)
	}
	if executionRestart != nil {
		raw, _ := json.Marshal(executionRestart)
		targetChapters[nextOrdinal] = jobdb.Chapter{Ordinal: nextOrdinal, TaskType: "__execution__", Body: jobdb.ExecutionChapter{Record: raw}}
	}
	if _, ok := targetChapters[0]; !ok {
		return jobdb.JobHandle{}, jobdb.ErrJobNotFound
	}
	// As with durable thin clones, inherited chapters are not new writes.
	if executionRestart != nil {
		if err := runtimecore.ValidateOrdinaryChapter(ctx, r, jobdb.JobSchemaKey{TenantId: jobKey.TenantId, SchemaHash: schemaHash}, targetChapters[nextOrdinal]); err != nil {
			return jobdb.JobHandle{}, err
		}
	}

	if req.Job.JobID != "" {
		if handle, ok, err := r.existingEquivalentRestartJob(jobKey, req.Job, targetChapters, storedMetadata); ok || err != nil {
			return handle, err
		}
	}

	// Stage every retained artifact before publishing any destination state.
	// Descriptors stay unchanged; readers resolve them using destination keys.
	targetArtifacts := make(map[runtimeArtifactKey][]byte)
	for ordinal, chapter := range targetChapters {
		for _, artifact := range chapter.Artifacts {
			sourceKey := runtimeArtifactKey{jobKey: req.Job.PriorJobKey, ordinal: ordinal, name: artifact.Name}
			data, ok := r.engine.runtimeArtifacts[sourceKey]
			if !ok {
				return jobdb.JobHandle{}, fmt.Errorf("retained artifact %q at ordinal %d is missing", artifact.Name, ordinal)
			}
			targetArtifacts[runtimeArtifactKey{jobKey: jobKey, ordinal: ordinal, name: artifact.Name}] = bytes.Clone(data)
		}
	}

	chap0 := targetChapters[0]
	jobType := chap0.TaskType
	meta, err := extractRunPolicyFromMetadata(chap0.Metadata)
	if err != nil {
		return jobdb.JobHandle{}, err
	}
	payloadJSON, err := json.Marshal(workerJobPayload{RunPolicy: meta})
	if err != nil {
		return jobdb.JobHandle{}, err
	}

	record := &jobRecord{crashBudgetRemaining: 5,
		clientPayload: initial, clientPayloadRevision: initialRevision, initialPayloadDigest: initialDigest,
		status:      jobdb.JobStatusReady,
		jobType:     jobType,
		createdAt:   r.now(),
		metadata:    cloneJSON(storedMetadata),
		payload:     payloadJSON,
		route:       jobdb.Route{JobType: jobType},
		chapters:    make(map[int64]*toyChapter),
		availableAt: r.now(),
	}
	for ordinal, chapter := range targetChapters {
		td, decodeErr := r.taskDataFromChapter(jobKey, chapter)
		if decodeErr != nil {
			return jobdb.JobHandle{}, decodeErr
		}
		record.chapters[ordinal] = &toyChapter{
			TaskType:  chapter.TaskType,
			CreatedAt: chapter.CreatedAt,
			Input:     td,
			Output:    td,
			Attempt:   1,
		}
	}
	r.engine.jobRecords[jobKey] = record
	if err := r.engine.publishGoalLocked(ctx, jobKey, record); err != nil {
		delete(r.engine.jobRecords, jobKey)
		return jobdb.JobHandle{}, err
	}
	r.engine.runtimeChapters[jobKey] = targetChapters
	for _, ch := range targetChapters {
		r.engine.recordProvenanceLocked(jobKey, ch)
	}
	for key, data := range targetArtifacts {
		r.engine.runtimeArtifacts[key] = data
	}
	publishedRoute = record.route
	return record.cell.Handle(jobKey), nil
}

func (r *Runtime) existingEquivalentRestartJob(jobKey jobdb.JobKey, job jobdb.SubmitRestartJob, expected map[int64]jobdb.Chapter, expectedMetadata json.RawMessage) (jobdb.JobHandle, bool, error) {
	record, ok := r.engine.jobRecords[jobKey]
	if !ok {
		return jobdb.JobHandle{}, false, nil
	}
	if record == nil {
		return jobdb.JobHandle{}, false, jobdb.NewExistingJobMismatchError(fmt.Sprintf("job %s already exists without state", jobKey))
	}
	initial, _, err := clientpayload.Initial(job.ClientPayloadUpdate)
	if err != nil {
		return jobdb.JobHandle{}, false, err
	}
	digest, err := clientpayload.Digest(initial)
	if err != nil {
		return jobdb.JobHandle{}, false, err
	}
	if record.initialPayloadDigest != digest {
		return jobdb.JobHandle{}, false, jobdb.NewExistingJobMismatchError("initial client payload differs")
	}

	if !bytes.Equal(record.metadata, expectedMetadata) {
		return jobdb.JobHandle{}, false, jobdb.NewExistingJobMismatchError(fmt.Sprintf("job %s already exists with different metadata", jobKey))
	}
	existing := r.engine.runtimeChapters[jobKey]
	if existing == nil {
		return jobdb.JobHandle{}, false, jobdb.NewExistingJobMismatchError(fmt.Sprintf("job %s already exists without runtime chapters", jobKey))
	}
	for ordinal := int64(0); ordinal <= job.LastStepToKeep; ordinal++ {
		want, ok := expected[ordinal]
		if !ok {
			return jobdb.JobHandle{}, false, jobdb.NewExistingJobMismatchError(fmt.Sprintf("job %s is missing expected restart chapter %d", jobKey, ordinal))
		}
		got, ok := existing[ordinal]
		if !ok {
			return jobdb.JobHandle{}, false, jobdb.NewExistingJobMismatchError(fmt.Sprintf("job %s already exists with different restart history at ordinal %d", jobKey, ordinal))
		}
		if !reflect.DeepEqual(cloneChapter(got), cloneChapter(want)) {
			return jobdb.JobHandle{}, false, jobdb.NewExistingJobMismatchError(fmt.Sprintf("job %s already exists with different restart history at ordinal %d", jobKey, ordinal))
		}
	}
	if job.ExecutionRestart != nil {
		got, ok := existing[job.LastStepToKeep+1]
		want := expected[job.LastStepToKeep+1]
		if !ok || !reflect.DeepEqual(got.Body, want.Body) {
			return jobdb.JobHandle{}, false, jobdb.NewExistingJobMismatchError("execution restart payload differs")
		}
	}
	if next, ok := existing[job.LastStepToKeep+1]; ok && runtimecodec.ChapterIs(next, runtimecodec.ChapterTypeRestartExtra) && job.ExtraTaskOutput == nil {
		return jobdb.JobHandle{}, false, jobdb.NewExistingJobMismatchError(fmt.Sprintf("job %s already exists with restart extra output that was not requested", jobKey))
	}
	return record.cell.Handle(jobKey), true, nil
}

func (r *Runtime) CancelJob(ctx context.Context, req jobdb.CancelJobRequest) error {
	if projectErr := jobdb.RequireProjectWrite(ctx, r.projects, req.JobKey.TenantId); projectErr != nil {
		return projectErr
	}

	if req.Superseded != "" {
		if err := goalstate.AuthorizeLinkedCancellation(ctx, req, r.engine.VisibleJob); err != nil {
			return err
		}
	}
	r.engine.mu.Lock()
	_, err := r.engine.cancelJobLocked(req)
	r.engine.mu.Unlock()
	if err == nil {
		r.engine.hintWork(req.JobKey.TenantId, jobdb.Route{})
	}
	return err
}

func (r *Runtime) PollWork(ctx context.Context, req jobdb.PollWorkRequest) ([]jobdb.ExecutionLease, error) {
	if req.WorkerID == "" {
		req.WorkerID = "toy"
	}
	for _, route := range req.Routes {
		if err := route.Validate(); err != nil {
			return nil, err
		}
	}
	if req.LeaseDuration < 0 {
		return nil, fmt.Errorf("lease duration must be >= 0")
	}
	if req.TenantId == "" {
		return nil, fmt.Errorf("tenant_id is required for PollWork")
	}
	metadataPredicates, err := normalizeMetadataPredicates(req.MetadataEquals)
	if err != nil {
		return nil, err
	}

	if projectErr := jobdb.RequireProjectWrite(ctx, r.projects, req.TenantId); projectErr != nil {
		var projectZero0 []jobdb.ExecutionLease
		return projectZero0, projectErr
	}
	if len(req.Routes) == 0 {
		return nil, nil
	}
	return workwait.Run(ctx, req.LongPollUntil, []string{req.TenantId}, req.Routes, r.now, toyWorkSource{r.engine}, func(ctx context.Context) ([]jobdb.ExecutionLease, bool, error) {
		leases, err := r.pollOnce(ctx, req, metadataPredicates)
		return leases, len(leases) > 0, err
	})
}

func (r *Runtime) pollOnce(ctx context.Context, req jobdb.PollWorkRequest, metadataPredicates []normalizedMetadataPredicate) ([]jobdb.ExecutionLease, error) {
	if err := lockProbe(ctx, &r.engine.mu); err != nil {
		return nil, err
	}
	defer r.engine.mu.Unlock()
	allowed, e := r.engine.cellsLocked(req.TenantId).Select(ctx, req.TenantId, req.CellNames, "jobs.acquire")
	if e != nil {
		return nil, e
	}

	limit := req.Limit
	if limit <= 0 {
		limit = 1
	}
	capSet := make(map[jobdb.Route]struct{}, len(req.Routes))
	for _, route := range req.Routes {
		if route.JobType != "" {
			capSet[route] = struct{}{}
		}
	}
	out := make([]jobdb.ExecutionLease, 0, limit)
	interrupted := func(err error) ([]jobdb.ExecutionLease, error) {
		if len(out) > 0 {
			return out, nil
		}
		return nil, err
	}
	for key, record := range r.engine.jobRecords {
		if err := workwait.ProbeErr(ctx); err != nil {
			return interrupted(err)
		}
		if key.TenantId != req.TenantId || !allowed[record.cell.CellID] || r.engine.cellsLocked(req.TenantId).Cells[record.cell.CellID].State != jobdb.CellActive {
			continue
		}
		if err := lockProbe(ctx, &record.mu); err != nil {
			return interrupted(err)
		}
		now := r.now()
		if err := r.advanceRecordStateWithContextLocked(ctx, key.TenantId, now, record); err != nil {
			record.mu.Unlock()
			return interrupted(err)
		}
		if record.leased || record.status != jobdb.JobStatusReady {
			record.mu.Unlock()
			continue
		}
		if _, ok := capSet[effectiveRoute(record, now)]; !ok {
			record.mu.Unlock()
			continue
		}
		if len(metadataPredicates) > 0 {
			match, err := metadataMatches(record.metadata, metadataPredicates)
			if err != nil {
				record.mu.Unlock()
				return nil, err
			}
			if !match {
				record.mu.Unlock()
				continue
			}
		}
		if err := workwait.ProbeErr(ctx); err != nil {
			record.mu.Unlock()
			return interrupted(err)
		}
		if record.alternateRoute != nil && !now.Before(record.alternateAt) {
			record.route = *record.alternateRoute
			if record.resourceResume == nil {
				record.alternateRoute = nil
			}
		}
		record.leased = true
		record.status = jobdb.JobStatusActive
		if record.crashBudgetRemaining > 0 && record.leaseID != "" && !runtimecore.IsAppendWorker(record.leaseWorkerID) {
			record.crashBudgetRemaining--
		}
		previousLeaseID := record.leaseID
		record.leaseID = ksuid.New().String()
		record.leaseWorkerID = req.WorkerID
		record.leaseExpiresAt = now.Add(toyLeaseDurationOrDefault(req.LeaseDuration))
		record.lastLeaseUpdatedAt = &now
		r.engine.appendLeaseEventLocked(record, now, jobdb.LeaseAcquisitionPoll, previousLeaseID, nil)
		payload := cloneJSON(record.payload)
		out = append(out, &runtimeLease{state: recordExecutionState(record),
			runtime: r,
			jobKey:  key,
			leaseID: record.leaseID,
			route:   record.route,
			payload: payload, clientPayload: cloneJSON(record.clientPayload), clientPayloadRevision: record.clientPayloadRevision, workerID: req.WorkerID,
			expiresAt:  now.Add(toyLeaseDurationOrDefault(req.LeaseDuration)),
			duration:   toyLeaseDurationOrDefault(req.LeaseDuration),
			schemaHash: jobmetadata.SchemaHashFromStoredMetadata(record.metadata),
		})
		record.mu.Unlock()
		if len(out) >= limit {
			break
		}
	}
	return out, nil
}

func (r *Runtime) GetJobLease(ctx context.Context, req jobdb.GetJobLeaseRequest) (jobdb.ExecutionLease, error) {
	if req.WorkerID == "" {
		req.WorkerID = "toy"
	}
	for _, route := range req.Routes {
		if err := route.Validate(); err != nil {
			return nil, err
		}
	}
	if req.LeaseDuration < 0 {
		return nil, fmt.Errorf("lease duration must be >= 0")
	}

	capSet := make(map[jobdb.Route]struct{}, len(req.Routes))
	for _, route := range req.Routes {
		if route.JobType != "" {
			capSet[route] = struct{}{}
		}
	}
	if len(capSet) == 0 {
		return nil, fmt.Errorf("at least one route is required")
	}

	if projectErr := jobdb.RequireProjectWrite(ctx, r.projects, req.JobKey.TenantId); projectErr != nil {
		var projectZero0 jobdb.ExecutionLease
		return projectZero0, projectErr
	}

	r.engine.mu.Lock()

	record := r.engine.jobRecords[req.JobKey]
	if record == nil {
		r.engine.mu.Unlock()
		return nil, nil
	}

	if err := jobdb.AuthorizeCell(ctx, req.JobKey.TenantId, record.cell.CellID, "jobs.acquire"); err != nil {
		r.engine.mu.Unlock()
		return nil, err
	}
	if r.engine.cellsLocked(req.JobKey.TenantId).Cells[record.cell.CellID].State != jobdb.CellActive {
		r.engine.mu.Unlock()
		return nil, jobdb.ErrCellRetired
	}

	record.mu.Lock()
	now := r.now()
	r.advanceRecordStateLocked(req.JobKey.TenantId, now, record)
	if record.leased || record.status != jobdb.JobStatusReady {
		record.mu.Unlock()
		r.engine.mu.Unlock()
		return nil, nil
	}
	if _, ok := capSet[effectiveRoute(record, now)]; !ok {
		record.mu.Unlock()
		r.engine.mu.Unlock()
		return nil, nil
	}

	if record.alternateRoute != nil && !now.Before(record.alternateAt) {
		record.route = *record.alternateRoute
		if record.resourceResume == nil {
			record.alternateRoute = nil
		}
	}
	record.leased = true
	record.status = jobdb.JobStatusActive
	if record.crashBudgetRemaining > 0 && record.leaseID != "" && !runtimecore.IsAppendWorker(record.leaseWorkerID) {
		record.crashBudgetRemaining--
	}
	previousLeaseID := record.leaseID
	record.leaseID = ksuid.New().String()
	record.leaseWorkerID = req.WorkerID
	record.leaseExpiresAt = now.Add(toyLeaseDurationOrDefault(req.LeaseDuration))
	record.lastLeaseUpdatedAt = &now
	r.engine.appendLeaseEventLocked(record, now, jobdb.LeaseAcquisitionTargeted, previousLeaseID, nil)
	lease := &runtimeLease{state: recordExecutionState(record),
		runtime: r,
		jobKey:  req.JobKey,
		leaseID: record.leaseID,
		route:   record.route,
		payload: cloneJSON(record.payload), clientPayload: cloneJSON(record.clientPayload), clientPayloadRevision: record.clientPayloadRevision, workerID: req.WorkerID,
		expiresAt:  now.Add(toyLeaseDurationOrDefault(req.LeaseDuration)),
		duration:   toyLeaseDurationOrDefault(req.LeaseDuration),
		schemaHash: jobmetadata.SchemaHashFromStoredMetadata(record.metadata),
	}
	record.mu.Unlock()
	r.engine.mu.Unlock()
	return lease, nil
}

type jobInfoTaskData struct {
	taskData jobdb.TaskData
	err      error
}

func (d *jobInfoTaskData) GetData() (jobdb.Data, error) {
	if d.taskData == nil {
		return nil, d.err
	}
	data, err := d.taskData.GetData()
	if err != nil {
		return data, err
	}
	return data, d.err
}

func (d *jobInfoTaskData) GetDataOrPanic() jobdb.Data {
	data, err := d.GetData()
	if err != nil {
		panic(err)
	}
	return data
}

func (d *jobInfoTaskData) GetArtifacts() ([]jobdb.Artifact, error) {
	if jobdb.IsExecutionInfrastructureError(d.err) {
		return nil, d.err
	}
	if d.taskData == nil {
		return nil, d.err
	}
	return d.taskData.GetArtifacts()
}

func (d *jobInfoTaskData) TaskDataResult() (jobdb.TaskData, error) {
	return d.taskData, d.err
}

func (r *Runtime) GetJob(ctx context.Context, jobKey jobdb.JobKey) (out jobdb.JobInfo, retErr error) {
	defer func() { out.Superseded = goalstate.ProjectSuperseded(ctx, jobKey, out.Superseded, r.engine.VisibleJob) }()
	record := r.engine.getJobRecord(jobKey)
	if record == nil {
		return jobdb.JobInfo{}, jobdb.ErrJobNotFound
	}

	r.engine.mu.Lock()
	defer r.engine.mu.Unlock()
	record.mu.Lock()
	defer record.mu.Unlock()
	blocking, err := r.engine.blockingWaitLocked(ctx, jobKey, record, r.now())
	if err != nil {
		return jobdb.JobInfo{}, err
	}
	job := jobdb.JobInfo{AppendKey: record.appendKey, RecordKind: record.recordKind, TerminalFailure: jobdb.CloneGoalFailure(record.terminalFailure), Cell: r.engine.cellsLocked(jobKey.TenantId).Cells[record.cell.CellID].Name, CellID: record.cell.CellID, CellRepo: record.cell.CellRepo, NextRoute: jobdb.CloneRoute(&record.route), WaitFor: append([]string(nil), record.waitFor...), CompletionStatus: record.completionStatus, CompletionDetail: record.completionDetail, BlockingWait: blocking,
		Superseded:    record.superseded,
		ClientPayload: cloneJSON(record.clientPayload), ClientPayloadRevision: record.clientPayloadRevision, ExecutionState: recordExecutionState(record),
		Status:     r.engine.availableStatusLocked(jobKey.TenantId, r.now(), record),
		Data:       &jobInfoTaskData{err: jobdb.ErrJobNotComplete},
		SchemaHash: jobmetadata.SchemaHashFromStoredMetadata(record.metadata),
	}
	if source := record.restartSource; source.JobId != "" && r.engine.jobRecords[source] != nil &&
		jobdb.AuthorizeJobRead(ctx, jobKey) == nil && jobdb.AuthorizeJobRead(ctx, source) == nil {
		job.RestartSource = &source
	}
	if jobdb.AuthorizeCell(ctx, jobKey.TenantId, record.cell.CellID, "jobs.list") == nil {
		job.ExtendedMetadata = record.currentJobMetadata()
		job.ExtendedMetadataComplete = record.jobMetadataComplete()
	}
	if record.recordKind.IsTerminalRecord() {
		if err := validateProtectedToyRecord(record); err != nil {
			return jobdb.JobInfo{}, err
		}
		job.NextRoute = nil
		job.ExecutionState = jobdb.ExecutionState{}
	}
	if err := job.ValidateRecord(); err != nil {
		return jobdb.JobInfo{}, err
	}
	if record.recordKind.IsTerminalRecord() {
		job.Data = &jobInfoTaskData{err: job.TerminalRecordFailure()}
		return job, nil
	}
	if record.status == jobdb.JobStatusCompleted || record.status == jobdb.JobStatusCancelled {
		job.Data = &jobInfoTaskData{taskData: record.result, err: record.err}
	}
	return job, nil
}

func (r *Runtime) GetJobRun(ctx context.Context, req jobdb.GetJobRunRequest) (jobdb.GetJobRunResponse, error) {
	return r.engine.GetJobRun(ctx, req)
}

func (r *Runtime) ListJobs(ctx context.Context, req jobdb.ListJobsRequest) (jobdb.ListJobsResponse, error) {
	if err := req.ValidateRoutes(); err != nil {
		return jobdb.ListJobsResponse{}, err
	}
	return workwait.Run(ctx, req.LongPollUntil, req.TenantIds, req.AvailableRoutes, r.now, toyWorkSource{r.engine}, func(ctx context.Context) (jobdb.ListJobsResponse, bool, error) {
		page, err := r.engine.ListJobs(ctx, req)
		return page, err == nil && len(page.Jobs) > 0, err
	})
}

func (r *Runtime) GetChapter(ctx context.Context, ref jobdb.ChapterRef) (jobdb.Chapter, error) {
	if err := r.requirePublishedJob(ctx, ref.JobKey); err != nil {
		return jobdb.Chapter{}, err
	}

	r.engine.mu.Lock()
	defer r.engine.mu.Unlock()
	chapters := r.engine.runtimeChapters[ref.JobKey]
	if chapters == nil {
		return jobdb.Chapter{}, jobdb.ErrChapterNotFound
	}
	chapter, ok := chapters[ref.Ordinal]
	if !ok {
		return jobdb.Chapter{}, jobdb.ErrChapterNotFound
	}
	return cloneChapter(chapter), nil
}

func (r *Runtime) ListChapters(ctx context.Context, req jobdb.ListChaptersRequest) ([]jobdb.Chapter, error) {
	if err := r.requirePublishedJob(ctx, req.JobKey); err != nil {
		return nil, err
	}

	if req.StartOrdinal < 0 {
		return nil, fmt.Errorf("start ordinal must be >= 0")
	}
	r.engine.mu.Lock()

	chapters := r.engine.runtimeChapters[req.JobKey]
	if chapters == nil {
		r.engine.mu.Unlock()
		// Protected records deliberately have no chapter log. Validate their
		// retained facts before accepting that absence as an empty inventory.
		info, err := r.GetJob(ctx, req.JobKey)
		if err != nil {
			return nil, err
		}
		if info.RecordKind.IsTerminalRecord() {
			return []jobdb.Chapter{}, nil
		}
		return nil, jobdb.ErrJobNotFound
	}
	defer r.engine.mu.Unlock()

	ordinals := make([]int64, 0, len(chapters))
	for ordinal := range chapters {
		ordinals = append(ordinals, ordinal)
	}
	sort.Slice(ordinals, func(i, j int) bool { return ordinals[i] < ordinals[j] })

	out := make([]jobdb.Chapter, 0, len(ordinals))
	for _, ordinal := range ordinals {
		if ordinal < req.StartOrdinal {
			continue
		}
		if req.EndOrdinal != nil && ordinal > *req.EndOrdinal {
			break
		}
		out = append(out, cloneChapter(chapters[ordinal]))
	}
	return out, nil
}

func (r *Runtime) PutChapter(ctx context.Context, req jobdb.PutChapterRequest) error {
	_, err := r.AppendChapter(ctx, jobdb.AppendChapterRequest{Numbered: &req})
	return err
}

func (r *Runtime) appendNumbered(ctx context.Context, req jobdb.PutChapterRequest) error {
	if projectErr := jobdb.RequireProjectWrite(ctx, r.projects, req.Ref.JobKey.TenantId); projectErr != nil {
		return projectErr
	}

	if req.LeaseID == "" {
		return fmt.Errorf("lease id is required for PutChapter")
	}
	if req.Ref.Ordinal < 0 {
		return fmt.Errorf("chapter ordinal must be >= 0")
	}
	if req.Chapter.Ordinal != req.Ref.Ordinal {
		return fmt.Errorf("chapter ordinal %d does not match target ordinal %d", req.Chapter.Ordinal, req.Ref.Ordinal)
	}
	record := r.engine.getJobRecord(req.Ref.JobKey)
	if record == nil {
		return jobdb.ErrJobNotFound
	}
	if _, err := leaseauth.Authorize(ctx, req.Ref.JobKey, req.LeaseID); err != nil {
		return err
	}
	record.mu.Lock()
	valid := record.leaseID == req.LeaseID && record.leased && record.leaseExpiresAt.After(r.now()) && !record.cancelled && record.archived == nil
	if claims, ok := leaseauth.ClaimsFromContext(ctx); ok {
		valid = valid && claims.WorkerID == record.leaseWorkerID
	}
	record.mu.Unlock()
	if !valid {
		return jobdb.ErrExecutionLeaseLost
	}

	chapter, artifacts, err := r.stageChapterWrite(ctx, req)
	if err != nil {
		return err
	}
	schemaHash := ""
	if claims, ok := leaseauth.ClaimsFromContext(ctx); ok && leaseauth.Matches(claims, req.Ref.JobKey, req.LeaseID) {
		schemaHash = claims.SchemaHash
	}
	if schemaHash == "" {
		record.mu.Lock()
		schemaHash = jobmetadata.SchemaHashFromStoredMetadata(record.metadata)
		record.mu.Unlock()
	}
	if err := runtimecore.ValidateOrdinaryChapter(ctx, r, jobdb.JobSchemaKey{TenantId: req.Ref.JobKey.TenantId, SchemaHash: schemaHash}, chapter); err != nil {
		return err
	}
	workerID := ""
	if claims, ok := leaseauth.ClaimsFromContext(ctx); ok {
		workerID = claims.WorkerID
	}
	return r.publishRuntimeChapter(req.Ref.JobKey, req.Ref.Ordinal, chapter, artifacts, req.LeaseID, workerID)
}

func (r *Runtime) storeRuntimeChapter(jobKey jobdb.JobKey, ordinal int64, chapter jobdb.Chapter) error {
	return r.publishRuntimeChapter(jobKey, ordinal, chapter, nil, "", "")
}

func (r *Runtime) publishRuntimeChapter(jobKey jobdb.JobKey, ordinal int64, chapter jobdb.Chapter, artifacts map[string][]byte, leaseID, workerID string) error {
	chapterType, err := runtimecodec.ChapterType(chapter)
	if err != nil {
		return err
	}
	payloadKind, payload, err := runtimecodec.ChapterPayload(chapter)
	if err != nil {
		return err
	}

	r.engine.mu.Lock()
	chapters := r.engine.runtimeChapters[jobKey]
	if chapters == nil {
		r.engine.mu.Unlock()
		return jobdb.ErrJobNotFound
	}
	if ordinal < 0 {
		r.engine.mu.Unlock()
		return fmt.Errorf("chapter ordinal must be >= 0")
	}
	if chapter.Ordinal != ordinal {
		r.engine.mu.Unlock()
		return fmt.Errorf("chapter ordinal %d does not match target ordinal %d", chapter.Ordinal, ordinal)
	}
	if _, exists := chapters[ordinal]; exists {
		r.engine.mu.Unlock()
		return fmt.Errorf("%w: chapter ordinal %d already exists", jobdb.ErrConflict, ordinal)
	}
	if ordinal > 0 {
		if _, exists := chapters[ordinal-1]; !exists {
			r.engine.mu.Unlock()
			return fmt.Errorf("%w: chapter ordinal %d is not appendable", jobdb.ErrConflict, ordinal)
		}
	}
	record := r.engine.jobRecords[jobKey]
	if leaseID != "" {
		if record == nil {
			r.engine.mu.Unlock()
			return jobdb.ErrJobNotFound
		}
		record.mu.Lock()
		if !record.leased || record.leaseID != leaseID || (workerID != "" && workerID != record.leaseWorkerID) || !record.leaseExpiresAt.After(r.now()) || record.cancelled || record.archived != nil {
			record.mu.Unlock()
			r.engine.mu.Unlock()
			return jobdb.ErrExecutionLeaseLost
		}
	}
	chapters[ordinal] = cloneChapter(chapter)
	for name, contents := range artifacts {
		r.engine.runtimeArtifacts[runtimeArtifactKey{jobKey: jobKey, ordinal: ordinal, name: name}] = contents
	}
	if leaseID != "" {
		record.mu.Unlock()
	}
	r.engine.recordProvenanceLocked(jobKey, chapter)
	r.engine.mu.Unlock()

	if record == nil {
		return nil
	}
	td, err := r.taskDataFromChapter(jobKey, chapter)
	if err != nil && chapterType != runtimecodec.ChapterTypeJobAttemptOutcome && td == nil {
		return err
	}
	meta, _ := extractAttemptFromMetadata(chapter.Metadata)
	record.mu.Lock()
	if chapterType != runtimecodec.ChapterTypeJobAttemptOutcome {
		record.chapters[ordinal] = &toyChapter{
			TaskType:  chapter.TaskType,
			CreatedAt: chapter.CreatedAt,
			Input:     td,
			Output:    td,
			Attempt:   meta,
			Err:       err,
		}
	}
	if chapterType == runtimecodec.ChapterTypeJobAttemptOutcome {
		record.result = td
		if td == nil {
			record.result = &jobdb.EnvelopedTaskData{
				SimpleTaskData: jobdb.SimpleTaskData{
					Data: append([]byte(nil), payload...),
				},
				Kind: payloadKind,
			}
		}
		_, resultErr := r.taskDataFromChapter(jobKey, chapter)
		record.err = resultErr
	}
	record.mu.Unlock()
	return nil
}

func (r *Runtime) OpenArtifact(ctx context.Context, ref jobdb.ArtifactRef) (jobdb.ArtifactReader, error) {
	if err := r.requirePublishedJob(ctx, ref.JobKey); err != nil {
		return nil, err
	}

	return r.engine.OpenStoredArtifact(ctx, ref)
}

func (r *Runtime) materializeTaskData(ctx context.Context, jobKey jobdb.JobKey, ordinal int64, data jobdb.TaskData) (jobdb.TaskData, []jobdb.StoredArtifact, error) {
	if data == nil {
		return nil, nil, nil
	}
	raw, err := data.GetData()
	if err != nil {
		return nil, nil, err
	}
	artifacts, err := data.GetArtifacts()
	if err != nil {
		return nil, nil, err
	}
	materialized, err := materializeArtifacts(ctx, artifacts, r.engine.logger)
	if err != nil {
		return nil, nil, err
	}
	assignToyArtifactKeys(materialized, jobKey.JobId, ordinal)
	stored := make([]jobdb.StoredArtifact, 0, len(materialized))
	for _, art := range materialized {
		if art == nil {
			continue
		}
		bytes, err := art.Bytes(ctx)
		if err != nil {
			return nil, nil, err
		}
		digest, err := art.Sha256(ctx)
		if err != nil {
			return nil, nil, err
		}
		r.engine.mu.Lock()
		r.engine.runtimeArtifacts[runtimeArtifactKey{jobKey: jobKey, ordinal: ordinal, name: art.Name()}] = append([]byte(nil), bytes...)
		r.engine.mu.Unlock()
		stored = append(stored, jobdb.StoredArtifact{Name: art.Name(), Digest: digest, Size: art.Size()})
	}
	return &jobdb.SimpleTaskData{Data: raw, Artifacts: materialized}, stored, nil
}

func (r *Runtime) prepareChapterWrite(ctx context.Context, req jobdb.PutChapterRequest) (jobdb.Chapter, error) {
	chapter, pending, err := r.stageChapterWrite(ctx, req)
	if err != nil || len(pending) == 0 {
		return chapter, err
	}
	r.engine.mu.Lock()
	defer r.engine.mu.Unlock()
	for name, contents := range pending {
		r.engine.runtimeArtifacts[runtimeArtifactKey{jobKey: req.Ref.JobKey, ordinal: req.Ref.Ordinal, name: name}] = contents
	}
	return chapter, nil
}

func (r *Runtime) stageChapterWrite(ctx context.Context, req jobdb.PutChapterRequest) (jobdb.Chapter, map[string][]byte, error) {
	if err := jobdb.ValidateChapterApplicationPayload(ctx, req.Chapter, r.ChapterApplicationPayloadLimit()); err != nil {
		return jobdb.Chapter{}, nil, err
	}
	chapter := req.Chapter
	if len(req.ArtifactUploads) == 0 {
		if len(chapter.Artifacts) > 0 {
			return jobdb.Chapter{}, nil, fmt.Errorf("put chapter with artifact descriptors but no artifact uploads")
		}
		return chapter, nil, nil
	}

	pending := make(map[string][]byte, len(req.ArtifactUploads))
	stored := make([]jobdb.StoredArtifact, 0, len(req.ArtifactUploads))
	for _, item := range req.ArtifactUploads {
		if item.Open == nil {
			return jobdb.Chapter{}, nil, fmt.Errorf("artifact %q missing opener", item.Name)
		}
		rc, err := item.Open()
		if err != nil {
			return jobdb.Chapter{}, nil, err
		}
		data, err := io.ReadAll(rc)
		_ = rc.Close()
		if err != nil {
			return jobdb.Chapter{}, nil, err
		}
		art := jobdb.NewArtifactFromBytes(item.Name, data)
		digest, err := art.Sha256(ctx)
		if err != nil {
			return jobdb.Chapter{}, nil, err
		}
		pending[item.Name] = data
		stored = append(stored, jobdb.StoredArtifact{
			Name:   item.Name,
			Digest: digest,
			Size:   int64(len(data)),
		})
	}
	if err := validateStoredArtifactDescriptors(chapter.Artifacts, stored); err != nil {
		return jobdb.Chapter{}, nil, err
	}
	chapter.Artifacts = stored
	return chapter, pending, nil
}

func validateStoredArtifactDescriptors(existing []jobdb.StoredArtifact, computed []jobdb.StoredArtifact) error {
	if len(existing) == 0 {
		return nil
	}
	if len(existing) != len(computed) {
		return fmt.Errorf("chapter artifact metadata count %d does not match uploads %d", len(existing), len(computed))
	}
	for i := range existing {
		if existing[i].Name != computed[i].Name {
			return fmt.Errorf("chapter artifact %d name %q does not match uploaded artifact %q", i, existing[i].Name, computed[i].Name)
		}
		if existing[i].Size != 0 && existing[i].Size != computed[i].Size {
			return fmt.Errorf("chapter artifact %q size %d does not match uploaded size %d", existing[i].Name, existing[i].Size, computed[i].Size)
		}
		if existing[i].Digest != "" && existing[i].Digest != computed[i].Digest {
			return fmt.Errorf("chapter artifact %q digest %q does not match uploaded digest %q", existing[i].Name, existing[i].Digest, computed[i].Digest)
		}
	}
	return nil
}

func (r *Runtime) taskDataFromChapter(jobKey jobdb.JobKey, chapter jobdb.Chapter) (jobdb.TaskData, error) {
	artifacts := make([]jobdb.Artifact, 0, len(chapter.Artifacts))
	for _, art := range chapter.Artifacts {
		artifacts = append(artifacts, jobdb.NewArtifact(art.Name, func() (io.ReadCloser, int64, error) {
			reader, err := r.OpenArtifact(context.Background(), jobdb.ArtifactRef{
				JobKey:  jobKey,
				Ordinal: chapter.Ordinal,
				Name:    art.Name,
				Digest:  art.Digest,
			})
			if err != nil {
				return nil, 0, err
			}
			rc, err := reader.Open()
			return rc, art.Size, err
		}, func() error { return nil }))
	}
	payloadKind, payloadData, err := runtimecodec.ChapterPayload(chapter)
	if err != nil {
		return nil, err
	}
	switch payloadKind {
	case runtimecodec.PayloadKindApp:
		return &jobdb.EnvelopedTaskData{
			SimpleTaskData: jobdb.SimpleTaskData{
				Data:      append([]byte(nil), payloadData...),
				Artifacts: artifacts,
			},
			Kind: payloadKind,
		}, nil
	case runtimecodec.PayloadKindTimeout:
		var payload jobdb.TimeoutPayload
		if err := json.Unmarshal(payloadData, &payload); err != nil {
			return nil, err
		}
		return &jobdb.EnvelopedTaskData{
			SimpleTaskData: jobdb.SimpleTaskData{Data: append([]byte(nil), payloadData...), Artifacts: artifacts},
			Kind:           payloadKind,
		}, jobdb.TimeoutError{Payload: payload}
	case runtimecodec.PayloadKindAppError:
		var payload jobdb.AppErrorPayload
		if err := json.Unmarshal(payloadData, &payload); err != nil {
			return nil, err
		}
		if jobFailedErr, ok := decodeToyJobFailedAppError(payload); ok {
			return &jobdb.EnvelopedTaskData{
				SimpleTaskData: jobdb.SimpleTaskData{Data: append([]byte(nil), payloadData...), Artifacts: artifacts},
				Kind:           payloadKind,
			}, jobFailedErr
		}
		return &jobdb.EnvelopedTaskData{
			SimpleTaskData: jobdb.SimpleTaskData{Data: append([]byte(nil), payloadData...), Artifacts: artifacts},
			Kind:           payloadKind,
		}, jobdb.AppError{Payload: payload}
	case runtimecodec.PayloadKindSystemError:
		var payload jobdb.SystemErrorPayload
		if err := json.Unmarshal(payloadData, &payload); err != nil {
			return nil, err
		}
		return &jobdb.EnvelopedTaskData{
			SimpleTaskData: jobdb.SimpleTaskData{Data: append([]byte(nil), payloadData...), Artifacts: artifacts},
			Kind:           payloadKind,
		}, jobdb.SystemError{Payload: payload}
	default:
		return &jobdb.EnvelopedTaskData{
			SimpleTaskData: jobdb.SimpleTaskData{Data: append([]byte(nil), payloadData...), Artifacts: artifacts},
			Kind:           payloadKind,
		}, nil
	}
}

func (r *Runtime) advanceRecordStateLocked(tenantId string, now time.Time, record *jobRecord) {
	_ = r.advanceRecordStateWithContextLocked(context.Background(), tenantId, now, record)
}

func (r *Runtime) advanceRecordStateWithContextLocked(ctx context.Context, tenantId string, now time.Time, record *jobRecord) error {
	// An append claim only overlays the lease. Polling must not replace the
	// underlying pending status or clear the predecessor wait while it is live.
	if record.leased && runtimecore.IsAppendWorker(record.leaseWorkerID) && record.leaseExpiresAt.After(now) {
		return nil
	}
	status, err := r.engine.availableStatusWithContextLocked(ctx, tenantId, now, record)
	if err != nil {
		return err
	}
	if record.leased && !record.leaseExpiresAt.After(now) && record.archived == nil && !record.cancelled {
		record.leased = false
	}
	if record.status == jobdb.JobStatusPendingJobs && status != jobdb.JobStatusPendingJobs {
		record.waitDeadline = time.Time{}
		record.waitFor = nil
	}
	record.status = status
	return nil
}

// availableStatusLocked projects scheduler eligibility without mutating the job.
// The caller holds the engine and record locks, as in lease acquisition.
func (e *ToyEngine) availableStatusLocked(tenantId string, now time.Time, record *jobRecord) jobdb.JobStatus {
	status, _ := e.availableStatusWithContextLocked(context.Background(), tenantId, now, record)
	return status
}

func (e *ToyEngine) availableStatusWithContextLocked(ctx context.Context, tenantId string, now time.Time, record *jobRecord) (jobdb.JobStatus, error) {
	status := record.currentStatus(now)
	if record.archived == nil && !record.cancelled && !(record.leased && record.leaseExpiresAt.After(now)) && record.resourceDeadlineDue(now) {
		return jobdb.JobStatusReady, nil
	}
	if record.archived == nil && !record.cancelled && !(record.leased && record.leaseExpiresAt.After(now)) && record.resourceNotBefore.After(now) {
		return jobdb.JobStatusAwaitingFuture, nil
	}
	if status == jobdb.JobStatusCrashConcern {
		return status, nil
	}
	if record.archived == nil && !record.cancelled && !(record.leased && record.leaseExpiresAt.After(now)) {
		ready, err := e.dependencyReadyLocked(record, now)
		if err != nil || !ready {
			return jobdb.JobStatusPendingJobs, nil
		}
		if record.dependencyWaitID != "" && status == jobdb.JobStatusPendingJobs {
			if record.availableAt.After(now) {
				status = jobdb.JobStatusAwaitingFuture
			} else {
				status = jobdb.JobStatusReady
			}
		}
	}
	if status == jobdb.JobStatusAwaitingFuture && !record.availableAt.After(now) {
		status = jobdb.JobStatusReady
	}
	if (status == jobdb.JobStatusPendingJobs || (record.appendKey != "" && record.archived == nil && !record.cancelled && !(record.leased && record.leaseExpiresAt.After(now)))) && len(record.waitFor) > 0 {
		status = jobdb.JobStatusPendingJobs
		complete := true
		for _, jobID := range record.waitFor {
			dep := e.jobRecords[jobdb.JobKey{TenantId: tenantId, JobId: jobID}]
			if dep == nil {
				continue
			}
			if err := lockProbe(ctx, &dep.mu); err != nil {
				return "", err
			}
			status := dep.status
			dep.mu.Unlock()
			if status != jobdb.JobStatusCompleted && status != jobdb.JobStatusCancelled {
				complete = false
				break
			}
		}
		if complete || (!record.waitDeadline.IsZero() && !record.waitDeadline.After(now)) {
			if !record.availableAt.IsZero() && record.availableAt.After(now) {
				status = jobdb.JobStatusAwaitingFuture
			} else {
				status = jobdb.JobStatusReady
			}
		}
	}
	return status, nil
}

func (r *Runtime) completeLease(ctx context.Context, jobKey jobdb.JobKey, leaseID string, workerID string, req jobdb.CompleteExecutionRequest) (retErr error) {
	if projectErr := jobdb.RequireProjectWrite(ctx, r.projects, jobKey.TenantId); projectErr != nil {
		return projectErr
	}

	if req.Chapter != nil && jobdb.ChapterPayloadFailure(*req.Chapter) {
		return r.completePayloadFailure(ctx, jobKey, leaseID, workerID, req)
	}

	if req.Chapter == nil {
		return fmt.Errorf("complete lease requires final chapter")
	}
	if !runtimecodec.ChapterIs(*req.Chapter, runtimecodec.ChapterTypeJobAttemptOutcome) {
		return fmt.Errorf("complete lease chapter must be %s", runtimecodec.ChapterTypeJobAttemptOutcome)
	}
	record := r.engine.getJobRecord(jobKey)
	if record == nil {
		return jobdb.ErrJobNotFound
	}
	record.mu.Lock()
	if leaseID == "" || record.leaseID != leaseID || record.leaseWorkerID != workerID || !record.leased || !record.leaseExpiresAt.After(r.now()) || record.cancelled || record.archived != nil {
		record.mu.Unlock()
		return jobdb.ErrExecutionLeaseLost
	}
	if _, _, err := clientpayload.Apply(record.clientPayload, record.clientPayloadRevision, req.ClientPayloadUpdate); err != nil {
		record.mu.Unlock()
		return err
	}
	schemaHash := jobmetadata.SchemaHashFromStoredMetadata(record.metadata)
	record.mu.Unlock()

	if _, err := r.ensureCompletionChapter(ctx, jobKey, leaseID, schemaHash, req); err != nil {
		return err
	}

	defer r.engine.hintOnSuccess(&retErr, jobKey.TenantId, jobdb.Route{})
	r.engine.mu.Lock()
	defer r.engine.mu.Unlock()
	record.mu.Lock()
	defer record.mu.Unlock()
	if leaseID == "" || record.leaseID != leaseID || record.leaseWorkerID != workerID || !record.leased || !record.leaseExpiresAt.After(r.now()) || record.cancelled || record.archived != nil {
		return jobdb.ErrExecutionLeaseLost
	}
	value, revision, err := clientpayload.Apply(record.clientPayload, record.clientPayloadRevision, req.ClientPayloadUpdate)
	if err != nil {
		return err
	}
	record.clientPayload, record.clientPayloadRevision = value, revision
	record.leased = false
	record.leaseID = ""
	now := r.now()
	record.archived = &now
	record.completionDetail = req.Detail
	record.completionStatus = req.Status
	if record.completionStatus == "" || record.completionStatus == "succeeded" {
		record.completionStatus = "success"
	}
	switch req.Status {
	case "cancelled":
		record.status = jobdb.JobStatusCancelled
		record.cancelled = true
		record.err = jobdb.ErrJobCancelled
	default:
		record.status = jobdb.JobStatusCompleted
	}
	r.engine.initGoalsLocked()
	return (waitstate.Engine{Store: r.engine.goalStoreLocked(), Now: now}).Complete(jobKey)
}

func (r *Runtime) ensureCompletionChapter(ctx context.Context, jobKey jobdb.JobKey, leaseID string, schemaHash string, req jobdb.CompleteExecutionRequest) (jobdb.Chapter, error) {
	ref := jobdb.ChapterRef{JobKey: jobKey, Ordinal: req.Chapter.Ordinal}
	if ref.Ordinal < 0 {
		return jobdb.Chapter{}, fmt.Errorf("chapter ordinal must be >= 0")
	}
	if existing, ok := r.existingRuntimeChapter(jobKey, ref.Ordinal); ok {
		candidate := *req.Chapter
		if len(req.ArtifactUploads) > 0 {
			prepared, err := r.prepareChapterWrite(ctx, jobdb.PutChapterRequest{
				LeaseID:         leaseID,
				Ref:             ref,
				Chapter:         *req.Chapter,
				ArtifactUploads: req.ArtifactUploads,
			})
			if err != nil {
				return jobdb.Chapter{}, err
			}
			candidate = prepared
		}
		if !reflect.DeepEqual(cloneChapter(existing), cloneChapter(candidate)) {
			return jobdb.Chapter{}, fmt.Errorf("%w: chapter ordinal %d already exists with different contents", jobdb.ErrConflict, ref.Ordinal)
		}
		return existing, nil
	}

	chapter, err := r.prepareChapterWrite(ctx, jobdb.PutChapterRequest{
		LeaseID:         leaseID,
		Ref:             ref,
		Chapter:         *req.Chapter,
		ArtifactUploads: req.ArtifactUploads,
	})
	if err != nil {
		return jobdb.Chapter{}, err
	}
	if err := runtimecore.ValidateLastChapter(ctx, r, jobdb.JobSchemaKey{TenantId: jobKey.TenantId, SchemaHash: schemaHash}, chapter); err != nil {
		return jobdb.Chapter{}, err
	}
	if err := r.storeRuntimeChapter(jobKey, ref.Ordinal, chapter); err != nil {
		return jobdb.Chapter{}, err
	}
	return chapter, nil
}

func (r *Runtime) existingRuntimeChapter(jobKey jobdb.JobKey, ordinal int64) (jobdb.Chapter, bool) {
	r.engine.mu.Lock()
	defer r.engine.mu.Unlock()
	chapters := r.engine.runtimeChapters[jobKey]
	if chapters == nil {
		return jobdb.Chapter{}, false
	}
	chapter, ok := chapters[ordinal]
	if !ok {
		return jobdb.Chapter{}, false
	}
	return cloneChapter(chapter), true
}

func (r *Runtime) rescheduleLease(jobKey jobdb.JobKey, leaseID string, workerID string, req jobdb.RescheduleExecutionRequest) (retErr error) {
	if projectErr := jobdb.RequireProjectWrite(context.Background(), r.projects, jobKey.TenantId); projectErr != nil {
		return projectErr
	}

	record := r.engine.getJobRecord(jobKey)
	if record == nil {
		return jobdb.ErrJobNotFound
	}
	route := req.NextRoute
	if req.AlternateRoute != nil {
		route = jobdb.Route{}
	}
	defer r.engine.hintOnSuccess(&retErr, jobKey.TenantId, route)
	r.engine.mu.Lock()
	defer r.engine.mu.Unlock()
	record.mu.Lock()
	defer record.mu.Unlock()
	if leaseID == "" || record.leaseID != leaseID || record.leaseWorkerID != workerID || !record.leased || !record.leaseExpiresAt.After(r.now()) || record.cancelled || record.archived != nil {
		return jobdb.ErrExecutionLeaseLost
	}
	if err := jobdb.ValidateDependencyReschedule(req); err != nil {
		return err
	}
	task, err := jobdb.RescheduleTaskWait(req.NextRoute, req.TaskWait)
	if err != nil {
		return err
	}
	if err := jobdb.ValidateAlternateRoute(req.AlternateRoute, req.AlternateAfter, task); err != nil {
		return err
	}
	value, revision, err := clientpayload.Apply(record.clientPayload, record.clientPayloadRevision, req.ClientPayloadUpdate)
	if err != nil {
		return err
	}
	state := workerJobPayload{}
	if err := json.Unmarshal(record.payload, &state); err != nil {
		return err
	}
	state.TaskWait = nil
	if task != nil {
		state.TaskWait = &workerTaskWait{InputStep: task.InputOrdinal, OutputStep: task.OutputOrdinal, InputHash: task.InputHash, Next: task.ResumeJobType}
	}
	r.engine.initGoalsLocked()
	nextGoals := r.engine.goalStoreLocked().Clone()
	waitID := ""
	if record.dependencyWaitID != "" && (req.DependencyWait == nil || req.DependencyWait.WaitID != record.dependencyWaitID) {
		if err := (waitstate.Engine{Store: nextGoals, Now: r.now()}).CloseConsumer(jobKey); err != nil {
			return err
		}
	}
	if req.DependencyWait != nil {
		if _, err := (waitstate.Engine{Store: nextGoals, Now: r.now()}).Register(jobKey, *req.DependencyWait, false); err != nil {
			return err
		}
		waitID = req.DependencyWait.WaitID
	}
	nextGoals.commit()
	record.dependencyWaitID = waitID
	record.clientPayload, record.clientPayloadRevision = value, revision
	record.leased = false
	record.leaseID = ""
	record.crashBudgetRemaining = 5
	record.resourceNotBefore = time.Time{}
	record.resourceResume = nil
	record.route = req.NextRoute
	record.alternateRoute = jobdb.CloneRoute(req.AlternateRoute)
	if req.AlternateAfter != nil {
		record.alternateAt = r.now().Add(*req.AlternateAfter)
	}
	record.payload = mustMarshalWorkerPayload(state)
	record.waitFor = append([]string(nil), req.WaitForJobIDs...)
	record.availableAt = time.Time{}
	record.waitDeadline = time.Time{}
	record.step = 0
	if wait, err := extractWorkerTaskWait(record.payload); err == nil && wait != nil {
		record.step = wait.OutputStep
		if _, exists := record.chapters[wait.OutputStep]; !exists {
			var input jobdb.TaskData
			if prev := record.chapters[wait.InputStep]; prev != nil {
				if prev.Output != nil {
					input = prev.Output
				} else {
					input = prev.Input
				}
			}
			record.chapters[wait.OutputStep] = &toyChapter{
				TaskType:  extractTaskType(req.NextRoute),
				CreatedAt: r.now(),
				Input:     input,
				Attempt:   1,
			}
		}
	}
	switch {
	case len(req.WaitForJobIDs) > 0:
		record.status = jobdb.JobStatusPendingJobs
		if req.WaitUntil != nil {
			record.waitDeadline = req.WaitUntil.UTC()
		}
	case req.WaitUntil != nil && req.WaitUntil.After(r.now()):
		record.status = jobdb.JobStatusAwaitingFuture
		record.availableAt = req.WaitUntil.UTC()
	default:
		record.status = jobdb.JobStatusReady
	}
	return nil
}

type runtimeLease struct {
	state                 jobdb.ExecutionState
	mu                    sync.Mutex // protects this handle's expiry during KeepAlive
	clientPayload         json.RawMessage
	clientPayloadRevision int64
	workerID              string
	runtime               *Runtime
	jobKey                jobdb.JobKey
	leaseID               string
	route                 jobdb.Route
	payload               json.RawMessage
	expiresAt             time.Time
	duration              time.Duration
	schemaHash            string
}

func (l *runtimeLease) LeaseID() string { return l.leaseID }
func (l *runtimeLease) Job() jobdb.JobHandle {
	l.runtime.engine.mu.Lock()
	defer l.runtime.engine.mu.Unlock()
	record := l.runtime.engine.jobRecords[l.jobKey]
	if record == nil {
		return jobdb.JobHandle{JobKey: l.jobKey}
	}
	return l.runtime.engine.cellHandleLocked(l.jobKey, record)
}
func (l *runtimeLease) Route() jobdb.Route             { return l.route }
func (l *runtimeLease) ClientPayload() json.RawMessage { return cloneJSON(l.clientPayload) }
func (l *runtimeLease) ClientPayloadRevision() int64   { return l.clientPayloadRevision }
func (l *runtimeLease) ExecutionState() jobdb.ExecutionState {
	return jobdb.CloneExecutionState(l.state)
}
func (l *runtimeLease) LeaseExpiry() time.Time {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.expiresAt
}

func (l *runtimeLease) checkExpiry() error {
	if !l.LeaseExpiry().After(l.runtime.now()) {
		return jobdb.ErrExecutionLeaseLost
	}
	return nil
}
func (l *runtimeLease) LeaseSchemaHash() string { return l.schemaHash }
func (l *runtimeLease) KeepAlive(ctx context.Context) error {

	if err := l.checkExpiry(); err != nil {
		return err
	}
	expiry, err := l.runtime.KeepAliveLeaseByIDWithExpiry(ctx, l.jobKey, l.leaseID, l.workerID, l.duration)
	if err == nil {
		l.mu.Lock()
		l.expiresAt = expiry
		l.mu.Unlock()
	}
	return err
}

func (l *runtimeLease) StopKeepAlive() {}
func (l *runtimeLease) Complete(ctx context.Context, req jobdb.CompleteExecutionRequest) error {

	if err := l.checkExpiry(); err != nil {
		return err
	}
	return l.runtime.completeLease(ctx, l.jobKey, l.leaseID, l.workerID, req)
}
func (l *runtimeLease) Reschedule(ctx context.Context, req jobdb.RescheduleExecutionRequest) error {

	if err := l.checkExpiry(); err != nil {
		return err
	}
	return l.runtime.rescheduleLease(l.jobKey, l.leaseID, l.workerID, req)
}
func (l *runtimeLease) SubmitJob(ctx context.Context, req jobdb.SubmitJobRequest) (jobdb.JobHandle, error) {
	if req.Job.GoalID != "" {
		return jobdb.JobHandle{}, jobdb.ErrPrimaryGoalSelectionUnsupported
	}
	if err := l.checkExpiry(); err != nil {
		return jobdb.JobHandle{}, err
	}
	return l.runtime.SubmitJobWithLeaseByID(ctx, l.jobKey, l.leaseID, l.workerID, req)
}
func (l *runtimeLease) SubmitRestartJob(ctx context.Context, req jobdb.SubmitRestartJobRequest) (jobdb.JobHandle, error) {
	if err := l.checkExpiry(); err != nil {
		return jobdb.JobHandle{}, err
	}
	return l.runtime.SubmitRestartJobWithLeaseByID(ctx, l.jobKey, l.leaseID, l.workerID, req)
}

func toyLeaseDurationOrDefault(d time.Duration) time.Duration {
	if d <= 0 {
		return defaultToyRemoteLeaseDuration
	}
	return d
}

func (r *Runtime) CompleteTaskIfWaiting(ctx context.Context, req jobdb.CompleteTaskIfWaitingRequest) error {

	if err := req.Route.Validate(); err != nil {
		return err
	}
	if req.Route.TaskType == "" {
		return fmt.Errorf("task route required")
	}
	if projectErr := jobdb.RequireProjectWrite(ctx, r.projects, req.JobKey.TenantId); projectErr != nil {
		return projectErr
	}

	r.engine.mu.Lock()
	record := r.engine.jobRecords[req.JobKey]
	if record == nil {
		r.engine.mu.Unlock()
		return jobdb.ErrJobNotFound
	}
	payloadInfo := workerJobPayload{}

	record.mu.Lock()
	r.advanceRecordStateLocked(req.JobKey.TenantId, r.now(), record)
	if record.status != jobdb.JobStatusReady || record.crashBudgetRemaining == 0 || record.resourceNotBefore.After(r.now()) || record.archived != nil || record.cancelled {
		record.mu.Unlock()
		r.engine.mu.Unlock()
		return fmt.Errorf("%w: task is not unheld", jobdb.ErrConflict)
	}
	payload := cloneJSON(record.payload)
	currentRoute := record.route
	record.mu.Unlock()
	r.engine.mu.Unlock()

	_ = json.Unmarshal(payload, &payloadInfo)
	wait, err := extractWorkerTaskWait(payload)
	if err != nil {
		return err
	}
	if wait == nil {
		return fmt.Errorf("%w: job is not waiting on an external task", jobdb.ErrConflict)
	}
	if currentRoute != req.Route {
		return fmt.Errorf("%w: waiting route %q does not match requested route %q", jobdb.ErrConflict, currentRoute, req.Route)
	}
	if req.ResumeJobType != "" && wait.Next != req.ResumeJobType {
		return fmt.Errorf("%w: resume need %q does not match requested resume need %q", jobdb.ErrConflict, wait.Next, req.ResumeJobType)
	}
	if req.InputOrdinal != 0 && wait.InputStep != req.InputOrdinal {
		return fmt.Errorf("%w: waiting input ordinal %d does not match requested input ordinal %d", jobdb.ErrConflict, wait.InputStep, req.InputOrdinal)
	}
	if wait.OutputStep != req.OutputOrdinal {
		return fmt.Errorf("%w: waiting output ordinal %d does not match requested output ordinal %d", jobdb.ErrConflict, wait.OutputStep, req.OutputOrdinal)
	}
	if req.InputHash != "" && wait.InputHash != req.InputHash {
		return fmt.Errorf("%w: waiting input hash does not match requested input hash", jobdb.ErrConflict)
	}

	if req.Data == nil {
		return fmt.Errorf("task data is required")
	}
	dataPayload, err := req.Data.GetData()
	if err != nil {
		return err
	}
	if !json.Valid(dataPayload) {
		return fmt.Errorf("task data must be valid JSON")
	}
	artifacts, err := req.Data.GetArtifacts()
	if err != nil {
		return err
	}
	pendingArtifacts := map[string][]byte{}
	defer cleanupArtifacts(ctx, artifacts, r.engine.logger)
	var storedArtifacts []jobdb.StoredArtifact
	for _, artifact := range artifacts {
		if artifact.Name() == "" {
			return fmt.Errorf("artifact name is required")
		}
		if _, exists := pendingArtifacts[artifact.Name()]; exists {
			return fmt.Errorf("duplicate artifact name")
		}
		data, err := artifact.Bytes(ctx)
		if err != nil {
			return err
		}
		pendingArtifacts[artifact.Name()] = append([]byte(nil), data...)
		storedArtifacts = append(storedArtifacts, jobdb.StoredArtifact{Name: artifact.Name(), Size: int64(len(data)), Digest: fmt.Sprintf("%x", sha256.Sum256(data))})
	}

	metadata, err := marshalChapterMetadata(map[string]any{
		"version":    1,
		"ordinal":    wait.OutputStep,
		"task_type":  extractTaskType(currentRoute),
		"created_at": r.now(),
		"input_hash": wait.InputHash,
		"attempt":    1,
		"run_policy": payloadInfo.RunPolicy,
	})
	if err != nil {
		return err
	}
	taskType := extractTaskType(currentRoute)
	if currentRoute.TaskType == "" {
		return fmt.Errorf("task type not found in route")
	}
	chapter := jobdb.Chapter{
		Ordinal:   wait.OutputStep,
		TaskType:  taskType,
		InputHash: wait.InputHash,
		CreatedAt: r.now(),
		Metadata:  metadata,
		Body: jobdb.TaskAttemptOutcomeChapter{Outcome: jobdb.ApplicationOutputOutcome{
			Output: jobdb.ApplicationOutputBytes{Data: append([]byte(nil), dataPayload...)},
		}},
		Artifacts: storedArtifacts,
	}
	completion, err := runtimecore.ExecutionCompletion(ctx, r, req, wait.InputStep)
	if err != nil {
		return err
	}
	if completion != nil {
		raw, _ := json.Marshal(completion)
		chapter.Body = jobdb.ExecutionChapter{Record: raw}
	}
	record.mu.Lock()
	schemaHash := jobmetadata.SchemaHashFromStoredMetadata(record.metadata)
	record.mu.Unlock()
	var sizeFailure *jobdb.ChapterApplicationPayloadError
	if err := runtimecore.ValidateOrdinaryChapter(ctx, r, jobdb.JobSchemaKey{TenantId: req.JobKey.TenantId, SchemaHash: schemaHash}, chapter); err != nil {
		if !errors.As(err, &sizeFailure) {
			return err
		}
		chapter = jobdb.PayloadFailureChapter(chapter, sizeFailure)
		pendingArtifacts = nil
	}
	var td jobdb.TaskData
	if sizeFailure == nil {
		td, err = r.taskDataFromChapter(req.JobKey, chapter)
		if err != nil {
			return err
		}
	}

	// Publication and the scheduler transition share one critical section. A
	// losing completion must not leave either a chapter or overwritten artifacts.
	var wake bool
	var wakeRoute jobdb.Route
	r.engine.mu.Lock()
	defer func() {
		r.engine.mu.Unlock()
		if wake {
			r.engine.hintWork(req.JobKey.TenantId, wakeRoute)
		}
	}()
	record = r.engine.jobRecords[req.JobKey]
	if record == nil {
		return jobdb.ErrJobNotFound
	}
	record.mu.Lock()
	defer record.mu.Unlock()
	r.advanceRecordStateLocked(req.JobKey.TenantId, r.now(), record)
	if record.leased || record.currentStatus(r.now()) != jobdb.JobStatusReady || record.crashBudgetRemaining == 0 || record.resourceNotBefore.After(r.now()) || record.archived != nil || record.cancelled || record.route != currentRoute || !bytes.Equal(record.payload, payload) {
		return fmt.Errorf("%w: waiting task changed", jobdb.ErrConflict)
	}
	chapters := r.engine.runtimeChapters[req.JobKey]
	if chapters == nil {
		return jobdb.ErrJobNotFound
	}
	if _, exists := chapters[wait.OutputStep]; exists {
		return fmt.Errorf("%w: task output already exists", jobdb.ErrConflict)
	}
	if _, exists := chapters[wait.OutputStep-1]; !exists {
		return fmt.Errorf("%w: task output is not appendable", jobdb.ErrConflict)
	}
	now := r.now()
	previousLeaseID := record.leaseID
	if previousLeaseID != "" && !runtimecore.IsAppendWorker(record.leaseWorkerID) {
		record.crashBudgetRemaining--
	}
	record.leaseID = ksuid.New().String()
	record.leaseWorkerID = "task_completion"
	record.leaseExpiresAt = now.Add(time.Minute)
	record.lastLeaseUpdatedAt = &now
	record.leased = true
	record.status = jobdb.JobStatusActive
	record.payload = mustMarshalWorkerPayload(workerJobPayload{RunPolicy: payloadInfo.RunPolicy})
	record.route = jobdb.Route{JobType: wait.Next}
	r.engine.appendLeaseEventLocked(record, now, jobdb.LeaseAcquisitionTaskCompletion, previousLeaseID, nil)
	chapters[wait.OutputStep] = cloneChapter(chapter)
	r.engine.recordProvenanceLocked(req.JobKey, chapter)
	for name, data := range pendingArtifacts {
		r.engine.runtimeArtifacts[runtimeArtifactKey{jobKey: req.JobKey, ordinal: wait.OutputStep, name: name}] = data
	}
	record.chapters[wait.OutputStep] = &toyChapter{TaskType: chapter.TaskType, CreatedAt: chapter.CreatedAt, Input: td, Output: td, Attempt: 1}
	if sizeFailure != nil {
		now := r.now()
		record.archived = &now
		record.status = jobdb.JobStatusCompleted
		record.completionStatus = "failed_app"
		record.completionDetail = sizeFailure.Error()
		record.err = sizeFailure.AppError()
		record.route = jobdb.Route{JobType: wait.Next}
		record.alternateRoute = nil
		record.payload = mustMarshalWorkerPayload(workerJobPayload{RunPolicy: payloadInfo.RunPolicy})
		record.step = wait.OutputStep
		r.engine.initGoalsLocked()
		if err := (waitstate.Engine{Store: r.engine.goalStoreLocked(), Now: now}).Complete(req.JobKey); err != nil {
			return err
		}
		wake = true
		return sizeFailure
	}
	assignToyArtifactKeys(artifacts, req.JobKey.JobId, wait.OutputStep)

	resumeJobType := wait.Next
	if req.ResumeJobType != "" {
		resumeJobType = req.ResumeJobType
	}
	record.route = jobdb.Route{JobType: resumeJobType}
	record.alternateRoute = nil
	record.payload = mustMarshalWorkerPayload(workerJobPayload{RunPolicy: payloadInfo.RunPolicy})
	record.status = jobdb.JobStatusReady
	record.leased = false
	record.leaseID = ""
	record.step = wait.OutputStep
	record.crashBudgetRemaining = 5
	record.resourceNotBefore = time.Time{}
	record.resourceResume = nil
	wake, wakeRoute = true, record.route
	return nil
}

func extractWorkerTaskWait(payload json.RawMessage) (*workerTaskWait, error) {
	if len(payload) == 0 {
		return nil, nil
	}
	var parsed workerJobPayload
	if err := json.Unmarshal(payload, &parsed); err != nil {
		return nil, err
	}
	return parsed.TaskWait, nil
}

func extractRunPolicyFromMetadata(metadata jobdb.ChapterMetadata) (jobdb.RunPolicy, error) {
	raw, err := runtimecodec.ChapterMetadataToJSON(metadata)
	if err != nil {
		return jobdb.RunPolicy{}, err
	}
	if len(raw) == 0 {
		return jobdb.RunPolicy{}, nil
	}
	var payload struct {
		RunPolicy jobdb.RunPolicy `json:"run_policy"`
	}
	if err := json.Unmarshal(raw, &payload); err != nil {
		return jobdb.RunPolicy{}, err
	}
	return payload.RunPolicy, nil
}

func extractPrerequisitesFromMetadata(metadata jobdb.ChapterMetadata) ([]jobdb.JobPrerequisite, error) {
	raw, err := runtimecodec.ChapterMetadataToJSON(metadata)
	if err != nil {
		return nil, err
	}
	if len(raw) == 0 {
		return nil, nil
	}
	var payload struct {
		Prereqs []jobdb.JobPrerequisite `json:"prereqs"`
	}
	if err := json.Unmarshal(raw, &payload); err != nil {
		return nil, err
	}
	return append([]jobdb.JobPrerequisite(nil), payload.Prereqs...), nil
}

func extractAttemptFromMetadata(metadata jobdb.ChapterMetadata) (int, error) {
	raw, err := runtimecodec.ChapterMetadataToJSON(metadata)
	if err != nil {
		return 0, err
	}
	if len(raw) == 0 {
		return 1, nil
	}
	var payload struct {
		Attempt int `json:"attempt"`
	}
	if err := json.Unmarshal(raw, &payload); err != nil {
		return 0, err
	}
	if payload.Attempt == 0 {
		return 1, nil
	}
	return payload.Attempt, nil
}

func marshalChapterMetadata(v map[string]any) (jobdb.ChapterMetadata, error) {
	raw, err := json.Marshal(v)
	if err != nil {
		return jobdb.ChapterMetadata{}, err
	}
	return runtimecodec.ChapterMetadataFromJSON(raw)
}

func mustMarshalWorkerPayload(v workerJobPayload) json.RawMessage {
	raw, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	return raw
}

func jobdbInputHash(ctx context.Context, data jobdb.TaskData) (string, error) {
	if data == nil {
		return "", nil
	}
	raw, err := data.GetData()
	if err != nil {
		return "", err
	}
	artifacts, err := data.GetArtifacts()
	if err != nil {
		return "", err
	}
	parts := make([]string, 0, len(artifacts))
	for _, art := range artifacts {
		if art == nil {
			continue
		}
		hash, err := art.Sha256(ctx)
		if err != nil {
			return "", err
		}
		parts = append(parts, art.Name()+"|"+hash)
	}
	sort.Strings(parts)
	h := sha256.New()
	_, _ = h.Write(raw)
	for _, part := range parts {
		_, _ = h.Write([]byte(part))
	}
	return fmt.Sprintf("%x", h.Sum(nil)), nil
}

func cloneChapter(chapter jobdb.Chapter) jobdb.Chapter {
	return runtimecodec.CloneChapter(chapter)
}

func cloneJSON(raw json.RawMessage) json.RawMessage {
	if len(raw) == 0 {
		return nil
	}
	out := make([]byte, len(raw))
	copy(out, raw)
	return out
}

func decodeToyJobFailedAppError(payload jobdb.AppErrorPayload) (error, bool) {
	if err, ok := jobdb.DependencyFailureFromAppError(payload); ok {
		return err, true
	}
	if err, ok := jobdb.GoalFailureFromAppError(payload); ok {
		return err, true
	}
	attrs := payload.Attrs
	if len(attrs) == 0 {
		return nil, false
	}
	raw, ok := attrs["_jobdb_job_failed"]
	if !ok {
		return nil, false
	}
	marked, ok := raw.(bool)
	if !ok || !marked {
		return nil, false
	}

	switch kind, _ := attrs["_jobdb_job_failed_kind"].(string); kind {
	case jobdb.TaskErrorKindTimeout:
		return &jobdb.JobFailedError{Cause: &jobdb.TimeoutError{Payload: jobdb.TimeoutPayload{
			Scope:     toyAttrString(attrs, "_jobdb_job_failed_scope"),
			After:     toyAttrDuration(attrs, "_jobdb_job_failed_after"),
			Retryable: toyAttrBool(attrs, "_jobdb_job_failed_retryable"),
			InputRef:  payload.InputRef,
			Component: toyAttrString(attrs, "_jobdb_job_failed_component"),
			Code:      toyAttrString(attrs, "_jobdb_job_failed_code"),
			Message:   payload.Message,
		}}}, true
	case jobdb.TaskErrorKindSystem:
		return &jobdb.JobFailedError{Cause: &jobdb.SystemError{Payload: jobdb.SystemErrorPayload{
			Message:    payload.Message,
			Component:  toyAttrString(attrs, "_jobdb_job_failed_component"),
			Code:       toyAttrString(attrs, "_jobdb_job_failed_code"),
			Retryable:  toyAttrBool(attrs, "_jobdb_job_failed_retryable"),
			InputRef:   payload.InputRef,
			Stacktrace: append([]string(nil), payload.Stacktrace...),
		}}}, true
	default:
		return &jobdb.JobFailedError{Cause: &jobdb.AppError{Payload: jobdb.AppErrorPayload{
			Message:    payload.Message,
			Level:      payload.Level,
			Attrs:      toyStripJobFailedAttrs(attrs),
			InputRef:   payload.InputRef,
			Stacktrace: append([]string(nil), payload.Stacktrace...),
		}}}, true
	}
}

func toyStripJobFailedAttrs(attrs map[string]interface{}) map[string]interface{} {
	if len(attrs) == 0 {
		return nil
	}
	out := make(map[string]interface{}, len(attrs))
	for key, value := range attrs {
		switch key {
		case "_jobdb_job_failed", "_jobdb_job_failed_kind", "_jobdb_job_failed_code", "_jobdb_job_failed_component", "_jobdb_job_failed_retryable", "_jobdb_job_failed_scope", "_jobdb_job_failed_after":
			continue
		default:
			out[key] = value
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func toyAttrString(attrs map[string]interface{}, key string) string {
	value, _ := attrs[key].(string)
	return value
}

func toyAttrBool(attrs map[string]interface{}, key string) bool {
	value, _ := attrs[key].(bool)
	return value
}

func toyAttrDuration(attrs map[string]interface{}, key string) jobdb.Duration {
	value, _ := attrs[key].(string)
	if value == "" {
		return 0
	}
	d, err := time.ParseDuration(value)
	if err != nil {
		return 0
	}
	return jobdb.Duration(d)
}

func toyExecutionState(raw []byte) jobdb.ExecutionState {
	var p workerJobPayload
	_ = json.Unmarshal(raw, &p)
	state := jobdb.ExecutionState{RunPolicy: p.RunPolicy}
	if t := p.TaskWait; t != nil {
		state.TaskWait = &jobdb.TaskWait{InputOrdinal: t.InputStep, OutputOrdinal: t.OutputStep, InputHash: t.InputHash, ResumeJobType: t.Next}
	}
	return state
}

func (l *runtimeLease) LeaseWorkerID() string { return l.workerID }

// Deadline recovery remains available after a terminal handler crashes.
func (record *jobRecord) resourceDeadlineDue(now time.Time) bool {
	return record.resourceResume != nil && record.alternateRoute != nil && record.alternateRoute.TaskType == "" && !record.alternateAt.IsZero() && !now.Before(record.alternateAt)
}

// Eligibility must not change completion authority. Commit the alternate route
// only when a matching worker actually acquires the pending execution.
func effectiveRoute(record *jobRecord, now time.Time) jobdb.Route {
	if record.alternateRoute != nil && !now.Before(record.alternateAt) {
		return *record.alternateRoute
	}
	return record.route
}

func (r *Runtime) ChapterApplicationPayloadLimit() int64 {
	return r.engine.maxChapterApplicationPayloadBytes
}

func (r *Runtime) completePayloadFailure(ctx context.Context, key jobdb.JobKey, leaseID, workerID string, req jobdb.CompleteExecutionRequest) (retErr error) {
	if len(req.ArtifactUploads) > 0 || req.ClientPayloadUpdate != nil {
		return fmt.Errorf("payload failure cannot carry uploads or client updates")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	defer r.engine.hintOnSuccess(&retErr, key.TenantId, jobdb.Route{})
	r.engine.mu.Lock()
	defer r.engine.mu.Unlock()
	record := r.engine.jobRecords[key]
	if record == nil {
		return jobdb.ErrJobNotFound
	}
	record.mu.Lock()
	defer record.mu.Unlock()
	now := r.now()
	if leaseID == "" || record.leaseID != leaseID || record.leaseWorkerID != workerID || !record.leased || !record.leaseExpiresAt.After(now) || record.cancelled || record.archived != nil {
		return jobdb.ErrExecutionLeaseLost
	}
	chapters := r.engine.runtimeChapters[key]
	ch := *req.Chapter
	if ch.Ordinal != int64(len(chapters)) {
		return jobdb.ErrConflict
	}
	chapters[ch.Ordinal] = cloneChapter(ch)
	r.engine.recordProvenanceLocked(key, ch)
	failure := ch.Body.(jobdb.JobAttemptOutcomeChapter).Outcome.(jobdb.AppErrorOutcome).Error
	record.err = &jobdb.AppError{Payload: failure}
	raw, _ := json.Marshal(failure)
	record.result = &jobdb.EnvelopedTaskData{SimpleTaskData: jobdb.SimpleTaskData{Data: raw}, Kind: "AppError"}

	record.archived = &now
	record.status = jobdb.JobStatusCompleted
	record.completionStatus = "failed_app"
	record.completionDetail = req.Detail
	record.leased = false
	record.leaseID = ""
	record.alternateRoute = nil
	var payload workerJobPayload
	_ = json.Unmarshal(record.payload, &payload)
	payload.TaskWait = nil
	record.payload = mustMarshalWorkerPayload(payload)
	r.engine.initGoalsLocked()
	return (waitstate.Engine{Store: r.engine.goalStoreLocked(), Now: now}).Complete(key)
}

func (r *Runtime) requirePublishedJob(ctx context.Context, key jobdb.JobKey) error {
	rec := r.engine.getJobRecord(key)
	if rec == nil {
		return jobdb.ErrJobNotFound
	}
	return nil
}
