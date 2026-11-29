package sqlite

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"reflect"
	"sort"
	"strings"
	"time"

	"github.com/colony-2/jobdb/pkg/internal/runtimecodec"
	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/clientpayload"
	chapterartifact "github.com/colony-2/jobdb/pkg/jobdb/internal/chapterstore/artifact"
	"github.com/colony-2/jobdb/pkg/jobdb/internal/chapterstore/core"
	"github.com/colony-2/jobdb/pkg/jobdb/internal/chapterstore/pagination"
	sqliterowstore "github.com/colony-2/jobdb/pkg/jobdb/internal/chapterstore/sqlite"
	"github.com/colony-2/jobdb/pkg/jobdb/internal/chapterstore/storage"
	"github.com/colony-2/jobdb/pkg/jobdb/internal/chapterstore/story"
	"github.com/colony-2/jobdb/pkg/jobdb/internal/goalstate"
	"github.com/colony-2/jobdb/pkg/jobdb/internal/jobmetadata"
	"github.com/colony-2/jobdb/pkg/jobdb/internal/leaseauth"
	"github.com/colony-2/jobdb/pkg/jobdb/jobid"
	runtimecore "github.com/colony-2/jobdb/pkg/jobdb/runtime/core"
	"github.com/google/uuid"
	"github.com/segmentio/ksuid"
)

func (r *Runtime) SubmitJob(ctx context.Context, req jobdb.SubmitJobRequest) (jobdb.JobHandle, error) {
	return r.submitJobWithParent(ctx, req, "")
}

func (r *Runtime) submitJobWithParent(ctx context.Context, req jobdb.SubmitJobRequest, parentJobID string) (handle jobdb.JobHandle, retErr error) {
	var normalizeErr error
	req.Job, normalizeErr = goalstate.CanonicalSelectedJob(req.Job)
	if normalizeErr != nil {
		return jobdb.JobHandle{}, normalizeErr
	}
	if err := jobdb.ValidateIdentifier(req.Job.JobType); err != nil {
		return jobdb.JobHandle{}, err
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := r.validate(); err != nil {
		return jobdb.JobHandle{}, err
	}
	if err := runtimecore.ValidateSubmissionApplicationPayload(ctx, req.Job, r.ChapterApplicationPayloadLimit()); err != nil {
		return jobdb.JobHandle{}, err
	}
	if err := validateSubmissionAvailability(req.Job.AvailableAt); err != nil {
		return jobdb.JobHandle{}, err
	}
	if req.Job.AvailableAt != nil {
		available := req.Job.AvailableAt.UTC()
		req.Job.AvailableAt = &available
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
	store := handoffStore{r}
	if err = goalstate.CheckHandoff(ctx, store, prep, req.Job.Supersede); err != nil {
		return jobdb.JobHandle{}, err
	}
	reserved, err := r.PrepareJob(ctx, prep)
	err = submissionStorageError(err, "prepare_job", prep.Key, nil)
	if err != nil {
		return jobdb.JobHandle{}, err
	}
	defer func() {
		if retErr != nil {
			if cleanupErr := r.DiscardJobPreparation(context.WithoutCancel(ctx), reserved.Key); cleanupErr != nil {
				retErr = errors.Join(retErr, submissionStorageError(cleanupErr, "discard_job_preparation", reserved.Key, nil))
			}
		}
	}()
	req.Job.JobID = reserved.Key.JobId
	if req.Job.Supersede != "" {
		defer func() { handle, retErr = goalstate.FinishHandoff(ctx, store, prep, reserved.Published, handle, retErr) }()
	}
	if reserved.Published {
		return reserved.AcceptedHandle(req.Job.GoalID != "")
	}
	jobID := req.Job.JobID
	if jobID == "" {
		jobID = jobid.New()
	}
	jobKey := jobdb.JobKey{TenantId: req.Job.TenantId, JobId: jobID}
	if err := jobKey.Validate(); err != nil {
		return jobdb.JobHandle{}, err
	}
	initial, _, err := clientpayload.Initial(req.Job.ClientPayloadUpdate)
	if err != nil {
		return jobdb.JobHandle{}, err
	}
	initialDigest, err := clientpayload.Digest(initial)
	if err != nil {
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
	sctx := chapterContext(ctx)
	prereqs, waitFor, err := normalizePrerequisites(jobKey, req.Job.Prerequisites)
	if err != nil {
		return jobdb.JobHandle{}, err
	}
	taskData := jobdb.TaskData(req.Job.Data)
	inputHash, err := computeInputHash(ctx, taskData)
	if err != nil {
		return jobdb.JobHandle{}, err
	}
	jobPolicy := normalizeRunPolicy(req.Job.RunPolicy)
	initialChapter, err := taskDataToChapter(taskData, 0, req.Job.JobType, r.requestWorkerID(req.WorkerID), chapterTypeJobStart, payloadKindApp, inputHash, r.now(), chapterMetadata{
		InitialPayloadDigest: initialDigest,
		Attempt:              1,
		RunPolicy:            &jobPolicy,
		Metadata:             metadataForStartChapter(req.Job.Metadata),
		Prerequisites:        prereqs,
	})
	if err != nil {
		return jobdb.JobHandle{}, err
	}
	initialStoredChapter, err := chapterFromStoryChapter(initialChapter)
	if err != nil {
		return jobdb.JobHandle{}, err
	}
	if err := runtimecore.ValidateFirstChapter(ctx, r, jobdb.JobSchemaKey{TenantId: jobKey.TenantId, SchemaHash: schemaHash}, initialStoredChapter); err != nil {
		return jobdb.JobHandle{}, err
	}
	if _, err := r.chapterStore.CreateStory(sctx, storyKeyForJob(jobKey), story.CreateOptions{RequestID: uuid.New().String(), InitialChapter: initialChapter}); err != nil {
		if req.Job.JobID != "" && errors.Is(err, core.ErrConflict) {
			if req.Job.GoalID != "" {
				// Story identity and chapter zero are separate writes. An
				// identical reserved submit may finish the staged first chapter
				// if its peer was interrupted between them. Append is atomic;
				// an existing chapter is compared by reconciliation below.
				if appendErr := r.chapterStore.SaveChapter(sctx, storyKeyForJob(jobKey), initialChapter); appendErr != nil && !errors.Is(appendErr, core.ErrConflict) {
					return jobdb.JobHandle{}, submissionStorageError(appendErr, "create_job", jobKey, nil)
				}
			}
			if handle, handled, reconcileErr := r.reconcileExistingSubmitJob(ctx, req, jobKey, inputHash, prereqs, waitFor, jobPolicy, schemaHash, parentJobID); handled || reconcileErr != nil {
				return handle, reconcileErr
			}
		}
		return jobdb.JobHandle{}, submissionStorageError(err, "create_job", jobKey, nil)
	}
	if artifacts, _ := taskData.GetArtifacts(); len(artifacts) > 0 {
		assignArtifactKeys(artifacts, jobKey.JobId, 0)
		cleanupArtifacts(artifacts, r.logger)
	}
	if err := r.ensureSubmittedJobRecord(ctx, jobKey, req.Job.JobType, storedMetadata, waitFor, jobPayload{RunPolicy: jobPolicy}, req.WorkerID, req.Job.AvailableAt, req.Job.ClientPayloadUpdate); err != nil {
		return jobdb.JobHandle{}, submissionStorageError(err, "publish_job", jobKey, nil)
	}
	if req.Job.GoalID != "" {
		published, err := r.PrepareJob(ctx, prep)
		err = submissionStorageError(err, "publish_job", jobKey, nil)
		if err != nil {
			return jobdb.JobHandle{}, err
		}
		return published.AcceptedHandle(true)
	}
	return r.goalHandle(ctx, jobKey)
}

func (r *Runtime) SubmitRestartJob(ctx context.Context, req jobdb.SubmitRestartJobRequest) (jobdb.JobHandle, error) {
	return r.submitRestartJobWithParent(ctx, req, "")
}

func (r *Runtime) submitRestartJobWithParent(ctx context.Context, req jobdb.SubmitRestartJobRequest, parentJobID string) (handle jobdb.JobHandle, retErr error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := r.validate(); err != nil {
		return jobdb.JobHandle{}, err
	}
	if err := clientpayload.ValidateUpdate(req.Job.ClientPayloadUpdate, true); err != nil {
		return jobdb.JobHandle{}, err
	}
	if err := runtimecore.ValidateRestartApplicationPayload(ctx, req.Job, r.ChapterApplicationPayloadLimit()); err != nil {
		return jobdb.JobHandle{}, err
	}
	if projectErr := jobdb.RequireProjectWrite(ctx, r.projects, req.Job.PriorJobKey.TenantId); projectErr != nil {
		var projectZero0 jobdb.JobHandle
		return projectZero0, projectErr
	}

	prep, err := goalstate.RestartPreparation(ctx, req, parentJobID)
	if err != nil {
		return jobdb.JobHandle{}, err
	}
	parentJobID = prep.ParentJobID
	store := handoffStore{r}
	if err = goalstate.CheckHandoff(ctx, store, prep, req.Job.Supersede); err != nil {
		return jobdb.JobHandle{}, err
	}
	reserved, err := r.PrepareJob(ctx, prep)
	err = submissionStorageError(err, "prepare_job", prep.Key, nil)
	if err != nil {
		return jobdb.JobHandle{}, err
	}
	defer func() {
		if retErr != nil {
			if cleanupErr := r.DiscardJobPreparation(context.WithoutCancel(ctx), reserved.Key); cleanupErr != nil {
				retErr = errors.Join(retErr, submissionStorageError(cleanupErr, "discard_job_preparation", reserved.Key, nil))
			}
		}
	}()
	req.Job.JobID = reserved.Key.JobId
	if req.Job.Supersede != "" {
		defer func() { handle, retErr = goalstate.FinishHandoff(ctx, store, prep, reserved.Published, handle, retErr) }()
	}
	if reserved.Published {
		return reserved.Target.Handle(reserved.Key, reserved.GoalID), nil
	}
	job, executionRestart, err := runtimecore.ResolveExecutionRestart(ctx, r, req.Job)
	if err != nil {
		return jobdb.JobHandle{}, err
	}
	req.Job = job
	if job.LastStepToKeep < 0 {
		return jobdb.JobHandle{}, fmt.Errorf("LastStepToKeep must be >= 0 for restart")
	}
	jobKey := jobdb.JobKey{TenantId: job.PriorJobKey.TenantId, JobId: job.JobID}
	if jobKey.JobId == "" {
		jobKey.JobId = jobid.New()
	}
	if err := jobKey.Validate(); err != nil {
		return jobdb.JobHandle{}, err
	}
	schemaHash, err := runtimecore.ResolveActiveSchemaForNewJob(ctx, r, job.PriorJobKey.TenantId, job.Schema)
	if err != nil {
		return jobdb.JobHandle{}, err
	}
	prior, err := r.loadJobRow(ctx, job.PriorJobKey)
	err = submissionStorageError(err, "get_restart_source", job.PriorJobKey, nil)
	if err != nil {
		return jobdb.JobHandle{}, fmt.Errorf("load source job metadata: %w", err)
	}
	if prior.recordKind.IsTerminalRecord() {
		return jobdb.JobHandle{}, jobdb.ErrJobRecordOperationUnsupported
	}
	storedMetadata, err := jobdb.BuildJobMetadataEnvelope(jobdb.AppMetadataFromStoredMetadata(prior.metadata), jobdb.RuntimeJobMetadata{SchemaHash: schemaHash, ParentJobID: parentJobID})
	if err != nil {
		return jobdb.JobHandle{}, err
	}
	sctx := chapterContext(ctx)
	prereqs, waitFor, err := normalizePrerequisites(jobKey, job.Prerequisites)
	if err != nil {
		return jobdb.JobHandle{}, err
	}
	sourceJob := storyKeyForJob(job.PriorJobKey)
	targetJob := storyKeyForJob(jobKey)

	chap0, err := r.chapterStore.Chapter(sctx, sourceJob, 0)
	zero := int64(0)
	err = submissionStorageError(err, "get_restart_chapter", job.PriorJobKey, &zero)
	if err != nil {
		return jobdb.JobHandle{}, fmt.Errorf("load source initial chapter: %w", err)
	}
	env0, err := decodeChapterEnvelope(chap0.Body())
	err = jobdb.ClassifyExecutionInfrastructure(err, jobdb.ExecutionInfrastructureDurableDecode, "decode_restart_source", &job.PriorJobKey, &zero)
	if err != nil {
		return jobdb.JobHandle{}, fmt.Errorf("decode source initial chapter: %w", err)
	}
	jobType := env0.Meta.TaskType
	jobPolicy := jobdb.RunPolicy{}
	if env0.Meta.RunPolicy != nil {
		jobPolicy = normalizeRunPolicy(*env0.Meta.RunPolicy)
	}

	nextOrdinal := job.LastStepToKeep + 1
	nextChap, err := r.chapterStore.Chapter(sctx, sourceJob, nextOrdinal)
	err = submissionStorageError(err, "get_restart_chapter", job.PriorJobKey, &nextOrdinal)
	if err != nil {
		if executionRestart != nil || !errors.Is(err, storage.ErrChapterNotFound) {
			return jobdb.JobHandle{}, fmt.Errorf("LastStepToKeep %d invalid: no chapter at ordinal %d: %w", job.LastStepToKeep, nextOrdinal, err)
		}
		source, err := r.chapterStore.Story(sctx, sourceJob)
		err = submissionStorageError(err, "get_restart_source", job.PriorJobKey, nil)
		if err != nil {
			return jobdb.JobHandle{}, err
		}
		prefixOnly := source.ChapterCount() == job.LastStepToKeep+1
		if prefixOnly && source.ChapterCount() > 1 {
			last, e := r.chapterStore.Chapter(sctx, sourceJob, source.ChapterCount()-1)
			if e != nil {
				return jobdb.JobHandle{}, submissionStorageError(e, "get_restart_chapter", job.PriorJobKey, nil)
			}
			env, e := decodeChapterEnvelope(last.Body())
			e = jobdb.ClassifyExecutionInfrastructure(e, jobdb.ExecutionInfrastructureDurableDecode, "decode_restart_source", &job.PriorJobKey, nil)
			if e != nil {
				return jobdb.JobHandle{}, e
			}
			prefixOnly = env.ChapterType == runtimecodec.ChapterTypeAdditionalInput
		}
		if !prefixOnly || env0.ChapterType != chapterTypeJobStart || jobType == "" {
			return jobdb.JobHandle{}, fmt.Errorf("source is not a submission-only history")
		}
	} else {
		nextEnv, err := decodeChapterEnvelope(nextChap.Body())
		err = jobdb.ClassifyExecutionInfrastructure(err, jobdb.ExecutionInfrastructureDurableDecode, "decode_restart_source", &job.PriorJobKey, &nextOrdinal)
		if err != nil {
			return jobdb.JobHandle{}, fmt.Errorf("decode source chapter %d: %w", nextOrdinal, err)
		}
		nextAttempt := nextEnv.Meta.Attempt
		if nextAttempt == 0 {
			nextAttempt = 1
		}
		if executionRestart == nil && nextAttempt > 1 {
			return jobdb.JobHandle{}, fmt.Errorf("LastStepToKeep %d cuts into retry chain: next ordinal %d is attempt %d of %s", job.LastStepToKeep, nextOrdinal, nextAttempt, nextEnv.Meta.TaskType)
		}
	}

	extra, err := buildRestartExtraExpectation(ctx, job, prereqs)
	if err != nil {
		return jobdb.JobHandle{}, err
	}
	createOptions := story.CreateOptions{RequestID: ksuid.New().String()}
	if executionRestart != nil {
		createOptions, err = taskDataToCreateOptions(jobdb.NewTaskDataOrPanic(executionRestart), nextOrdinal, "__execution__", r.requestWorkerID(req.WorkerID), "Execution", payloadKindApp, "execution-restart", r.now(), chapterMetadata{})
		if err != nil {
			return jobdb.JobHandle{}, err
		}
	}
	if job.ExtraTaskOutput != nil {
		hashInput := job.ExtraTaskInput
		if hashInput == nil {
			hashInput = jobdb.NewTaskDataOrPanic(map[string]any{})
		}
		inputHash, err := computeInputHash(ctx, hashInput)
		if err != nil {
			return jobdb.JobHandle{}, err
		}
		inputRef := &jobdb.InputReference{Ordinal: job.LastStepToKeep, Hash: inputHash}
		createOptions, err = taskDataToCreateOptions(job.ExtraTaskOutput, job.LastStepToKeep+1, restartExtraTaskType, r.requestWorkerID(req.WorkerID), chapterTypeRestartExtra, payloadKindApp, inputHash, r.now(), chapterMetadata{
			Attempt:       1,
			InputRef:      inputRef,
			Prerequisites: prereqs,
		})
		if err != nil {
			return jobdb.JobHandle{}, err
		}
	}
	// Retained history is linked unchanged, not written under the new schema or
	// payload limit. Validate only the chapter appended by this restart.
	if createOptions.InitialChapter != nil {
		storedChapter, err := chapterFromStoryChapter(createOptions.InitialChapter)
		if err != nil {
			return jobdb.JobHandle{}, err
		}
		if err := runtimecore.ValidateOrdinaryChapter(ctx, r, jobdb.JobSchemaKey{TenantId: jobKey.TenantId, SchemaHash: schemaHash}, storedChapter); err != nil {
			return jobdb.JobHandle{}, err
		}
	}

	// Publish the linked history and scheduler/goal facts in one transaction.
	// A failed append or publication must not leave a destination story behind.
	staged, err := r.chapterStore.StageClone(sctx, sourceJob, story.CloneOptions{
		DestinationKey: targetJob,
		LastOrdinal:    job.LastStepToKeep,
		CreateOptions:  createOptions,
	})
	err = submissionStorageError(err, "clone_restart", jobKey, nil)
	if err != nil {
		return jobdb.JobHandle{}, err
	}
	var cloneConflict bool
	err = r.withTx(ctx, func(tx *sql.Tx) error {
		if err := staged.Publish(sctx, sqliterowstore.InTransaction(tx)); err != nil {
			cloneConflict = errors.Is(err, core.ErrConflict)
			return err
		}
		return r.insertJobRecordTx(ctx, tx, jobKey, jobType, storedMetadata, waitFor, jobPayload{RunPolicy: jobPolicy}, req.WorkerID, nil, req.Job.ClientPayloadUpdate)
	})
	if err != nil {
		if cleanupErr := staged.Discard(); cleanupErr != nil {
			return jobdb.JobHandle{}, errors.Join(
				submissionStorageError(err, "publish_restart", jobKey, nil),
				submissionStorageError(fmt.Errorf("discard restart blobs: %w", cleanupErr), "discard_restart", jobKey, nil))
		}
		if job.JobID != "" && cloneConflict {
			if handle, handled, reconcileErr := r.reconcileExistingRestartJob(ctx, req, jobKey, prereqs, waitFor, jobType, jobPolicy, extra, storedMetadata); handled || reconcileErr != nil {
				return handle, reconcileErr
			}
		}
		return jobdb.JobHandle{}, submissionStorageError(err, "publish_restart", jobKey, nil)
	}
	if job.ExtraTaskOutput != nil {
		if artifacts, _ := job.ExtraTaskOutput.GetArtifacts(); len(artifacts) > 0 {
			assignArtifactKeys(artifacts, jobKey.JobId, job.LastStepToKeep+1)
			cleanupArtifacts(artifacts, r.logger)
		}
	}
	return r.goalHandle(ctx, jobKey)
}

func (r *Runtime) CancelJob(ctx context.Context, req jobdb.CancelJobRequest) error {
	if projectErr := jobdb.RequireProjectWrite(ctx, r.projects, req.JobKey.TenantId); projectErr != nil {
		return projectErr
	}

	if ctx == nil {
		ctx = context.Background()
	}
	if err := r.validate(); err != nil {
		return err
	}
	if req.Superseded != "" {
		if err := goalstate.AuthorizeLinkedCancellation(ctx, req, (handoffStore{r}).VisibleJob); err != nil {
			return err
		}
	}
	return r.withTx(ctx, func(tx *sql.Tx) error {
		_, err := r.cancelJobTx(ctx, tx, req)
		return err
	})
}

func (r *Runtime) cancelJobTx(ctx context.Context, tx *sql.Tx, req jobdb.CancelJobRequest) (jobdb.SupersedeStatus, error) {
	if req.Superseded != "" {
		if err := visibleJob(ctx, tx, req.JobKey); err != nil {
			return "", err
		}
		replacement := jobdb.JobKey{TenantId: req.JobKey.TenantId, JobId: req.Superseded}
		if err := visibleJob(ctx, tx, replacement); err != nil {
			return "", err
		}
	}
	now := r.now()
	result, err := tx.ExecContext(ctx, `
UPDATE jobdb_jobs
SET cancel_requested = 1,
	archived_at_ns = COALESCE(archived_at_ns, ?),
	completion_status = COALESCE(completion_status, 'cancelled'),
	completion_detail = ?,
	lease_id = NULL,
	lease_worker_id = NULL,
	lease_expires_at_ns = NULL,
	updated_at_ns = ?
WHERE tenant_id = ? AND job_id = ? AND archived_at_ns IS NULL`,
		timeToNS(now), req.Reason, timeToNS(now), req.JobKey.TenantId, req.JobKey.JobId)
	if err != nil {
		return "", err
	}
	count, err := result.RowsAffected()
	if err != nil {
		return "", err
	}
	if count == 0 {
		if req.Superseded == "" {
			_, err := r.loadJobRowTx(ctx, tx, req.JobKey)
			return jobdb.SupersedeAlreadyFinished, err
		}
		var linked string
		err = tx.QueryRowContext(ctx, `SELECT replacement_id FROM jobdb_superseded WHERE tenant_id=? AND job_id=?`, req.JobKey.TenantId, req.JobKey.JobId).Scan(&linked)
		if err == nil && linked == req.Superseded {
			return jobdb.SupersedeCancelled, nil
		}
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return "", err
		}
		return jobdb.SupersedeAlreadyFinished, nil
	}
	if req.Superseded != "" {
		if _, err = tx.ExecContext(ctx, `INSERT INTO jobdb_superseded(tenant_id,job_id,replacement_id) VALUES(?,?,?)`, req.JobKey.TenantId, req.JobKey.JobId, req.Superseded); err != nil {
			return "", err
		}
	}
	return jobdb.SupersedeCancelled, goalEngine(ctx, tx).Complete(req.JobKey)
}

func (r *Runtime) PollWork(ctx context.Context, req jobdb.PollWorkRequest) ([]jobdb.ExecutionLease, error) {
	for _, route := range req.Routes {
		if err := route.Validate(); err != nil {
			return nil, err
		}
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := r.validate(); err != nil {
		return nil, err
	}
	if req.LeaseDuration < 0 {
		return nil, fmt.Errorf("lease duration must be >= 0")
	}
	if req.TenantId == "" {
		return nil, fmt.Errorf("tenant_id is required for PollWork")
	}
	if len(req.Routes) == 0 {
		return nil, nil
	}
	if projectErr := jobdb.RequireProjectWrite(ctx, r.projects, req.TenantId); projectErr != nil {
		var projectZero0 []jobdb.ExecutionLease
		return projectZero0, projectErr
	}

	for {
		leases, err := r.pollOnce(ctx, req)
		if err != nil || len(leases) > 0 || req.LongPollUntil == nil || !time.Now().Before(*req.LongPollUntil) {
			return leases, err
		}
		timer := time.NewTimer(50 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, ctx.Err()
		case <-timer.C:
		}
	}
}

func (r *Runtime) pollOnce(ctx context.Context, req jobdb.PollWorkRequest) ([]jobdb.ExecutionLease, error) {
	metadataPredicates, err := normalizeMetadataPredicates(req.MetadataEquals)
	if err != nil {
		return nil, err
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
	if len(capSet) == 0 {
		return nil, nil
	}
	var out []jobdb.ExecutionLease
	for len(out) < limit {
		lease, err := r.acquireOneLease(ctx, req, capSet, metadataPredicates)
		if err != nil {
			return nil, err
		}
		if lease == nil {
			break
		}
		out = append(out, lease)
	}
	return out, nil
}

func (r *Runtime) acquireOneLease(ctx context.Context, req jobdb.PollWorkRequest, capSet map[jobdb.Route]struct{}, metadataPredicates []normalizedMetadataPredicate) (*executionLease, error) {
	var lease *executionLease
	err := r.withTx(ctx, func(tx *sql.Tx) error {
		state, err := loadCells(ctx, tx, req.TenantId)
		if err != nil {
			return err
		}
		allowed, err := state.Select(ctx, req.TenantId, req.CellNames, "jobs.acquire")
		if err != nil {
			return err
		}
		rows, err := tx.QueryContext(ctx, `SELECT `+jobColumns+` FROM jobdb_jobs WHERE archived_at_ns IS NULL ORDER BY created_at_ns ASC, job_id ASC`)
		if err != nil {
			return err
		}
		candidates := make([]jobRow, 0)
		for rows.Next() {
			row, err := scanJobRow(rows)
			if err != nil {
				_ = rows.Close()
				return err
			}
			candidates = append(candidates, row)
		}
		if err := rows.Close(); err != nil {
			return err
		}
		if err := rows.Err(); err != nil {
			return err
		}

		now := r.now()
		workerID := r.requestWorkerID(req.WorkerID)
		for _, row := range candidates {
			if row.tenantID != req.TenantId || !allowed[row.cell.CellID] || state.Cells[row.cell.CellID].State != jobdb.CellActive {
				continue
			}
			if row.cancelRequested {
				continue
			}
			need, altFired := effectiveNextRoute(row, now)
			if _, ok := capSet[need]; !ok {
				continue
			}
			status, err := statusFromRow(ctx, tx, row, now)
			if err != nil {
				return err
			}
			if status != jobdb.JobStatusReady {
				continue
			}
			if len(metadataPredicates) > 0 {
				match, err := metadataMatches(row.metadata, metadataPredicates)
				if err != nil {
					return err
				}
				if !match {
					continue
				}
			}
			leaseID := ksuid.New().String()
			expires := now.Add(leaseDurationOrDefault(req.LeaseDuration))
			nextRoute := row.nextRoute
			altJob, altTask := any(nil), any(nil)
			altAt := any(nil)
			if altFired {
				nextRoute = need
			}
			if !altFired || len(row.resourceResume) > 0 {
				if row.alternateRoute != nil {
					altJob, altTask = row.alternateRoute.JobType, row.alternateRoute.TaskType
				}
				if row.alternateAtNS.Valid {
					altAt = row.alternateAtNS.Int64
				}
			}
			result, err := tx.ExecContext(ctx, `
UPDATE jobdb_jobs
SET crash_budget_remaining = CASE WHEN substr(lease_worker_id,1,13) = 'jobdb-append-' THEN crash_budget_remaining WHEN lease_id IS NOT NULL AND crash_budget_remaining > 0 THEN crash_budget_remaining - 1 ELSE crash_budget_remaining END,
	route_job_type = ?, route_task_type = ?, lease_id = ?, lease_worker_id = ?, lease_expires_at_ns = ?, last_lease_updated_at_ns = ?,
	alternate_job_type = ?, alternate_task_type = ?, alternate_at_ns = ?, updated_at_ns = ?
WHERE tenant_id = ? AND job_id = ?`,
				nextRoute.JobType, nextRoute.TaskType, leaseID, workerID, timeToNS(expires), now.UnixNano(), altJob, altTask, altAt, timeToNS(now), row.tenantID, row.jobID)
			if err != nil {
				return err
			}
			n, _ := result.RowsAffected()
			if n == 0 {
				continue
			}
			if err := r.insertLeaseEvent(ctx, tx, row, now, jobdb.LeaseAcquisitionPoll, nil); err != nil {
				return err
			}
			state := rowExecutionState(row)
			b := acquiredBudget(row)
			state.CrashBudgetRemaining = &b
			lease = &executionLease{state: state, cell: row.cell,
				goalID:   row.goalID,
				runtime:  r,
				jobKey:   jobdb.JobKey{TenantId: row.tenantID, JobId: row.jobID},
				leaseID:  leaseID,
				workerID: workerID,
				route:    nextRoute,
				payload:  cloneBytes(row.payload), clientPayload: cloneJSON(row.clientPayload), clientPayloadRevision: row.clientPayloadRevision,
				duration:   leaseDurationOrDefault(req.LeaseDuration),
				expiresAt:  expires,
				schemaHash: jobmetadata.SchemaHashFromStoredMetadata(row.metadata),
			}
			break
		}
		return nil
	})
	return lease, err
}

func (r *Runtime) GetJobLease(ctx context.Context, req jobdb.GetJobLeaseRequest) (jobdb.ExecutionLease, error) {
	for _, route := range req.Routes {
		if err := route.Validate(); err != nil {
			return nil, err
		}
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := r.validate(); err != nil {
		return nil, err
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
		return nil, projectErr
	}
	var lease *executionLease
	err := r.withTx(ctx, func(tx *sql.Tx) error {
		row, err := r.loadJobRowTx(ctx, tx, req.JobKey)
		if errors.Is(err, jobdb.ErrJobNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		if e := jobdb.AuthorizeCell(ctx, req.JobKey.TenantId, row.cell.CellID, "jobs.acquire"); e != nil {
			return e
		}
		now := r.now()
		status, err := statusFromRow(ctx, tx, row, now)
		if err != nil {
			return err
		}
		if status != jobdb.JobStatusReady {
			return nil
		}
		need, altFired := effectiveNextRoute(row, now)
		if _, ok := capSet[need]; !ok {
			return nil
		}
		leaseID := ksuid.New().String()
		workerID := r.requestWorkerID(req.WorkerID)
		expires := now.Add(leaseDurationOrDefault(req.LeaseDuration))
		nextRoute := row.nextRoute
		altJob, altTask := any(nil), any(nil)
		altAt := any(nil)
		if altFired {
			nextRoute = need
		}
		if !altFired || len(row.resourceResume) > 0 {
			if row.alternateRoute != nil {
				altJob, altTask = row.alternateRoute.JobType, row.alternateRoute.TaskType
			}
			if row.alternateAtNS.Valid {
				altAt = row.alternateAtNS.Int64
			}
		}
		_, err = tx.ExecContext(ctx, `
UPDATE jobdb_jobs
SET crash_budget_remaining = CASE WHEN substr(lease_worker_id,1,13) = 'jobdb-append-' THEN crash_budget_remaining WHEN lease_id IS NOT NULL AND crash_budget_remaining > 0 THEN crash_budget_remaining - 1 ELSE crash_budget_remaining END,
	route_job_type = ?, route_task_type = ?, lease_id = ?, lease_worker_id = ?, lease_expires_at_ns = ?, last_lease_updated_at_ns = ?,
	alternate_job_type = ?, alternate_task_type = ?, alternate_at_ns = ?, updated_at_ns = ?
WHERE tenant_id = ? AND job_id = ?`,
			nextRoute.JobType, nextRoute.TaskType, leaseID, workerID, timeToNS(expires), now.UnixNano(), altJob, altTask, altAt, timeToNS(now), row.tenantID, row.jobID)
		if err != nil {
			return err
		}
		if err := r.insertLeaseEvent(ctx, tx, row, now, jobdb.LeaseAcquisitionTargeted, nil); err != nil {
			return err
		}
		state := rowExecutionState(row)
		b := acquiredBudget(row)
		state.CrashBudgetRemaining = &b
		lease = &executionLease{state: state, cell: row.cell,
			goalID:   row.goalID,
			runtime:  r,
			jobKey:   req.JobKey,
			leaseID:  leaseID,
			workerID: workerID,
			route:    nextRoute,
			payload:  cloneBytes(row.payload), clientPayload: cloneJSON(row.clientPayload), clientPayloadRevision: row.clientPayloadRevision,
			duration:   leaseDurationOrDefault(req.LeaseDuration),
			expiresAt:  expires,
			schemaHash: jobmetadata.SchemaHashFromStoredMetadata(row.metadata),
		}
		return nil
	})
	if err != nil || lease == nil {
		return nil, err
	}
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

func (r *Runtime) GetJob(ctx context.Context, jobKey jobdb.JobKey) (jobdb.JobInfo, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := r.validate(); err != nil {
		return jobdb.JobInfo{}, err
	}
	row, err := r.loadJobRow(ctx, jobKey)
	if err != nil {
		return jobdb.JobInfo{}, err
	}

	status, err := statusFromRow(ctx, r.db, row, r.now())
	if err != nil {
		return jobdb.JobInfo{}, err
	}
	blocking, err := blockingWait(ctx, r.db, row, r.now())
	if err != nil {
		return jobdb.JobInfo{}, err
	}
	waitFor, err := decodeWaitFor(row.waitForRaw)
	if err != nil {
		return jobdb.JobInfo{}, err
	}
	var currentCellName string
	if err = r.db.QueryRowContext(ctx, "SELECT name FROM jobdb_cells WHERE tenant_id=? AND cell_id=?", jobKey.TenantId, row.cell.CellID).Scan(&currentCellName); err != nil {
		return jobdb.JobInfo{}, err
	}
	job := jobdb.JobInfo{AppendKey: row.appendKey.String, Cell: currentCellName, CellID: row.cell.CellID, CellRepo: row.cell.CellRepo, NextRoute: jobdb.CloneRoute(&row.nextRoute), WaitFor: waitFor, CompletionStatus: row.completionStatus.String, CompletionDetail: row.completionDetail.String, BlockingWait: blocking,
		GoalID: row.goalID, OtherGoalIDs: nil, RecordKind: row.recordKind, TerminalFailure: jobdb.CloneGoalFailure(row.terminalFailure),
		ClientPayload: cloneJSON(row.clientPayload), ClientPayloadRevision: row.clientPayloadRevision, ExecutionState: rowExecutionState(row),
		Status:     status,
		Data:       &jobInfoTaskData{err: jobdb.ErrJobNotComplete},
		SchemaHash: jobmetadata.SchemaHashFromStoredMetadata(row.metadata),
	}
	if status == jobdb.JobStatusCancelled {
		var replacement string
		if r.db.QueryRowContext(ctx, `SELECT `+supersededProjectionSQL+` FROM jobdb_jobs p WHERE p.tenant_id=? AND p.job_id=?`, jobKey.TenantId, jobKey.JobId).Scan(&replacement) == nil {
			job.Superseded = goalstate.ProjectSuperseded(ctx, jobKey, replacement, (handoffStore{r}).VisibleJob)
		}
	}
	if !row.recordKind.IsTerminalRecord() && jobdb.AuthorizeCell(ctx, jobKey.TenantId, row.cell.CellID, "jobs.list") == nil {
		var raw []byte
		err = r.db.QueryRowContext(ctx, `SELECT `+currentJobMetadataSQL+` FROM jobdb_jobs p WHERE tenant_id=? AND job_id=? AND cell_id=?`, jobKey.TenantId, jobKey.JobId, row.cell.CellID).Scan(&raw)
		if err == nil {
			job.ExtendedMetadata, err = decodeCurrentJobMetadata(raw)
			job.ExtendedMetadataComplete = raw != nil
		}
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return jobdb.JobInfo{}, err
		}
	}
	if row.recordKind.IsTerminalRecord() {
		job.NextRoute = nil
		job.ExecutionState = jobdb.ExecutionState{}
	}
	if err = job.ValidateRecord(); err != nil {
		return jobdb.JobInfo{}, err
	}
	if row.recordKind.IsTerminalRecord() {
		job.Data = &jobInfoTaskData{err: job.TerminalRecordFailure()}
		return job, nil
	}
	if row.archivedAtNS.Valid {
		st, err := r.chapterStore.Story(chapterContext(ctx), storyKeyForJob(jobKey))
		if err != nil {
			return jobdb.JobInfo{}, err
		}
		chap, err := st.GetLastChapter(chapterContext(ctx))
		if err != nil {
			return jobdb.JobInfo{}, err
		}
		td, payloadErr := chapterToTaskData(chap, jobKey)
		job.Data = &jobInfoTaskData{taskData: td, err: payloadErr}
	}
	return job, nil
}

func (r *Runtime) ListJobs(ctx context.Context, req jobdb.ListJobsRequest) (jobdb.ListJobsResponse, error) {
	if err := req.ValidateRoutes(); err != nil {
		return jobdb.ListJobsResponse{}, err
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := r.validate(); err != nil {
		return jobdb.ListJobsResponse{}, err
	}
	if req.RootOnly && len(req.ParentJobIDs) > 0 {
		return jobdb.ListJobsResponse{}, fmt.Errorf("RootOnly cannot be combined with ParentJobIDs")
	}
	if len(req.TenantIds) == 0 {
		return jobdb.ListJobsResponse{}, fmt.Errorf("tenant_ids is required for ListJobs")
	}
	pageSize := req.PageSize
	if pageSize <= 0 {
		pageSize = jobdb.DefaultListJobsPageSize
	} else if pageSize > jobdb.MaxListJobsPageSize {
		pageSize = jobdb.MaxListJobsPageSize
	}
	return r.listCompactJobs(ctx, req, pageSize)
}

func (r *Runtime) GetChapter(ctx context.Context, ref jobdb.ChapterRef) (result jobdb.Chapter, failure error) {
	if ref.JobKey.Validate() != nil || ref.Ordinal < 0 {
		return jobdb.Chapter{}, fmt.Errorf("invalid chapter reference")
	}
	defer func() { failure = jobdb.ClassifyRuntimeIO(failure, "get_chapter", &ref.JobKey, &ref.Ordinal) }()
	if err := r.requireExecutionJob(ctx, ref.JobKey); err != nil {
		if errors.Is(err, jobdb.ErrJobRecordOperationUnsupported) {
			return jobdb.Chapter{}, jobdb.ErrChapterNotFound
		}
		return jobdb.Chapter{}, err
	}

	if ctx == nil {
		ctx = context.Background()
	}
	if err := r.validate(); err != nil {
		return jobdb.Chapter{}, err
	}
	chapter, err := r.chapterStore.Chapter(chapterContext(ctx), storyKeyForJob(ref.JobKey), ref.Ordinal)
	if err != nil {
		if errors.Is(err, core.ErrNotFound) {
			return jobdb.Chapter{}, jobdb.ErrChapterNotFound
		}
		return jobdb.Chapter{}, err
	}
	decoded, err := chapterFromStoryChapter(chapter)
	return decoded, jobdb.ClassifyExecutionInfrastructure(err, jobdb.ExecutionInfrastructureDurableDecode, "decode_chapter", &ref.JobKey, &ref.Ordinal)
}

func (r *Runtime) ListChapters(ctx context.Context, req jobdb.ListChaptersRequest) (result []jobdb.Chapter, failure error) {
	if req.JobKey.Validate() != nil || req.StartOrdinal < 0 || req.EndOrdinal != nil && *req.EndOrdinal < req.StartOrdinal {
		return nil, fmt.Errorf("invalid chapter range")
	}
	defer func() { failure = jobdb.ClassifyRuntimeIO(failure, "list_chapters", &req.JobKey, nil) }()
	if err := r.requireExecutionJob(ctx, req.JobKey); err != nil {
		if errors.Is(err, jobdb.ErrJobRecordOperationUnsupported) {
			return []jobdb.Chapter{}, nil
		}
		return nil, err
	}

	if ctx == nil {
		ctx = context.Background()
	}
	if err := r.validate(); err != nil {
		return nil, err
	}
	if req.StartOrdinal < 0 {
		return nil, fmt.Errorf("start ordinal must be >= 0")
	}
	st, err := r.chapterStore.Story(chapterContext(ctx), storyKeyForJob(req.JobKey))
	if err != nil {
		if errors.Is(err, core.ErrNotFound) {
			return nil, jobdb.ErrJobNotFound
		}
		return nil, err
	}
	iter, err := st.Chapters(chapterContext(ctx), story.ChaptersOptions{PageSize: 100, Direction: story.DirectionForward})
	if err != nil {
		return nil, err
	}
	out := make([]jobdb.Chapter, 0)
	for iter.HasNext() {
		chapter, err := iter.Next(chapterContext(ctx))
		if errors.Is(err, pagination.ErrNoMoreItems) {
			break
		}
		if err != nil {
			return nil, err
		}
		stored, err := chapterFromStoryChapter(chapter)
		if err != nil {
			n := chapter.Ordinal()
			return nil, jobdb.ClassifyExecutionInfrastructure(err, jobdb.ExecutionInfrastructureDurableDecode, "decode_chapter", &req.JobKey, &n)
		}
		if stored.Ordinal < req.StartOrdinal {
			continue
		}
		if req.EndOrdinal != nil && stored.Ordinal > *req.EndOrdinal {
			break
		}
		out = append(out, stored)
	}
	return out, nil
}

func (r *Runtime) PutChapter(ctx context.Context, req jobdb.PutChapterRequest) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := r.validate(); err != nil {
		return err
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
	// Signed claims authorize the request but do not prove the lease is still live.
	if _, err := leaseauth.Authorize(ctx, req.Ref.JobKey, req.LeaseID); err != nil {
		return err
	}
	workerID := ""
	if claims, ok := leaseauth.ClaimsFromContext(ctx); ok {
		workerID = claims.WorkerID
	}
	row, err := r.validateLease(ctx, req.Ref.JobKey, req.LeaseID, workerID)
	if err != nil {
		return err
	}
	schemaHash := jobmetadata.SchemaHashFromStoredMetadata(row.metadata)
	if err := r.ensureNextVisibleChapterOrdinal(ctx, req.Ref.JobKey, req.Ref.Ordinal); err != nil {
		return err
	}
	if projectErr := jobdb.RequireProjectWrite(ctx, r.projects, req.Ref.JobKey.TenantId); projectErr != nil {
		return projectErr
	}

	chapter, attached, err := r.prepareChapterWrite(ctx, req)
	if err != nil {
		return err
	}
	if err := runtimecore.ValidateOrdinaryChapter(ctx, r, jobdb.JobSchemaKey{TenantId: req.Ref.JobKey.TenantId, SchemaHash: schemaHash}, chapter); err != nil {
		return err
	}
	body, err := encodeChapter(chapter)
	if err != nil {
		return err
	}
	builder := story.NewChapter().WithOrdinal(req.Ref.Ordinal).WithBytes(body)
	for _, art := range attached {
		builder.AddArtifact(art)
	}
	err = r.chapterStore.SaveChapter(chapterContext(ctx), storyKeyForJob(req.Ref.JobKey), builder)
	if err != nil {
		if errors.Is(err, core.ErrConflict) {
			return fmt.Errorf("%w: chapter ordinal %d already exists or is not appendable", jobdb.ErrConflict, req.Ref.Ordinal)
		}
		return err
	}
	return nil
}

func (r *Runtime) ensureCompletionChapter(ctx context.Context, jobKey jobdb.JobKey, leaseID string, workerID string, req jobdb.CompleteExecutionRequest) error {
	if req.Chapter == nil {
		return fmt.Errorf("complete lease requires final chapter")
	}
	if !runtimecodec.ChapterIs(*req.Chapter, runtimecodec.ChapterTypeJobAttemptOutcome) {
		return fmt.Errorf("complete lease chapter must be %s", runtimecodec.ChapterTypeJobAttemptOutcome)
	}
	if req.Chapter.Ordinal < 0 {
		return fmt.Errorf("chapter ordinal must be >= 0")
	}
	row, err := r.validateLease(ctx, jobKey, leaseID, workerID)
	if err != nil {
		return err
	}
	ref := jobdb.ChapterRef{JobKey: jobKey, Ordinal: req.Chapter.Ordinal}
	if existing, ok, err := r.existingCompletionChapter(ctx, ref); err != nil {
		return err
	} else if ok {
		candidate := *req.Chapter
		if len(req.ArtifactUploads) > 0 {
			prepared, _, err := r.prepareChapterWrite(ctx, jobdb.PutChapterRequest{
				LeaseID:         leaseID,
				Ref:             ref,
				Chapter:         *req.Chapter,
				ArtifactUploads: req.ArtifactUploads,
			})
			if err != nil {
				return err
			}
			candidate = prepared
		}
		same, err := sameRuntimeChapter(existing, candidate)
		if err != nil {
			return err
		}
		if !same {
			return fmt.Errorf("%w: chapter ordinal %d already exists with different contents", jobdb.ErrConflict, ref.Ordinal)
		}
		return nil
	}
	if err := r.ensureNextVisibleChapterOrdinal(ctx, jobKey, ref.Ordinal); err != nil {
		return err
	}
	chapter, attached, err := r.prepareChapterWrite(ctx, jobdb.PutChapterRequest{
		LeaseID:         leaseID,
		Ref:             ref,
		Chapter:         *req.Chapter,
		ArtifactUploads: req.ArtifactUploads,
	})
	if err != nil {
		return err
	}
	schemaHash := jobmetadata.SchemaHashFromStoredMetadata(row.metadata)
	if err := runtimecore.ValidateLastChapter(ctx, r, jobdb.JobSchemaKey{TenantId: jobKey.TenantId, SchemaHash: schemaHash}, chapter); err != nil {
		return err
	}
	body, err := encodeChapter(chapter)
	if err != nil {
		return err
	}
	builder := story.NewChapter().WithOrdinal(ref.Ordinal).WithBytes(body)
	for _, art := range attached {
		builder.AddArtifact(art)
	}
	err = r.chapterStore.SaveChapter(chapterContext(ctx), storyKeyForJob(jobKey), builder)
	if err != nil {
		if errors.Is(err, core.ErrConflict) {
			return fmt.Errorf("%w: chapter ordinal %d already exists or is not appendable", jobdb.ErrConflict, ref.Ordinal)
		}
		return err
	}
	return nil
}

func (r *Runtime) existingCompletionChapter(ctx context.Context, ref jobdb.ChapterRef) (jobdb.Chapter, bool, error) {
	chapter, err := r.chapterStore.Chapter(chapterContext(ctx), storyKeyForJob(ref.JobKey), ref.Ordinal)
	if err != nil {
		if errors.Is(err, core.ErrNotFound) {
			return jobdb.Chapter{}, false, nil
		}
		return jobdb.Chapter{}, false, err
	}
	stored, err := chapterFromStoryChapter(chapter)
	if err != nil {
		return jobdb.Chapter{}, false, err
	}
	return stored, true, nil
}

func sameRuntimeChapter(left jobdb.Chapter, right jobdb.Chapter) (bool, error) {
	leftBody, err := encodeChapter(left)
	if err != nil {
		return false, err
	}
	rightBody, err := encodeChapter(right)
	if err != nil {
		return false, err
	}
	if !bytes.Equal(leftBody, rightBody) {
		return false, nil
	}
	return reflect.DeepEqual(normalizeStoredArtifacts(left.Artifacts), normalizeStoredArtifacts(right.Artifacts)), nil
}

func normalizeStoredArtifacts(in []jobdb.StoredArtifact) []jobdb.StoredArtifact {
	out := append([]jobdb.StoredArtifact(nil), in...)
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

func (r *Runtime) OpenArtifact(ctx context.Context, ref jobdb.ArtifactRef) (jobdb.ArtifactReader, error) {
	if err := r.requireExecutionJob(ctx, ref.JobKey); err != nil {
		return nil, err
	}

	if ctx == nil {
		ctx = context.Background()
	}
	if err := r.validate(); err != nil {
		return nil, err
	}
	chapter, err := r.chapterStore.Chapter(chapterContext(ctx), storyKeyForJob(ref.JobKey), ref.Ordinal)
	if err != nil {
		if errors.Is(err, core.ErrNotFound) {
			return nil, jobdb.ErrChapterNotFound
		}
		return nil, err
	}
	var found chapterartifact.Artifact
	for _, existing := range chapter.Artifacts() {
		if existing == nil || existing.Name() != ref.Name {
			continue
		}
		digest, _ := existing.Sha256(ctx)
		if ref.Digest != "" && digest != "" && ref.Digest != digest {
			continue
		}
		found = existing
		break
	}
	if found == nil {
		return nil, fmt.Errorf("artifact %s not found for job %s ordinal %d", ref.Name, ref.JobKey.JobId, ref.Ordinal)
	}
	return artifactReader{art: fromChapterArtifact(found)}, nil
}

func (r *Runtime) CompleteTaskIfWaiting(ctx context.Context, req jobdb.CompleteTaskIfWaitingRequest) error {
	if err := req.Route.Validate(); err != nil {
		return err
	}
	if req.Route.TaskType == "" {
		return fmt.Errorf("task route required")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := r.validate(); err != nil {
		return err
	}
	if projectErr := jobdb.RequireProjectWrite(ctx, r.projects, req.JobKey.TenantId); projectErr != nil {
		return projectErr
	}

	jobKey := req.JobKey
	row, err := r.loadJobRow(ctx, jobKey)
	if err != nil {
		return err
	}
	if row.archivedAtNS.Valid || row.cancelRequested || row.crashBudgetRemaining == 0 || (row.resourceNotBefore.Valid && row.resourceNotBefore.Int64 > timeToNS(r.now())) || (row.leaseExpiresAtNS.Valid && row.leaseExpiresAtNS.Int64 > timeToNS(r.now())) {
		return fmt.Errorf("%w: task is not unheld", jobdb.ErrConflict)
	}
	tw, err := extractTaskWaitFromRaw(row.payload)
	if err != nil {
		return err
	}
	if tw == nil {
		return fmt.Errorf("%w: job is not waiting on an external task", jobdb.ErrConflict)
	}
	currentRoute := row.nextRoute
	if currentRoute != req.Route {
		return fmt.Errorf("%w: waiting route %q does not match requested route %q", jobdb.ErrConflict, currentRoute, req.Route)
	}
	if req.ResumeJobType != "" && tw.Next != req.ResumeJobType {
		return fmt.Errorf("%w: resume need %q does not match requested resume need %q", jobdb.ErrConflict, tw.Next, req.ResumeJobType)
	}
	if req.InputOrdinal != 0 && tw.InputStep != req.InputOrdinal {
		return fmt.Errorf("%w: waiting input ordinal %d does not match requested input ordinal %d", jobdb.ErrConflict, tw.InputStep, req.InputOrdinal)
	}
	if tw.OutputStep != req.OutputOrdinal {
		return fmt.Errorf("%w: waiting output ordinal %d does not match requested output ordinal %d", jobdb.ErrConflict, tw.OutputStep, req.OutputOrdinal)
	}
	if req.InputHash != "" && tw.InputHash != req.InputHash {
		return fmt.Errorf("%w: waiting input hash does not match requested input hash", jobdb.ErrConflict)
	}

	var inputChapter story.Chapter
	if tw.InputStep > 0 {
		inputChapter, err = r.chapterStore.Chapter(chapterContext(ctx), storyKeyForJob(jobKey), tw.InputStep)
		if err != nil {
			return fmt.Errorf("failed to load input chapter: %w", err)
		}
	}
	payload, err := decodeJobPayload(row.payload)
	if err != nil {
		return err
	}
	meta := chapterMetadata{}
	if inputChapter != nil {
		if env, decErr := decodeChapterEnvelope(inputChapter.Body()); decErr == nil {
			meta.Attempt = env.Meta.Attempt
			meta.MaxAttempts = env.Meta.MaxAttempts
			meta.NextAttemptAt = env.Meta.NextAttemptAt
			meta.BackoffMillis = env.Meta.BackoffMillis
			meta.Retryable = env.Meta.Retryable
			meta.InputRef = env.Meta.InputRef
		}
	}
	if payload.RunPolicy.Retry.MaximumAttempts > 0 {
		meta.RunPolicy = &payload.RunPolicy
	}
	taskType := currentRoute.TaskType
	if taskType == "" {
		return fmt.Errorf("task type not found in route")
	}
	completion, err := runtimecore.ExecutionCompletion(ctx, r, req, tw.InputStep)
	if err != nil {
		return err
	}
	completionData := req.Data
	completionType := chapterTypeTaskAttemptOutcome
	if completion != nil {
		raw, err := json.Marshal(completion)
		if err != nil {
			return err
		}
		artifacts, err := req.Data.GetArtifacts()
		if err != nil {
			return err
		}
		completionData = &jobdb.SimpleTaskData{Data: raw, Artifacts: artifacts}
		completionType = "Execution"
	}
	chapter, err := taskDataToChapter(completionData, tw.OutputStep, taskType, r.workerID, completionType, payloadKindApp, tw.InputHash, r.now(), meta)
	if err != nil {
		return err
	}
	storedChapter, err := chapterFromStoryChapter(chapter)
	if err != nil {
		return err
	}
	if err := runtimecore.ValidateOrdinaryChapter(ctx, r, jobdb.JobSchemaKey{TenantId: jobKey.TenantId, SchemaHash: jobmetadata.SchemaHashFromStoredMetadata(row.metadata)}, storedChapter); err != nil {
		var size *jobdb.ChapterApplicationPayloadError
		if errors.As(err, &size) {
			return r.failWaitingPayload(ctx, row, storedChapter, size)
		}
		return err
	}
	if err := r.ensureNextVisibleChapterOrdinal(ctx, jobKey, tw.OutputStep); err != nil {
		return err
	}
	lease, err := r.claimWaitingTask(ctx, row, tw.Next, payload.RunPolicy)
	if err != nil {
		return err
	}
	if err := r.appendTaskOutput(ctx, lease, chapter); err != nil {
		return err
	}
	artifacts, _ := req.Data.GetArtifacts()
	assignArtifactKeys(artifacts, jobKey.JobId, tw.OutputStep)
	return lease.Reschedule(ctx, jobdb.RescheduleExecutionRequest{NextRoute: lease.route})
}

func (r *Runtime) ensureNextVisibleChapterOrdinal(ctx context.Context, jobKey jobdb.JobKey, ordinal int64) error {
	st, err := r.chapterStore.Story(chapterContext(ctx), storyKeyForJob(jobKey))
	if err != nil {
		if errors.Is(err, core.ErrNotFound) {
			return jobdb.ErrJobNotFound
		}
		return err
	}
	last, err := st.GetLastChapter(chapterContext(ctx))
	if err != nil {
		if errors.Is(err, core.ErrNotFound) {
			if ordinal == 0 {
				return nil
			}
			return fmt.Errorf("%w: chapter ordinal %d is not appendable; expected 0", jobdb.ErrConflict, ordinal)
		}
		return err
	}
	lastOrdinal := last.Ordinal()
	switch {
	case ordinal <= lastOrdinal:
		return fmt.Errorf("%w: chapter ordinal %d already exists", jobdb.ErrConflict, ordinal)
	case ordinal != lastOrdinal+1:
		return fmt.Errorf("%w: chapter ordinal %d is not appendable; expected %d", jobdb.ErrConflict, ordinal, lastOrdinal+1)
	default:
		return nil
	}
}

func (r *Runtime) prepareChapterWrite(ctx context.Context, req jobdb.PutChapterRequest) (jobdb.Chapter, []chapterartifact.Artifact, error) {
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
	stored := make([]jobdb.StoredArtifact, 0, len(req.ArtifactUploads))
	attached := make([]chapterartifact.Artifact, 0, len(req.ArtifactUploads))
	for _, item := range req.ArtifactUploads {
		if item.Open == nil {
			return jobdb.Chapter{}, nil, fmt.Errorf("artifact %q is missing opener", item.Name)
		}
		reader, err := item.Open()
		if err != nil {
			return jobdb.Chapter{}, nil, err
		}
		data, err := io.ReadAll(reader)
		_ = reader.Close()
		if err != nil {
			return jobdb.Chapter{}, nil, err
		}
		art := jobdb.NewArtifactFromBytes(item.Name, data)
		digest, err := art.Sha256(ctx)
		if err != nil {
			return jobdb.Chapter{}, nil, err
		}
		stored = append(stored, jobdb.StoredArtifact{Name: item.Name, Digest: digest, Size: int64(len(data))})
		attached = append(attached, toChapterArtifact(art))
	}
	if err := validateChapterArtifactDescriptors(chapter.Artifacts, stored); err != nil {
		return jobdb.Chapter{}, nil, err
	}
	chapter.Artifacts = stored
	return chapter, attached, nil
}

type artifactReader struct {
	art jobdb.Artifact
}

func (a artifactReader) Open() (io.ReadCloser, error) { return a.art.Open() }
func (a artifactReader) Size() int64                  { return a.art.Size() }
func (a artifactReader) Name() string                 { return a.art.Name() }

func stringSet(values []string) map[string]bool {
	if len(values) == 0 {
		return nil
	}
	out := make(map[string]bool, len(values))
	for _, value := range values {
		out[value] = true
	}
	return out
}

func statusSet(values []jobdb.JobStatus) map[jobdb.JobStatus]bool {
	if len(values) == 0 {
		return nil
	}
	out := make(map[jobdb.JobStatus]bool, len(values))
	for _, value := range values {
		out[value] = true
	}
	return out
}

func jobKeySet(values []jobdb.JobKey) map[jobdb.JobKey]bool {
	if len(values) == 0 {
		return nil
	}
	out := make(map[jobdb.JobKey]bool, len(values))
	for _, value := range values {
		out[value] = true
	}
	return out
}

func listStoreSelection(req jobdb.ListJobsRequest) (includeActive bool, includeArchive bool, err error) {
	if len(req.Statuses) > 0 {
		for _, status := range req.Statuses {
			switch status {
			case jobdb.JobStatusCompleted, jobdb.JobStatusCancelled:
				includeArchive = true
				if status == jobdb.JobStatusCancelled {
					includeActive = true
				}
			case jobdb.JobStatusReady, jobdb.JobStatusExpired, jobdb.JobStatusPendingJobs, jobdb.JobStatusAwaitingFuture, jobdb.JobStatusActive, jobdb.JobStatusCrashConcern:
				includeActive = true
			default:
				return false, false, fmt.Errorf("unknown status %q", status)
			}
		}
		return includeActive, includeArchive, nil
	}
	if len(req.Stores) == 0 {
		return true, true, nil
	}
	for _, store := range req.Stores {
		switch store {
		case jobdb.JobStoreActive:
			includeActive = true
		case jobdb.JobStoreArchived:
			includeArchive = true
		default:
			return false, false, fmt.Errorf("unknown store %q", store)
		}
	}
	return includeActive, includeArchive, nil
}

func jobTaskMatches(nextRoute jobdb.Route, tasks []jobdb.JobTaskFilter) bool {
	if len(tasks) == 0 {
		return true
	}
	for _, task := range tasks {
		if task.JobType == "" || task.TaskType == "" {
			continue
		}
		if nextRoute == workerRoute(task.JobType, task.TaskType) {
			return true
		}
	}
	return false
}

func buildRestartExtraExpectation(ctx context.Context, job jobdb.SubmitRestartJob, prereqs []jobdb.JobPrerequisite) (restartExtraExpectation, error) {
	if job.ExtraTaskOutput == nil {
		return restartExtraExpectation{}, nil
	}
	hashInput := job.ExtraTaskInput
	if hashInput == nil {
		hashInput = jobdb.NewTaskDataOrPanic(map[string]any{})
	}
	inputHash, err := computeInputHash(ctx, hashInput)
	if err != nil {
		return restartExtraExpectation{}, err
	}
	payload, err := job.ExtraTaskOutput.GetData()
	if err != nil {
		return restartExtraExpectation{}, err
	}
	artifacts, err := taskDataArtifacts(ctx, job.ExtraTaskOutput)
	if err != nil {
		return restartExtraExpectation{}, err
	}
	return restartExtraExpectation{
		Present:       true,
		InputHash:     inputHash,
		InputRef:      &jobdb.InputReference{Ordinal: job.LastStepToKeep, Hash: inputHash},
		Payload:       append(json.RawMessage(nil), payload...),
		Artifacts:     artifacts,
		Prerequisites: normalizePrereqSlice(prereqs),
	}, nil
}

type restartExtraExpectation struct {
	Present       bool
	InputHash     string
	InputRef      *jobdb.InputReference
	Payload       json.RawMessage
	Artifacts     []artifactFingerprint
	Prerequisites []jobdb.JobPrerequisite
}

func taskDataArtifacts(ctx context.Context, data jobdb.TaskData) ([]artifactFingerprint, error) {
	if data == nil {
		return nil, nil
	}
	artifacts, err := data.GetArtifacts()
	if err != nil {
		return nil, err
	}
	out := make([]artifactFingerprint, 0, len(artifacts))
	for _, art := range artifacts {
		if art == nil {
			continue
		}
		digest, err := art.Sha256(ctx)
		if err != nil {
			return nil, err
		}
		out = append(out, artifactFingerprint{Name: art.Name(), Digest: digest, Size: art.Size()})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, nil
}

func containsNotFound(err error) bool {
	return errors.Is(err, core.ErrNotFound) || strings.Contains(strings.ToLower(err.Error()), "not found")
}

func (r *Runtime) requirePublishedJob(ctx context.Context, key jobdb.JobKey) error {
	if err := r.validate(); err != nil {
		return err
	}
	_, err := r.loadJobRow(ctxOrBackground(ctx), key)
	return err
}

func (r *Runtime) requireExecutionJob(ctx context.Context, key jobdb.JobKey) error {
	if err := r.validate(); err != nil {
		return err
	}
	row, err := r.loadJobRow(ctxOrBackground(ctx), key)
	if err != nil {
		return err
	}
	if row.recordKind.IsTerminalRecord() {
		return jobdb.ErrJobRecordOperationUnsupported
	}
	return nil
}
