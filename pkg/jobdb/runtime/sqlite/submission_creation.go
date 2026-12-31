package sqlite

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/clientpayload"
	"github.com/colony-2/jobdb/pkg/jobdb/jobid"
	"github.com/colony-2/jobdb/pkg/jobdb/provider/exactinput"
	"github.com/colony-2/jobdb/pkg/jobdb/provider/goalstate"
	"github.com/colony-2/jobdb/pkg/jobdb/runtime/cellstate"
	runtimecore "github.com/colony-2/jobdb/pkg/jobdb/runtime/core"
	"github.com/colony-2/jobdb/pkg/jobdb/runtime/sqlite/internal/chapterstore"
	chaptercore "github.com/colony-2/jobdb/pkg/jobdb/runtime/sqlite/internal/chapterstore/core"
	"github.com/colony-2/jobdb/pkg/jobdb/runtime/sqlite/internal/chapterstore/story"
	"github.com/google/uuid"
)

const creationSchemaSQL = `ALTER TABLE jobdb_jobs ADD COLUMN creation_enabled INTEGER NOT NULL DEFAULT 1 CHECK(creation_enabled IN (0,1));
ALTER TABLE jobdb_jobs ADD COLUMN creation_hash TEXT;
ALTER TABLE jobdb_jobs ADD COLUMN creation_facts BLOB;
ALTER TABLE jobdb_jobs ADD COLUMN creation_handoff_outcome TEXT NOT NULL DEFAULT '';
CREATE VIEW jobdb_enabled_jobs AS SELECT * FROM jobdb_jobs WHERE creation_enabled=1;`

type creationFacts struct {
	Descriptor string
	SchemaHash string
	WorkerID   string
	Token      string
}

type creationRow struct {
	handle    jobdb.JobHandle
	createdAt time.Time
	facts     creationFacts
	hash      string
	enabled   bool
}

func readCreation(ctx context.Context, db queryer, key jobdb.JobKey) (out creationRow, err error) {
	out.handle.JobKey = key
	var created int64
	var raw []byte
	var hash sql.NullString
	err = db.QueryRowContext(ctx, `SELECT cell_id,cell_name,cell_repo,created_at_ns,creation_enabled,creation_hash,creation_facts FROM jobdb_jobs WHERE tenant_id=? AND job_id=?`, key.TenantId, key.JobId).Scan(&out.handle.CellID, &out.handle.Cell, &out.handle.CellRepo, &created, &out.enabled, &hash, &raw)
	if err != nil {
		return out, err
	}
	out.hash = hash.String
	out.createdAt = timeFromNS(created)
	if raw != nil {
		err = json.Unmarshal(raw, &out.facts)
	}
	return out, err
}

func (row creationRow) target() jobdb.ResolvedCell {
	return jobdb.ResolvedCell{Cell: row.handle.Cell, CellID: row.handle.CellID, CellRepo: row.handle.CellRepo}
}

func (row creationRow) startingChapter(template story.Chapter) (story.Chapter, error) {
	chapter, err := decodeChapterEnvelope(template.Body())
	if err != nil {
		return nil, err
	}
	chapter.Meta.CreatedAt = row.createdAt
	chapter.Meta.WorkerID = row.facts.WorkerID
	chapter.Meta.CreationToken = row.facts.Token
	body, err := buildChapterEnvelope(chapter.Meta, chapter.ChapterType, chapter.PayloadKind, chapter.Payload)
	if err != nil {
		return nil, err
	}
	return story.NewPersistedChapter(0, body, template.Artifacts()), nil
}

func (r *Runtime) submitJobWithParent(ctx context.Context, req jobdb.SubmitJobRequest, parentJobID string) (jobdb.JobHandle, error) {
	ctx = ctxOrBackground(ctx)
	var err error
	if err = r.validate(); err != nil {
		return jobdb.JobHandle{}, err
	}
	if err = exactinput.Submit(req.Job); err != nil {
		return jobdb.JobHandle{}, err
	}
	if err = jobdb.ValidateIdentifier(req.Job.JobType); err != nil {
		return jobdb.JobHandle{}, err
	}
	if err = validateSubmissionAvailability(req.Job.AvailableAt); err != nil {
		return jobdb.JobHandle{}, err
	}
	if req.Job.AvailableAt != nil {
		at := req.Job.AvailableAt.UTC()
		req.Job.AvailableAt = &at
	}
	if err = jobdb.RequireProjectWrite(ctx, r.projects, req.Job.TenantId); err != nil {
		return jobdb.JobHandle{}, err
	}
	explicit := req.Job.JobID != ""
	if !explicit {
		req.Job.JobID = jobid.New()
	}
	key := jobdb.JobKey{TenantId: req.Job.TenantId, JobId: req.Job.JobID}
	if err = key.Validate(); err != nil {
		return jobdb.JobHandle{}, err
	}
	data, err := captureCreationInput(req.Job.Data)
	if err != nil {
		return jobdb.JobHandle{}, err
	}
	req.Job.Data = data
	if err = runtimecore.ValidateSubmissionApplicationPayload(ctx, req.Job, r.ChapterApplicationPayloadLimit()); err != nil {
		return jobdb.JobHandle{}, err
	}
	prep, err := goalstate.SubmitPreparation(ctx, req, parentJobID)
	if err != nil {
		return jobdb.JobHandle{}, err
	}
	initial, revision, err := clientpayload.Initial(req.Job.ClientPayloadUpdate)
	if err != nil {
		return jobdb.JobHandle{}, err
	}
	initialDigest, err := clientpayload.Digest(initial)
	if err != nil {
		return jobdb.JobHandle{}, err
	}
	if err = jobdb.ValidateApplicationMetadata(req.Job.Metadata); err != nil {
		return jobdb.JobHandle{}, err
	}
	prereqs, waitFor, err := normalizePrerequisites(key, req.Job.Prerequisites)
	if err != nil {
		return jobdb.JobHandle{}, err
	}
	inputHash, err := computeInputHash(ctx, req.Job.Data)
	if err != nil {
		return jobdb.JobHandle{}, err
	}
	policy := normalizeRunPolicy(req.Job.RunPolicy)
	template, err := taskDataToChapter(req.Job.Data, 0, req.Job.JobType, "", chapterTypeJobStart, payloadKindApp, inputHash, time.Time{}, chapterMetadata{
		InitialPayloadDigest: initialDigest, Attempt: 1, RunPolicy: &policy,
		Metadata: metadataForStartChapter(req.Job.Metadata), Prerequisites: prereqs,
	})
	if err != nil {
		return jobdb.JobHandle{}, err
	}
	identity, err := chapterstore.InitialChapterIdentity(ctx, template)
	if err != nil {
		return jobdb.JobHandle{}, err
	}
	known, err := readCreation(ctx, r.db, key)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return jobdb.JobHandle{}, submissionStorageError(err, "read_creation", key, nil)
	}
	if err == nil && known.hash == "" {
		return r.confirmLegacySubmission(ctx, prep, req.Job.Supersede)
	}
	if errors.Is(err, sql.ErrNoRows) {
		if explicit {
			var descriptor string
			legacyErr := r.db.QueryRowContext(ctx, `SELECT descriptor FROM `+preparationRead+` WHERE tenant_id=? AND job_id=? AND retired=0`, key.TenantId, key.JobId).Scan(&descriptor)
			if legacyErr == nil {
				if !submissionDescriptorsEqual(descriptor, prep.Descriptor) {
					return jobdb.JobHandle{}, goalstate.PreparationMismatch(descriptor, prep.Descriptor)
				}
				return r.resumeLegacySubmit(ctx, req, parentJobID)
			}
			if !errors.Is(legacyErr, sql.ErrNoRows) {
				return jobdb.JobHandle{}, legacyErr
			}
		}
		if handoffErr := goalstate.CheckHandoff(ctx, handoffStore{r}, prep, req.Job.Supersede); handoffErr != nil {
			return jobdb.JobHandle{}, handoffErr
		}
	}
	schema := known.facts.SchemaHash
	if errors.Is(err, sql.ErrNoRows) {
		schema, err = runtimecore.ResolveActiveSchemaForNewJob(ctx, r, key.TenantId, req.Job.Schema)
		if err != nil {
			return jobdb.JobHandle{}, err
		}
		decoded, err := chapterFromStoryChapter(template)
		if err != nil {
			return jobdb.JobHandle{}, err
		}
		if err = runtimecore.ValidateFirstChapter(ctx, r, jobdb.JobSchemaKey{TenantId: key.TenantId, SchemaHash: schema}, decoded); err != nil {
			return jobdb.JobHandle{}, err
		}
	}
	metadata, err := jobdb.BuildJobMetadataEnvelope(req.Job.Metadata, jobdb.RuntimeJobMetadata{SchemaHash: schema, ParentJobID: prep.ParentJobID})
	if err != nil {
		return jobdb.JobHandle{}, err
	}
	payload, err := encodeJobPayload(jobPayload{RunPolicy: policy})
	if err != nil {
		return jobdb.JobHandle{}, err
	}
	wait, err := encodeWaitFor(waitFor)
	if err != nil {
		return jobdb.JobHandle{}, err
	}
	row := creationRow{createdAt: r.now(), facts: creationFacts{prep.Descriptor, schema, r.requestWorkerID(req.WorkerID), uuid.NewString()}}
	row.handle.JobKey = key
	var chapter story.Chapter
	var replay bool
	checkOrPrepare := func(tx *sql.Tx) error {
		if explicit {
			current, err := readCreation(ctx, tx, key)
			if err == nil {
				if current.hash == "" {
					return jobdb.NewExistingJobMismatchError("destination belongs to a different operation")
				}
				if err = r.authorizeCreationRetry(ctx, tx, prep, current); err != nil {
					return err
				}
				if !submissionDescriptorsEqual(current.facts.Descriptor, prep.Descriptor) {
					return goalstate.PreparationMismatch(current.facts.Descriptor, prep.Descriptor)
				}
				chapter, err = current.startingChapter(template)
				if err != nil {
					return err
				}
				if current.hash != identity(chapter.Body()) {
					return jobdb.NewExistingJobMismatchError("first chapter differs")
				}
				row, replay = current, current.enabled
				return nil
			}
			if !errors.Is(err, sql.ErrNoRows) {
				return err
			}
			if known.hash != "" {
				return jobdb.ErrConflict
			}
		}
		if err := r.prepareNewCreation(ctx, tx, prep, &row); err != nil {
			return err
		}
		var err error
		chapter, err = row.startingChapter(template)
		if err != nil {
			return err
		}
		row.hash = identity(chapter.Body())
		if explicit {
			return insertCreation(ctx, tx, row, req.Job, initial, revision, initialDigest, metadata, payload, wait, false)
		}
		return nil
	}
	if err = r.withTx(ctx, checkOrPrepare); err != nil {
		return jobdb.JobHandle{}, submissionStorageError(err, "admit_job", key, nil)
	}
	if !row.enabled {
		if err = r.chapterStore.EnsureInitialChapter(chapterContext(ctx), storyKeyForJob(key), chapter, row.hash); err != nil {
			if errors.Is(err, chaptercore.ErrConflict) {
				err = jobdb.NewExistingJobMismatchError("existing history is not bound to this submission")
			}
			return jobdb.JobHandle{}, submissionStorageError(err, "create_job_chapter", key, nil)
		}
		assignArtifactKeys(data.Artifacts, key.JobId, 0)
		cleanupArtifacts(data.Artifacts, r.logger)
		err = r.withWorkTx(ctx, key.TenantId, jobdb.Route{JobType: req.Job.JobType}, func(tx *sql.Tx) error {
			if explicit {
				current, err := readCreation(ctx, tx, key)
				if err != nil {
					return err
				}
				if current.hash != row.hash {
					return jobdb.ErrConflict
				}
				if current.enabled {
					return nil
				}
				result, err := tx.ExecContext(ctx, `UPDATE jobdb_jobs SET creation_enabled=1 WHERE tenant_id=? AND job_id=? AND creation_enabled=0 AND creation_hash=?`, key.TenantId, key.JobId, row.hash)
				if err != nil {
					return err
				}
				count, err := result.RowsAffected()
				if err != nil {
					return err
				}
				if count != 1 {
					return jobdb.ErrConflict
				}
			} else {
				latest := row
				if err := r.prepareNewCreation(ctx, tx, prep, &latest); err != nil {
					return err
				}
				if latest.handle.CellID != row.handle.CellID || latest.handle.CellRepo != row.handle.CellRepo {
					return jobdb.NewExistingJobMismatchError("cell identity or repo differs")
				}
				if err := insertCreation(ctx, tx, row, req.Job, initial, revision, initialDigest, metadata, payload, wait, true); err != nil {
					return err
				}
			}
			return publishCreation(ctx, tx, prep, row.createdAt)
		})
		if err != nil {
			return jobdb.JobHandle{}, submissionStorageError(err, "publish_job", key, nil)
		}
	}
	return goalstate.FinishHandoff(ctx, handoffStore{r}, prep, replay, row.handle, nil)
}

func captureCreationInput(data jobdb.TaskData) (*jobdb.SimpleTaskData, error) {
	if data == nil {
		return nil, fmt.Errorf("task data is required")
	}
	raw, err := data.GetData()
	if err != nil {
		return nil, err
	}
	artifacts, err := data.GetArtifacts()
	if err != nil {
		return nil, err
	}
	names := make(map[string]bool, len(artifacts))
	for _, artifact := range artifacts {
		if artifact == nil {
			return nil, fmt.Errorf("job artifact is nil")
		}
		name := strings.TrimSpace(artifact.Name())
		if name == "" || names[name] {
			return nil, fmt.Errorf("job artifact names must be nonempty and unique: %q", name)
		}
		names[name] = true
	}
	return &jobdb.SimpleTaskData{Data: append(jobdb.Data(nil), raw...), Artifacts: append([]jobdb.Artifact(nil), artifacts...)}, nil
}

func insertCreation(ctx context.Context, tx *sql.Tx, row creationRow, job jobdb.SubmitJob, initial json.RawMessage, revision int64, digest string, metadata, payload, wait []byte, enabled bool) error {
	h := row.handle
	when := row.createdAt
	if job.AvailableAt != nil {
		when = *job.AvailableAt
	}
	waitID := ""
	if len(job.Dependencies) != 0 {
		waitID = "submission"
	}
	facts, err := json.Marshal(row.facts)
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO jobdb_jobs(tenant_id,job_id,cell_id,cell_name,cell_repo,goal_id,dependency_wait_id,job_type,route_job_type,route_task_type,payload,client_payload,client_payload_revision,initial_payload_digest,metadata,parent_job_id,wait_for,available_at_ns,created_at_ns,updated_at_ns,creation_enabled,creation_hash,creation_facts)
VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`, h.JobKey.TenantId, h.JobKey.JobId, h.CellID, h.Cell, h.CellRepo, "", waitID, job.JobType, job.JobType, "", payload, nullableJSON(initial), revision, digest, metadata, parentJobIDFromMetadata(metadata), wait, timeToNS(when), timeToNS(row.createdAt), timeToNS(row.createdAt), enabled, row.hash, facts)
	return err
}

func (r *Runtime) prepareNewCreation(ctx context.Context, tx *sql.Tx, prep goalstate.Preparation, row *creationRow) error {
	var reserved bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM `+preparationRead+` WHERE tenant_id=? AND job_id=? UNION ALL SELECT 1 FROM jobdb_submission_receipts WHERE tenant_id=? AND job_id=?)`, prep.Key.TenantId, prep.Key.JobId, prep.Key.TenantId, prep.Key.JobId).Scan(&reserved); err != nil {
		return err
	}
	if reserved {
		return jobdb.NewExistingJobMismatchError("destination belongs to a different operation")
	}
	for _, dependency := range prep.Dependencies {
		if dependency.Target.JobID == prep.Key.JobId {
			return jobdb.ErrDependencyCycle
		}
		if _, err := (goalStore{ctx, tx}).ExactJob(jobdb.JobKey{TenantId: prep.Key.TenantId, JobId: dependency.Target.JobID}); err != nil {
			return err
		}
	}
	target, err := r.prepareCell(ctx, tx, &prep)
	if err != nil {
		return err
	}
	intent, err := goalstate.HandoffFromDescriptor(prep.Descriptor)
	if err != nil {
		return err
	}
	if intent.PreviousJobID != "" {
		if _, leased := cellstate.Lease(ctx); leased || prep.ParentJobID != "" {
			return jobdb.ErrLeasePermissionDenied
		}
		previous, err := goalstate.ValidateHandoffTarget(prep.Key, intent.PreviousJobID)
		if err != nil {
			return err
		}
		if intent.Principal == "" {
			return jobdb.ErrCellForbidden
		}
		if err = visibleJob(ctx, tx, previous); err != nil {
			return err
		}
	}
	row.handle = target.Handle(prep.Key)
	return nil
}

func publishCreation(ctx context.Context, tx *sql.Tx, prep goalstate.Preparation, now time.Time) error {
	if len(prep.Dependencies) != 0 {
		if _, err := waitEngine(ctx, tx, now).Register(prep.Key, jobdb.DependencyWait{WaitID: "submission", Dependencies: prep.Dependencies}, true); err != nil {
			return err
		}
	}
	return nil
}

func (r *Runtime) authorizeCreationRetry(ctx context.Context, tx *sql.Tx, prep goalstate.Preparation, row creationRow) error {
	intent, err := goalstate.HandoffFromDescriptor(row.facts.Descriptor)
	if err != nil {
		return err
	}
	if intent.PreviousJobID != "" {
		authority, _ := jobdb.CellAuthorityFromContext(ctx)
		if authority.Principal == "" || authority.Principal != intent.Principal {
			return jobdb.ErrCellForbidden
		}
		if err := jobdb.AuthorizeJobRead(ctx, prep.Key); err != nil {
			return jobdb.ErrJobNotFound
		}
	}
	cells, err := loadCells(ctx, tx, prep.Key.TenantId)
	if err != nil {
		return err
	}
	var parent *jobdb.Cell
	if _, leased := cellstate.Lease(ctx); leased {
		parent, err = r.cellParent(ctx, tx, cells, prep.Key.TenantId)
		if err != nil {
			return err
		}
	}
	target := row.target()
	_, err = cells.Resolve(ctx, prep.Key.TenantId, prep.Cell, prep.CellRepo, parent, &target, true)
	return err
}

func (r *Runtime) confirmLegacySubmission(ctx context.Context, prep goalstate.Preparation, supersede string) (jobdb.JobHandle, error) {
	store := handoffStore{r}
	if err := goalstate.CheckHandoff(ctx, store, prep, supersede); err != nil {
		return jobdb.JobHandle{}, err
	}
	var h jobdb.JobHandle
	err := r.withTx(ctx, func(tx *sql.Tx) error {
		row, err := readCreation(ctx, tx, prep.Key)
		if err != nil {
			return err
		}
		if err = tx.QueryRowContext(ctx, `SELECT descriptor FROM `+preparationRead+` WHERE tenant_id=? AND job_id=? AND retired=0 AND NOT EXISTS(SELECT 1 FROM jobdb_submission_receipts WHERE tenant_id=? AND job_id=?)`, prep.Key.TenantId, prep.Key.JobId, prep.Key.TenantId, prep.Key.JobId).Scan(&row.facts.Descriptor); errors.Is(err, sql.ErrNoRows) {
			return jobdb.NewExistingJobMismatchError("destination has no durable submission binding")
		} else if err != nil {
			return err
		}
		if err = r.authorizeCreationRetry(ctx, tx, prep, row); err != nil {
			return err
		}
		if !submissionDescriptorsEqual(row.facts.Descriptor, prep.Descriptor) {
			return goalstate.PreparationMismatch(row.facts.Descriptor, prep.Descriptor)
		}
		h = row.handle
		return nil
	})
	return goalstate.FinishHandoff(ctx, store, prep, true, h, err)
}
