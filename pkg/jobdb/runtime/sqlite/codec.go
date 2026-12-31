package sqlite

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"reflect"
	"sort"
	"strings"
	"sync/atomic"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/clientpayload"
	"github.com/colony-2/jobdb/pkg/jobdb/provider/runtimecodec"
	runtimecore "github.com/colony-2/jobdb/pkg/jobdb/runtime/core"
	chapterartifact "github.com/colony-2/jobdb/pkg/jobdb/runtime/sqlite/internal/chapterstore/artifact"
	"github.com/colony-2/jobdb/pkg/jobdb/runtime/sqlite/internal/chapterstore/story"
	"github.com/google/uuid"
)

const (
	envelopeVersion        = runtimecodec.EnvelopeVersion
	payloadKindApp         = runtimecodec.PayloadKindApp
	payloadKindAppError    = runtimecodec.PayloadKindAppError
	payloadKindSystemError = runtimecodec.PayloadKindSystemError
	payloadKindTimeout     = runtimecodec.PayloadKindTimeout

	chapterTypeJobStart           = runtimecodec.ChapterTypeJobStart
	chapterTypeJobAttemptOutcome  = runtimecodec.ChapterTypeJobAttemptOutcome
	chapterTypeTaskAttemptOutcome = runtimecodec.ChapterTypeTaskAttemptOutcome
	chapterTypeRestartExtra       = runtimecodec.ChapterTypeRestartExtra

	restartExtraTaskType = "__restart_extra__"
)

type jobPayload = runtimecodec.SchedulerPayload
type taskWait = runtimecodec.TaskWait

type chapterMeta = runtimecodec.ChapterMeta

type chapterMetadata struct {
	InitialPayloadDigest string
	Attempt              int
	MaxAttempts          int
	NextAttemptAt        *time.Time
	BackoffMillis        int64
	Retryable            *bool
	InputRef             *jobdb.InputReference
	RunPolicy            *jobdb.RunPolicy
	Metadata             json.RawMessage
	InputPayload         json.RawMessage
	StartedAt            *time.Time
	FinishedAt           *time.Time
	Prerequisites        []jobdb.JobPrerequisite
}

type chapterEnvelope = runtimecodec.ChapterEnvelope

func storyKeyForJob(jobKey jobdb.JobKey) story.Key {
	return story.Key{AnthologyID: jobKey.TenantId, StoryID: jobKey.JobId}
}

func buildChapterEnvelope(meta chapterMeta, chapterType string, payloadKind string, payload json.RawMessage) ([]byte, error) {
	return runtimecodec.EncodeChapter(meta, chapterType, payloadKind, payload)
}

func decodeChapterEnvelope(body []byte) (chapterEnvelope, error) {
	return runtimecodec.DecodeChapter(body)
}

func taskDataToChapter(jobData jobdb.TaskData, ordinal int64, taskType string, workerID string, chapterType string, payloadKind string, inputHash string, createdAt time.Time, meta chapterMetadata) (story.Chapter, error) {
	if jobData == nil {
		return nil, fmt.Errorf("task data is required")
	}
	data, err := jobData.GetData()
	if err != nil {
		return nil, err
	}
	artifacts, err := jobData.GetArtifacts()
	if err != nil {
		return nil, err
	}
	return payloadToChapter(data, artifacts, ordinal, taskType, workerID, chapterType, payloadKind, inputHash, createdAt, meta)
}

func taskDataToCreateOptions(jobData jobdb.TaskData, ordinal int64, taskType string, workerID string, chapterType string, payloadKind string, inputHash string, createdAt time.Time, meta chapterMetadata) (story.CreateOptions, error) {
	chap, err := taskDataToChapter(jobData, ordinal, taskType, workerID, chapterType, payloadKind, inputHash, createdAt, meta)
	if err != nil {
		return story.CreateOptions{}, err
	}
	return story.CreateOptions{
		RequestID:      uuid.New().String(),
		InitialChapter: chap,
	}, nil
}

func payloadToChapter(payload json.RawMessage, artifacts []jobdb.Artifact, ordinal int64, taskType string, workerID string, chapterType string, payloadKind string, inputHash string, createdAt time.Time, metaOpts chapterMetadata) (story.Chapter, error) {
	if payload == nil {
		return nil, fmt.Errorf("payload is required")
	}
	if inputHash == "" {
		return nil, fmt.Errorf("input hash is required")
	}
	meta := chapterMeta{
		InitialPayloadDigest: metaOpts.InitialPayloadDigest,
		Version:              envelopeVersion,
		Ordinal:              ordinal,
		TaskType:             taskType,
		WorkerID:             workerID,
		CreatedAt:            createdAt,
		InputHash:            inputHash,
	}
	if metaOpts.Attempt > 0 {
		meta.Attempt = metaOpts.Attempt
	}
	if metaOpts.MaxAttempts > 0 {
		meta.MaxAttempts = metaOpts.MaxAttempts
	}
	if metaOpts.NextAttemptAt != nil {
		meta.NextAttemptAt = metaOpts.NextAttemptAt
	}
	if metaOpts.BackoffMillis > 0 {
		meta.BackoffMillis = metaOpts.BackoffMillis
	}
	if metaOpts.Retryable != nil {
		meta.Retryable = metaOpts.Retryable
	}
	if metaOpts.InputRef != nil {
		meta.InputRef = metaOpts.InputRef
	}
	if metaOpts.RunPolicy != nil {
		meta.RunPolicy = metaOpts.RunPolicy
	}
	if len(metaOpts.Metadata) > 0 {
		meta.Metadata = append(json.RawMessage(nil), metaOpts.Metadata...)
	}
	if metaOpts.InputPayload != nil {
		meta.Input = append(json.RawMessage(nil), metaOpts.InputPayload...)
	}
	if metaOpts.StartedAt != nil {
		meta.StartedAt = metaOpts.StartedAt
	}
	if metaOpts.FinishedAt != nil {
		meta.FinishedAt = metaOpts.FinishedAt
	}
	if len(metaOpts.Prerequisites) > 0 {
		meta.Prerequisites = append([]jobdb.JobPrerequisite(nil), metaOpts.Prerequisites...)
	}
	envBytes, err := buildChapterEnvelope(meta, chapterType, payloadKind, payload)
	if err != nil {
		return nil, err
	}
	builder := story.NewChapter().WithOrdinal(ordinal).WithBytes(envBytes)
	for _, art := range artifacts {
		builder.AddArtifact(toChapterArtifact(art))
	}
	return builder, nil
}

func encodeChapter(chapter jobdb.Chapter) ([]byte, error) {
	encoded, err := runtimecore.EncodeChapter(runtimecore.EncodeChapterRequest{Chapter: chapter})
	if err != nil {
		return nil, err
	}
	return cloneBytes(encoded.Payload), nil
}

func chapterFromStoryChapter(chapter story.Chapter) (result jobdb.Chapter, failure error) {
	artifacts := make([]jobdb.StoredArtifact, 0, len(chapter.Artifacts()))
	for _, art := range chapter.Artifacts() {
		if art == nil {
			continue
		}
		digest, _ := art.Sha256(context.Background())
		artifacts = append(artifacts, jobdb.StoredArtifact{
			Name:   art.Name(),
			Digest: digest,
			Size:   art.SizeBytes(),
		})
	}
	return runtimecore.DecodeChapter(runtimecore.EncodedChapter{
		Ordinal:   chapter.Ordinal(),
		Payload:   cloneBytes(chapter.Body()),
		Artifacts: artifacts,
	})
}

func chapterToTaskData(chapter story.Chapter, jobKey jobdb.JobKey) (result jobdb.TaskData, failure error) {
	defer func() {
		if failure != nil && !jobdb.IsAppError(failure) && !jobdb.IsSystemError(failure) {
			var timeout jobdb.TimeoutError
			if !errors.As(failure, &timeout) {
				failure = jobdb.ClassifyExecutionInfrastructure(failure, jobdb.ExecutionInfrastructureDurableDecode, "decode_outcome", &jobKey, func() *int64 { n := chapter.Ordinal(); return &n }())
			}
		}
	}()
	artifacts := make([]jobdb.Artifact, 0, len(chapter.Artifacts()))
	for _, art := range chapter.Artifacts() {
		artifacts = append(artifacts, fromChapterArtifact(art))
	}
	assignArtifactKeys(artifacts, jobKey.JobId, chapter.Ordinal())
	env, err := decodeChapterEnvelope(chapter.Body())
	if err != nil {
		return nil, err
	}
	return envelopeToTaskData(env, artifacts)
}

func envelopeToTaskData(env chapterEnvelope, artifacts []jobdb.Artifact) (jobdb.TaskData, error) {
	// Validate the chapter body before deciding whether it contains an outcome.
	// Cancellation can archive an input or control chapter without an outcome.
	if _, err := runtimecodec.ChapterBodyFromWire(env.ChapterType, env.PayloadKind, env.Payload); err != nil {
		return nil, err
	}
	copiedArtifacts := make([]jobdb.Artifact, 0, len(artifacts))
	for _, art := range artifacts {
		copiedArtifacts = append(copiedArtifacts, art)
	}
	payload := append([]byte(nil), env.Payload...)
	td := &jobdb.EnvelopedTaskData{
		SimpleTaskData: jobdb.SimpleTaskData{Data: jobdb.Data(payload), Artifacts: copiedArtifacts},
		Kind:           env.PayloadKind,
	}
	switch env.ChapterType {
	case runtimecodec.ChapterTypeJobStart, runtimecodec.ChapterTypeAdditionalInput,
		runtimecodec.ChapterTypeRestartExtra, "Execution":
		return td, nil
	}
	switch env.PayloadKind {
	case payloadKindApp:
		return td, nil
	case payloadKindTimeout:
		var p jobdb.TimeoutPayload
		if err := json.Unmarshal(env.Payload, &p); err != nil {
			return td, err
		}
		return td, &jobdb.TimeoutError{Payload: p}
	case payloadKindAppError:
		var p jobdb.AppErrorPayload
		if err := json.Unmarshal(env.Payload, &p); err != nil {
			return td, err
		}
		if err, ok := jobdb.DependencyFailureFromAppError(p); ok {
			return td, err
		}
		if err, ok := jobdb.GoalFailureFromAppError(p); ok {
			return td, err
		}
		return td, &jobdb.AppError{Payload: p}
	case payloadKindSystemError:
		var p jobdb.SystemErrorPayload
		if err := json.Unmarshal(env.Payload, &p); err != nil {
			return td, err
		}
		return td, &jobdb.SystemError{Payload: p}
	default:
		return td, fmt.Errorf("unsupported payload kind %q", env.PayloadKind)
	}
}

func computeInputHash(ctx context.Context, taskData jobdb.TaskData) (string, error) {
	if taskData == nil {
		return "", fmt.Errorf("task data is required for hashing")
	}
	data, err := taskData.GetData()
	if err != nil {
		return "", err
	}
	artifacts, err := taskData.GetArtifacts()
	if err != nil {
		return "", err
	}
	parts := make([]string, 0, len(artifacts))
	for _, art := range artifacts {
		hash, err := art.Sha256(ctx)
		if err != nil {
			return "", err
		}
		parts = append(parts, fmt.Sprintf("%s|%s", art.Name(), hash))
	}
	sort.Strings(parts)
	h := sha256.New()
	_, _ = h.Write(data)
	for _, part := range parts {
		_, _ = h.Write([]byte(part))
	}
	computedHash := fmt.Sprintf("%x", h.Sum(nil))
	slog.Default().Debug("computeInputHash: data being hashed", "hash", computedHash, "dataLength", len(data), "artifactCount", len(artifacts))
	return computedHash, nil
}

func normalizeRetryPolicy(policy jobdb.RetryPolicy) jobdb.RetryPolicy {
	rp := policy
	if rp.MaximumAttempts <= 0 {
		rp.MaximumAttempts = 1
	}
	if rp.BackoffCoefficient == 0 {
		rp.BackoffCoefficient = 1
	}
	return rp
}

func normalizeTimeout(d *jobdb.Duration) *jobdb.Duration {
	if d == nil {
		return nil
	}
	if time.Duration(*d) < 0 {
		return nil
	}
	val := *d
	return &val
}

func normalizeRunPolicy(policy jobdb.RunPolicy) jobdb.RunPolicy {
	p := policy
	p.Retry = normalizeRetryPolicy(p.Retry)
	p.InvocationTimeout = normalizeTimeout(p.InvocationTimeout)
	p.TotalTimeout = normalizeTimeout(p.TotalTimeout)
	return p
}

func computeBackoff(rp jobdb.RetryPolicy, attempt int) time.Duration {
	base := time.Duration(rp.InitialInterval)
	backoff := float64(base)
	if attempt > 1 {
		backoff = float64(base) * math.Pow(rp.BackoffCoefficient, float64(attempt-1))
	}
	dur := time.Duration(backoff)
	maxInterval := time.Duration(rp.MaximumInterval)
	if maxInterval > 0 && dur > maxInterval {
		dur = maxInterval
	}
	if dur < 0 {
		dur = 0
	}
	return dur
}

func normalizePrerequisites(jobKey jobdb.JobKey, prereqs []jobdb.JobPrerequisite) ([]jobdb.JobPrerequisite, []string, error) {
	if len(prereqs) == 0 {
		return nil, nil, nil
	}
	seen := make(map[string]struct{}, len(prereqs))
	normalized := make([]jobdb.JobPrerequisite, 0, len(prereqs))
	waitFor := make([]string, 0, len(prereqs))
	for _, p := range prereqs {
		if strings.TrimSpace(p.JobID) == "" {
			return nil, nil, fmt.Errorf("prerequisite job id is required")
		}
		if p.JobID == jobKey.JobId {
			return nil, nil, fmt.Errorf("prerequisite job id cannot reference self")
		}
		if _, ok := seen[p.JobID]; ok {
			continue
		}
		seen[p.JobID] = struct{}{}
		if p.Condition == "" {
			p.Condition = jobdb.JobPrereqComplete
		}
		switch p.Condition {
		case jobdb.JobPrereqComplete, jobdb.JobPrereqSuccess:
		default:
			return nil, nil, fmt.Errorf("invalid prerequisite condition %q", p.Condition)
		}
		normalized = append(normalized, p)
		waitFor = append(waitFor, p.JobID)
	}
	return normalized, waitFor, nil
}

func extractTaskWaitFromRaw(payloadJSON json.RawMessage) (*taskWait, error) {
	payload, err := decodeJobPayload(payloadJSON)
	if err != nil {
		return nil, err
	}
	return payload.TaskWait, nil
}

func encodeJobPayload(payload jobPayload) ([]byte, error) {
	return runtimecodec.EncodeSchedulerPayload(payload)
}

func decodeJobPayload(raw []byte) (jobPayload, error) {
	return runtimecodec.DecodeSchedulerPayload(raw)
}

func jobExecutionState(raw []byte) jobdb.ExecutionState {
	p, err := decodeJobPayload(raw)
	if err != nil {
		return jobdb.ExecutionState{}
	}
	state := jobdb.ExecutionState{RunPolicy: p.RunPolicy}
	if t := p.TaskWait; t != nil {
		state.TaskWait = &jobdb.TaskWait{InputOrdinal: t.InputStep, OutputOrdinal: t.OutputStep, InputHash: t.InputHash, ResumeJobType: t.Next}
	}
	return state
}

func workerRoute(jobType, taskType string) jobdb.Route {
	return jobdb.Route{JobType: jobType, TaskType: taskType}
}

func metadataForStartChapter(raw json.RawMessage) json.RawMessage {
	if len(bytes.TrimSpace(raw)) == 0 {
		return json.RawMessage(`{}`)
	}
	return append(json.RawMessage(nil), raw...)
}

func jsonObjectsEqual(left json.RawMessage, right json.RawMessage) bool {
	leftNorm, leftErr := normalizeJSONObject(left)
	rightNorm, rightErr := normalizeJSONObject(right)
	if leftErr != nil || rightErr != nil {
		return bytes.Equal(bytes.TrimSpace(left), bytes.TrimSpace(right))
	}
	return bytes.Equal(leftNorm, rightNorm)
}

func normalizeJSONObject(raw json.RawMessage) (json.RawMessage, error) {
	if len(bytes.TrimSpace(raw)) == 0 {
		return json.RawMessage(`{}`), nil
	}
	var value map[string]any
	if err := json.Unmarshal(raw, &value); err != nil {
		return nil, err
	}
	if value == nil {
		value = map[string]any{}
	}
	return json.Marshal(value)
}

func normalizePrereqSlice(prereqs []jobdb.JobPrerequisite) []jobdb.JobPrerequisite {
	if len(prereqs) == 0 {
		return nil
	}
	return append([]jobdb.JobPrerequisite(nil), prereqs...)
}

func runPolicyFromMetadata(raw json.RawMessage) (jobdb.RunPolicy, error) {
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

func attemptFromMetadata(raw json.RawMessage) (int, error) {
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

func compareSubmitStartChapter(jobKey jobdb.JobKey, chapter story.Chapter, jobType string, inputHash string, metadata json.RawMessage, prereqs []jobdb.JobPrerequisite, jobPolicy jobdb.RunPolicy, update *jobdb.ClientPayloadUpdate) error {
	env, err := decodeChapterEnvelope(chapter.Body())
	if err != nil {
		return jobdb.NewExistingJobMismatchError(fmt.Sprintf("job %s start chapter could not be decoded: %v", jobKey, err))
	}
	initial, _, err := clientpayload.Initial(update)
	if err != nil {
		return err
	}
	digest, err := clientpayload.Digest(initial)
	if err != nil {
		return err
	}
	if digest != env.Meta.InitialPayloadDigest {
		return jobdb.NewExistingJobMismatchError("initial client payload differs")
	}
	if env.ChapterType != chapterTypeJobStart {
		return jobdb.NewExistingJobMismatchError(fmt.Sprintf("job %s already exists with chapter type %q at ordinal 0", jobKey, env.ChapterType))
	}
	if env.Meta.TaskType != jobType {
		return jobdb.NewExistingJobMismatchError(fmt.Sprintf("job %s already exists with different job type", jobKey))
	}
	if env.Meta.InputHash != inputHash {
		return jobdb.NewExistingJobMismatchError(fmt.Sprintf("job %s already exists with different input", jobKey))
	}
	if len(bytes.TrimSpace(env.Meta.Metadata)) > 0 && !jsonObjectsEqual(env.Meta.Metadata, metadata) {
		return jobdb.NewExistingJobMismatchError(fmt.Sprintf("job %s already exists with different metadata", jobKey))
	}
	existingPolicy := jobdb.RunPolicy{}
	if env.Meta.RunPolicy != nil {
		existingPolicy = normalizeRunPolicy(*env.Meta.RunPolicy)
	} else {
		existingPolicy = normalizeRunPolicy(existingPolicy)
	}
	if !reflect.DeepEqual(existingPolicy, jobPolicy) {
		return jobdb.NewExistingJobMismatchError(fmt.Sprintf("job %s already exists with different run policy", jobKey))
	}
	if !reflect.DeepEqual(normalizePrereqSlice(env.Meta.Prerequisites), normalizePrereqSlice(prereqs)) {
		return jobdb.NewExistingJobMismatchError(fmt.Sprintf("job %s already exists with different prerequisites", jobKey))
	}
	return nil
}

func fromChapterArtifact(chapterArt chapterartifact.Artifact) jobdb.Artifact {
	return &chapterArtifactAdapter{art: chapterArt}
}

func toChapterArtifact(art jobdb.Artifact) chapterartifact.Artifact {
	if adapter, ok := art.(*chapterArtifactAdapter); ok {
		return adapter.art
	}
	return &jobdbToChapterAdapter{art: art}
}

type chapterArtifactAdapter struct {
	art chapterartifact.Artifact
	key atomic.Value // jobdb.ArtifactKey, owned by value
}

func (a *chapterArtifactAdapter) Name() string { return a.art.Name() }
func (a *chapterArtifactAdapter) Size() int64  { return a.art.SizeBytes() }
func (a *chapterArtifactAdapter) Sha256(ctx context.Context) (string, error) {
	return a.art.Sha256(ctx)
}
func (a *chapterArtifactAdapter) WriteTo(ctx context.Context, w io.Writer) error {
	return a.art.WriteTo(ctx, w)
}
func (a *chapterArtifactAdapter) SaveToFile(ctx context.Context, path string) error {
	return a.art.SaveToFile(ctx, path)
}
func (a *chapterArtifactAdapter) Bytes(ctx context.Context) ([]byte, error) {
	return a.art.Bytes(ctx)
}
func (a *chapterArtifactAdapter) Open() (io.ReadCloser, error) {
	_, rc, err := a.art.ToInput(context.Background())
	return rc, err
}
func (a *chapterArtifactAdapter) ArtifactKey() (jobdb.ArtifactKey, error) {
	if value := a.key.Load(); value != nil {
		return value.(jobdb.ArtifactKey), nil
	}
	return jobdb.ArtifactKey{}, jobdb.ErrArtifactKeyUnavailable
}
func (a *chapterArtifactAdapter) setArtifactKey(key jobdb.ArtifactKey) { a.key.Store(key) }
func (a *chapterArtifactAdapter) Cleanup() error {
	if cleanup, ok := a.art.(interface{ Cleanup() error }); ok {
		return cleanup.Cleanup()
	}
	return nil
}

type jobdbToChapterAdapter struct {
	art jobdb.Artifact
}

func (a *jobdbToChapterAdapter) ID() string          { return "" }
func (a *jobdbToChapterAdapter) Name() string        { return a.art.Name() }
func (a *jobdbToChapterAdapter) ContentType() string { return "application/octet-stream" }
func (a *jobdbToChapterAdapter) SizeBytes() int64    { return a.art.Size() }
func (a *jobdbToChapterAdapter) Sha256(ctx context.Context) (string, error) {
	return a.art.Sha256(ctx)
}
func (a *jobdbToChapterAdapter) WriteTo(ctx context.Context, w io.Writer) error {
	return a.art.WriteTo(ctx, w)
}
func (a *jobdbToChapterAdapter) SaveToFile(ctx context.Context, path string) error {
	return a.art.SaveToFile(ctx, path)
}
func (a *jobdbToChapterAdapter) Bytes(ctx context.Context) ([]byte, error) {
	return a.art.Bytes(ctx)
}
func (a *jobdbToChapterAdapter) ToInput(ctx context.Context) (chapterartifact.Descriptor, io.ReadCloser, error) {
	rc, err := a.art.Open()
	if err != nil {
		return chapterartifact.Descriptor{}, nil, err
	}
	return chapterartifact.Descriptor{
		Name:        a.art.Name(),
		ContentType: "application/octet-stream",
		SizeBytes:   a.art.Size(),
	}, rc, nil
}

func assignArtifactKeys(artifacts []jobdb.Artifact, jobID string, ordinal int64) {
	if jobID == "" || ordinal < 0 {
		return
	}
	for _, art := range artifacts {
		if art == nil || art.Name() == "" {
			continue
		}
		key := jobdb.ArtifactKey{
			JobId:       jobID,
			TaskOrdinal: ordinal,
			Name:        art.Name(),
			SizeBytes:   art.Size(),
		}
		if adapter, ok := art.(*chapterArtifactAdapter); ok {
			// jobdb's private setter cannot be implemented across packages.
			// The adapter's Size is the persisted chapter descriptor size.
			adapter.setArtifactKey(key)
		} else {
			jobdb.AssignArtifactKey(art, key)
		}
	}
}

func cleanupArtifacts(artifacts []jobdb.Artifact, logger *slog.Logger) {
	if logger == nil {
		logger = slog.Default()
	}
	for _, art := range artifacts {
		if art == nil {
			continue
		}
		if err := art.Cleanup(); err != nil {
			logger.Warn("artifact cleanup failed", "name", art.Name(), "error", err)
		}
	}
}

func validateChapterArtifactDescriptors(existing []jobdb.StoredArtifact, computed []jobdb.StoredArtifact) error {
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

type artifactFingerprint struct {
	Name   string
	Digest string
	Size   int64
}

func storyChapterArtifacts(ctx context.Context, chapter story.Chapter) ([]artifactFingerprint, error) {
	if chapter == nil {
		return nil, nil
	}
	out := make([]artifactFingerprint, 0, len(chapter.Artifacts()))
	for _, art := range chapter.Artifacts() {
		if art == nil {
			continue
		}
		digest, err := art.Sha256(ctx)
		if err != nil {
			return nil, err
		}
		out = append(out, artifactFingerprint{Name: art.Name(), Digest: digest, Size: art.SizeBytes()})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, nil
}

func sameStoryChapter(ctx context.Context, left story.Chapter, right story.Chapter) (bool, error) {
	if !bytes.Equal(left.Body(), right.Body()) {
		return false, nil
	}
	leftArtifacts, err := storyChapterArtifacts(ctx, left)
	if err != nil {
		return false, err
	}
	rightArtifacts, err := storyChapterArtifacts(ctx, right)
	if err != nil {
		return false, err
	}
	return reflect.DeepEqual(leftArtifacts, rightArtifacts), nil
}

func completionStatusFromRequest(status string) string {
	switch status {
	case "", "success", "succeeded":
		return "success"
	case "failed_app", "failed_system", "failed_timeout", "cancelled":
		return status
	default:
		return status
	}
}

func isLeaseMutationLost(err error) bool {
	return errors.Is(err, jobdb.ErrExecutionLeaseLost)
}
