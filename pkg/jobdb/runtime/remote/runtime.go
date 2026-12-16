package remote

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/clientpayload"
	"github.com/colony-2/jobdb/pkg/jobdb/internal/exactinput"
	"github.com/colony-2/jobdb/pkg/jobdb/internal/runtimeapi"
)

type Runtime struct {
	legacyListPolling   atomic.Bool
	delegations         *delegationTransport
	configurationLimits jobdb.ConfigurationLimits
	raw                 *runtimeapi.Client
	client              *runtimeapi.ClientWithResponses
}

// Option configures the remote client.
type Option func(*Runtime)

// WithConfigurationLimits sets client-side configuration bounds; use the same
// limits as the server when increasing the defaults.
func WithConfigurationLimits(limits jobdb.ConfigurationLimits) Option {
	return func(r *Runtime) { r.configurationLimits = limits }
}

func New(baseURL string, httpClient *http.Client, options ...Option) (*Runtime, error) {
	delegations := newDelegationTransport(httpClient)
	opts := []runtimeapi.ClientOption{runtimeapi.WithHTTPClient(delegations)}
	raw, err := runtimeapi.NewClient(baseURL, opts...)
	if err != nil {
		return nil, err
	}
	client, err := runtimeapi.NewClientWithResponses(baseURL, opts...)
	if err != nil {
		return nil, err
	}
	runtime := &Runtime{raw: raw, client: client, delegations: delegations}
	for _, option := range options {
		option(runtime)
	}
	return runtime, nil
}

func (r *Runtime) SubmitJob(ctx context.Context, req jobdb.SubmitJobRequest) (jobdb.JobHandle, error) {
	if err := exactinput.Submit(req.Job); err != nil {
		return jobdb.JobHandle{}, err
	}
	if err := r.requireSupersession(ctx, req.Job.Supersede); err != nil {
		return jobdb.JobHandle{}, err
	}
	if req.Job.TenantId == "" {
		return jobdb.JobHandle{}, fmt.Errorf("tenantId is required")
	}
	body, err := submitJobRequestToAPI(ctx, req)
	if err != nil {
		return jobdb.JobHandle{}, err
	}
	if req.Job.JobID != "" {
		resp, err := r.client.PutJobWithResponse(ctx, req.Job.TenantId, req.Job.JobID, body)
		if err != nil {
			return jobdb.JobHandle{}, jobdb.ClassifyRuntimeIO(err, "http_response", nil, nil)
		}
		if resp.StatusCode() != http.StatusOK || resp.JSON200 == nil {
			return jobdb.JobHandle{}, explicitJobCreateError("put job", resp.StatusCode(), resp.Body, resp.JSON409)
		}
		return fromAPIJobHandle(*resp.JSON200)
	}
	resp, err := r.client.SubmitJobWithResponse(ctx, req.Job.TenantId, body)
	if err != nil {
		return jobdb.JobHandle{}, jobdb.ClassifyRuntimeIO(err, "http_response", nil, nil)
	}
	if resp.StatusCode() != http.StatusOK || resp.JSON200 == nil {
		return jobdb.JobHandle{}, responseError("submit job", resp.StatusCode(), resp.Body, nil)
	}
	return fromAPIJobHandle(*resp.JSON200)
}

func submitJobRequestToAPI(ctx context.Context, req jobdb.SubmitJobRequest) (runtimeapi.SubmitJobRequest, error) {
	if err := exactinput.Submit(req.Job); err != nil {
		return runtimeapi.SubmitJobRequest{}, err
	}
	if err := jobdb.ValidateIdentifier(req.Job.JobType); err != nil {
		return runtimeapi.SubmitJobRequest{}, err
	}
	data, err := taskDataToAPIWrite(ctx, jobdb.TaskData(req.Job.Data))
	if err != nil {
		return runtimeapi.SubmitJobRequest{}, err
	}
	metadata, err := metadataJSONToAPI(req.Job.Metadata)
	if err != nil {
		return runtimeapi.SubmitJobRequest{}, err
	}
	runPolicy, err := runPolicyToAPI(req.Job.RunPolicy)
	if err != nil {
		return runtimeapi.SubmitJobRequest{}, err
	}
	return runtimeapi.SubmitJobRequest{
		Job: runtimeapi.SubmitJob{Supersede: stringPtrOrNil(req.Job.Supersede), Cell: req.Job.Cell, CellRepo: stringPtrOrNil(req.Job.CellRepo), Dependencies: dependenciesToAPI(req.Job.Dependencies),
			ClientPayloadUpdate: req.Job.ClientPayloadUpdate,
			AvailableAt:         cloneTime(req.Job.AvailableAt),
			Data:                data,
			JobType:             req.Job.JobType,
			Metadata:            metadata,
			Prerequisites:       toAPIPrerequisites(req.Job.Prerequisites),
			RunPolicy:           runPolicy,
			Schema:              jobSchemaSelectorToAPI(req.Job.Schema),
		},
		RequestTime: timePtr(req.RequestTime),
		WorkerId:    stringPtrOrNil(req.WorkerID),
	}, nil
}

func (r *Runtime) SubmitRestartJob(ctx context.Context, req jobdb.SubmitRestartJobRequest) (jobdb.JobHandle, error) {
	if err := exactinput.Restart(req.Job); err != nil {
		return jobdb.JobHandle{}, err
	}
	if err := r.requireSupersession(ctx, req.Job.Supersede); err != nil {
		return jobdb.JobHandle{}, err
	}
	if req.Job.PriorJobKey.TenantId == "" {
		return jobdb.JobHandle{}, fmt.Errorf("prior job tenantId is required")
	}
	body, err := submitRestartJobRequestToAPI(ctx, req)
	if err != nil {
		return jobdb.JobHandle{}, err
	}
	if req.Job.JobID != "" {
		resp, err := r.client.PutRestartJobWithResponse(ctx, req.Job.PriorJobKey.TenantId, req.Job.JobID, body)
		if err != nil {
			return jobdb.JobHandle{}, jobdb.ClassifyRuntimeIO(err, "http_response", nil, nil)
		}
		if resp.StatusCode() != http.StatusOK || resp.JSON200 == nil {
			return jobdb.JobHandle{}, explicitJobCreateError("put restart job", resp.StatusCode(), resp.Body, resp.JSON409)
		}
		return fromAPIJobHandle(*resp.JSON200)
	}
	resp, err := r.client.SubmitRestartJobWithResponse(ctx, req.Job.PriorJobKey.TenantId, body)
	if err != nil {
		return jobdb.JobHandle{}, jobdb.ClassifyRuntimeIO(err, "http_response", nil, nil)
	}
	if resp.StatusCode() != http.StatusOK || resp.JSON200 == nil {
		return jobdb.JobHandle{}, responseError("submit restart job", resp.StatusCode(), resp.Body, nil)
	}
	return fromAPIJobHandle(*resp.JSON200)
}

func submitRestartJobRequestToAPI(ctx context.Context, req jobdb.SubmitRestartJobRequest) (runtimeapi.SubmitRestartJobRequest, error) {
	body := runtimeapi.SubmitRestartJobRequest{
		RequestId: stringPtrOrNil(req.RequestID),
		Job: runtimeapi.SubmitRestartJob{Supersede: stringPtrOrNil(req.Job.Supersede), Cell: req.Job.Cell, CellRepo: stringPtrOrNil(req.Job.CellRepo), ShareGoal: &req.Job.ShareGoal, Dependencies: dependenciesToAPI(req.Job.Dependencies),
			ClientPayloadUpdate: req.Job.ClientPayloadUpdate,
			LastStepToKeep:      req.Job.LastStepToKeep,
			PriorJobKey:         toAPIJobKey(req.Job.PriorJobKey),
			Prerequisites:       toAPIPrerequisites(req.Job.Prerequisites),
			Schema:              jobSchemaSelectorToAPI(req.Job.Schema),
		},
		RequestTime: timePtr(req.RequestTime),
		WorkerId:    stringPtrOrNil(req.WorkerID),
	}
	if req.Job.ExecutionRestart != nil {
		body.Job.ExecutionRestart = &runtimeapi.ExecutionRestart{ScopeId: req.Job.ExecutionRestart.ScopeID}
		if len(req.Job.ExecutionRestart.Payload) > 0 {
			payload, err := applicationPayloadRequired(req.Job.ExecutionRestart.Payload)
			if err != nil {
				return body, err
			}
			body.Job.ExecutionRestart.Payload = &payload
		}
	}
	if req.Job.ExtraTaskInput != nil {
		input, err := taskDataToAPIWrite(ctx, req.Job.ExtraTaskInput)
		if err != nil {
			return runtimeapi.SubmitRestartJobRequest{}, err
		}
		body.Job.ExtraTaskInput = &input
	}
	if req.Job.ExtraTaskOutput != nil {
		output, err := taskDataToAPIWrite(ctx, req.Job.ExtraTaskOutput)
		if err != nil {
			return runtimeapi.SubmitRestartJobRequest{}, err
		}
		body.Job.ExtraTaskOutput = &output
	}
	return body, nil
}

func (r *Runtime) CancelJob(ctx context.Context, req jobdb.CancelJobRequest) error {
	if err := r.requireSupersession(ctx, req.Superseded); err != nil {
		return err
	}
	resp, err := r.client.CancelJobWithResponse(ctx, req.JobKey.TenantId, req.JobKey.JobId, runtimeapi.CancelJobRequest{
		Superseded: stringPtrOrNil(req.Superseded),
		Reason:     stringPtrOrNil(req.Reason),
		WorkerId:   stringPtrOrNil(req.WorkerID),
	})
	if err != nil {
		return err
	}
	if resp.StatusCode() == http.StatusNoContent {
		return nil
	}
	return responseError("cancel job", resp.StatusCode(), resp.Body, jobdb.ErrJobNotFound)
}

func (r *Runtime) PollWork(ctx context.Context, req jobdb.PollWorkRequest) ([]jobdb.ExecutionLease, error) {
	if req.TenantId == "" {
		return nil, fmt.Errorf("tenantId is required for PollWork")
	}
	return r.pollWorkOnce(ctx, req)
}

func (r *Runtime) pollWorkOnce(ctx context.Context, req jobdb.PollWorkRequest) ([]jobdb.ExecutionLease, error) {
	for _, route := range req.Routes {
		if err := route.Validate(); err != nil {
			return nil, err
		}
	}
	metadataEquals, err := metadataPredicatesToAPI(predicatesFilter(req.MetadataEquals))
	if err != nil {
		return nil, err
	}
	body := runtimeapi.PollWorkRequest{CellNames: optionalCellNames(req.CellNames),
		TenantId:       req.TenantId,
		WorkerId:       req.WorkerID,
		Routes:         routesToAPI(req.Routes),
		Limit:          req.Limit,
		LongPollUntil:  r.longPollDeadline(req.LongPollUntil),
		LeaseDuration:  toAPIDurationPointer(req.LeaseDuration),
		MetadataEquals: metadataEquals,
	}
	resp, err := r.client.PollWorkWithResponse(ctx, body)
	if err != nil {
		return nil, jobdb.ClassifyRuntimeIO(err, "http_response", nil, nil)
	}
	if resp.StatusCode() != http.StatusOK || resp.JSON200 == nil {
		return nil, responseError("poll work", resp.StatusCode(), resp.Body, nil)
	}
	out := make([]jobdb.ExecutionLease, 0, len(resp.JSON200.Leases))
	for _, lease := range resp.JSON200.Leases {
		converted, err := r.executionLeaseFromAPI(lease)
		if err != nil {
			return nil, err
		}
		out = append(out, converted)
	}
	return out, nil
}

func (r *Runtime) GetJobLease(ctx context.Context, req jobdb.GetJobLeaseRequest) (jobdb.ExecutionLease, error) {
	for _, route := range req.Routes {
		if err := route.Validate(); err != nil {
			return nil, err
		}
	}
	resp, err := r.client.GetJobLeaseWithResponse(ctx, req.JobKey.TenantId, req.JobKey.JobId, runtimeapi.GetJobLeaseRequest{
		Routes:        routesToAPI(req.Routes),
		LeaseDuration: toAPIDurationPointer(req.LeaseDuration),
		WorkerId:      stringPtrOrNil(req.WorkerID),
	})
	if err != nil {
		return nil, err
	}
	if resp.StatusCode() != http.StatusOK || resp.JSON200 == nil {
		return nil, responseError("get job lease", resp.StatusCode(), resp.Body, nil)
	}
	if resp.JSON200.Lease == nil {
		return nil, nil
	}
	return r.executionLeaseFromAPI(*resp.JSON200.Lease)
}

func (r *Runtime) CompleteTaskIfWaiting(ctx context.Context, req jobdb.CompleteTaskIfWaitingRequest) error {
	if err := req.Route.Validate(); err != nil {
		return err
	}
	if req.Route.TaskType == "" {
		return fmt.Errorf("task route required")
	}
	data, err := taskDataToAPIWrite(ctx, req.Data)
	if err != nil {
		return err
	}
	body := runtimeapi.CommitChapterIfWaitingRequest{
		Route:         runtimeapi.Route(req.Route),
		Data:          data,
		InputHash:     stringPtrOrNil(req.InputHash),
		InputOrdinal:  int64Ptr(req.InputOrdinal),
		OutputOrdinal: int64Ptr(req.OutputOrdinal),
		ResumeJobType: stringPtrOrNil(req.ResumeJobType),
	}
	resp, err := r.client.CommitChapterIfWaitingWithResponse(ctx, req.JobKey.TenantId, req.JobKey.JobId, req.OutputOrdinal, body)
	if err != nil {
		return jobdb.ClassifyRuntimeIO(err, "complete_task_if_waiting", &req.JobKey, &req.OutputOrdinal)
	}
	if resp.StatusCode() == http.StatusNoContent {
		return nil
	}
	return responseErrorWithConflict("complete task if waiting", resp.StatusCode(), resp.Body, jobdb.ErrJobNotFound, jobdb.ErrConflict, &req.JobKey, &req.OutputOrdinal)
}

func (r *Runtime) GetJob(ctx context.Context, jobKey jobdb.JobKey) (jobdb.JobInfo, error) {
	resp, err := r.client.GetJobWithResponse(ctx, jobKey.TenantId, jobKey.JobId)
	if err != nil {
		return jobdb.JobInfo{}, jobdb.ClassifyRuntimeIO(err, "get_job", &jobKey, nil)
	}
	if resp.StatusCode() != http.StatusOK || resp.JSON200 == nil {
		return jobdb.JobInfo{}, responseErrorAt("get job", resp.StatusCode(), resp.Body, jobdb.ErrJobNotFound, &jobKey, nil)
	}
	return jobInfoFromAPI(r, jobKey, *resp.JSON200)
}

func (r *Runtime) ListJobs(ctx context.Context, req jobdb.ListJobsRequest) (jobdb.ListJobsResponse, error) {
	if err := req.ValidateRoutes(); err != nil {
		return jobdb.ListJobsResponse{}, err
	}
	if len(req.TenantIds) != 1 || req.TenantIds[0] == "" {
		return jobdb.ListJobsResponse{}, fmt.Errorf("exactly one tenantId is required")
	}
	metadataPredicates, err := metadataPredicatesToAPI(req.MetadataFilter)
	if err != nil {
		return jobdb.ListJobsResponse{}, err
	}
	body := runtimeapi.ListJobsRequest{CellNames: optionalCellNames(req.CellNames), GoalIds: &req.GoalIDs,
		IncludeHidden:      &req.IncludeHidden,
		CreatedAfter:       req.CreatedAfter,
		CreatedBefore:      req.CreatedBefore,
		MetadataPredicates: metadataPredicates,
		PageToken:          stringPtrOrNil(req.PageToken),
		PageSize:           intPtr(req.PageSize),
	}
	if !r.legacyListPolling.Load() {
		body.LongPollUntil = r.longPollDeadline(req.LongPollUntil)
	}
	if len(req.ParentJobIDs) > 0 {
		parentJobIDs := append([]string(nil), req.ParentJobIDs...)
		body.ParentJobIds = &parentJobIDs
	}
	if req.RootOnly {
		body.RootOnly = &req.RootOnly
	}
	if len(req.JobKeys) > 0 {
		jobKeys := make([]runtimeapi.JobKey, 0, len(req.JobKeys))
		for _, jobKey := range req.JobKeys {
			jobKeys = append(jobKeys, toAPIJobKey(jobKey))
		}
		body.JobKeys = &jobKeys
	}
	if len(req.JobTasks) > 0 {
		jobTasks := make([]runtimeapi.JobTaskFilter, 0, len(req.JobTasks))
		for _, task := range req.JobTasks {
			jobTasks = append(jobTasks, runtimeapi.JobTaskFilter{
				JobType:  task.JobType,
				TaskType: task.TaskType,
			})
		}
		body.JobTasks = &jobTasks
	}
	if len(req.AvailableRoutes) > 0 {
		routes := routesToAPI(req.AvailableRoutes)
		body.AvailableRoutes = &routes
	}
	if len(req.AppendKeys) > 0 {
		body.AppendKeys = &req.AppendKeys
	}
	if len(req.JobTypes) > 0 {
		jobTypes := append([]string(nil), req.JobTypes...)
		body.JobTypes = &jobTypes
	}
	if len(req.Statuses) > 0 {
		statuses := make([]runtimeapi.JobStatus, 0, len(req.Statuses))
		for _, status := range req.Statuses {
			statuses = append(statuses, runtimeapi.JobStatus(status))
		}
		body.Statuses = &statuses
	}
	if len(req.Stores) > 0 {
		stores := make([]runtimeapi.JobStore, 0, len(req.Stores))
		for _, store := range req.Stores {
			stores = append(stores, runtimeapi.JobStore(store))
		}
		body.Stores = &stores
	}

	resp, err := r.client.ListJobsWithResponse(ctx, req.TenantIds[0], body)
	if err == nil && body.LongPollUntil != nil && resp.StatusCode() == http.StatusBadRequest {
		body.LongPollUntil = nil
		fallback, fallbackErr := r.client.ListJobsWithResponse(ctx, req.TenantIds[0], body)
		if fallbackErr == nil && fallback.StatusCode() == http.StatusOK && fallback.JSON200 != nil {
			r.legacyListPolling.Store(true)
			resp = fallback
		}
	}
	if err != nil {
		return jobdb.ListJobsResponse{}, jobdb.ClassifyRuntimeIO(err, "http_response", nil, nil)
	}
	if resp.StatusCode() != http.StatusOK || resp.JSON200 == nil {
		return jobdb.ListJobsResponse{}, responseError("list jobs", resp.StatusCode(), resp.Body, nil)
	}
	out := jobdb.ListJobsResponse{
		NextPageToken: stringValue(resp.JSON200.NextPageToken),
	}
	for _, job := range resp.JSON200.Jobs {
		converted, err := jobSummaryFromAPI(job)
		if err != nil {
			return jobdb.ListJobsResponse{}, err
		}
		out.Jobs = append(out.Jobs, converted)
	}
	return out, nil
}

func (r *Runtime) longPollDeadline(until *time.Time) *time.Time {
	if until == nil {
		return nil
	}
	if timeout := r.delegations.original.Timeout; timeout > 0 {
		margin := min(100*time.Millisecond, timeout/5)
		if cap := time.Now().Add(timeout - margin); cap.Before(*until) {
			return &cap
		}
	}
	return until
}

func (r *Runtime) RegisterJobSchema(ctx context.Context, req jobdb.RegisterJobSchemaRequest) (jobdb.JobSchemaInfo, error) {
	if req.TenantId == "" {
		return jobdb.JobSchemaInfo{}, fmt.Errorf("tenantId is required")
	}
	body := runtimeapi.RegisterJobSchemaRequest{
		Schema: runtimeapi.JobSchemaDocument(cloneRawMessage(req.Schema)),
	}
	resp, err := r.client.RegisterJobSchemaWithResponse(ctx, req.TenantId, body)
	if err != nil {
		return jobdb.JobSchemaInfo{}, jobdb.ClassifyRuntimeIO(err, "http_response", nil, nil)
	}
	if resp.StatusCode() != http.StatusOK || resp.JSON200 == nil {
		return jobdb.JobSchemaInfo{}, responseError("register job schema", resp.StatusCode(), resp.Body, jobdb.ErrConflict)
	}
	return jobSchemaInfoFromAPI(*resp.JSON200), nil
}

func (r *Runtime) GetJobSchema(ctx context.Context, key jobdb.JobSchemaKey) (jobdb.JobSchemaInfo, error) {
	if err := key.Validate(); err != nil {
		return jobdb.JobSchemaInfo{}, err
	}
	resp, err := r.client.GetJobSchemaWithResponse(ctx, key.TenantId, runtimeapi.JobSchemaHash(key.SchemaHash))
	if err != nil {
		return jobdb.JobSchemaInfo{}, jobdb.ClassifyRuntimeIO(err, "http_response", nil, nil)
	}
	if resp.StatusCode() != http.StatusOK || resp.JSON200 == nil {
		return jobdb.JobSchemaInfo{}, responseError("get job schema", resp.StatusCode(), resp.Body, jobdb.ErrJobSchemaNotFound)
	}
	return jobSchemaInfoFromAPI(*resp.JSON200), nil
}

func (r *Runtime) ListJobSchemas(ctx context.Context, req jobdb.ListJobSchemasRequest) (jobdb.ListJobSchemasResponse, error) {
	if req.TenantId == "" {
		return jobdb.ListJobSchemasResponse{}, fmt.Errorf("tenantId is required")
	}
	params := &runtimeapi.ListJobSchemasParams{}
	if req.State != "" {
		state := runtimeapi.JobSchemaListState(req.State)
		params.State = &state
	}
	resp, err := r.client.ListJobSchemasWithResponse(ctx, req.TenantId, params)
	if err != nil {
		return jobdb.ListJobSchemasResponse{}, jobdb.ClassifyRuntimeIO(err, "http_response", nil, nil)
	}
	if resp.StatusCode() != http.StatusOK || resp.JSON200 == nil {
		return jobdb.ListJobSchemasResponse{}, responseError("list job schemas", resp.StatusCode(), resp.Body, nil)
	}
	out := jobdb.ListJobSchemasResponse{
		Schemas: make([]jobdb.JobSchemaInfo, 0, len(resp.JSON200.Schemas)),
	}
	for _, schema := range resp.JSON200.Schemas {
		out.Schemas = append(out.Schemas, jobSchemaInfoFromAPI(schema))
	}
	return out, nil
}

func (r *Runtime) ArchiveJobSchema(ctx context.Context, key jobdb.JobSchemaKey) (jobdb.JobSchemaInfo, error) {
	if err := key.Validate(); err != nil {
		return jobdb.JobSchemaInfo{}, err
	}
	resp, err := r.client.ArchiveJobSchemaWithResponse(ctx, key.TenantId, runtimeapi.JobSchemaHash(key.SchemaHash))
	if err != nil {
		return jobdb.JobSchemaInfo{}, jobdb.ClassifyRuntimeIO(err, "http_response", nil, nil)
	}
	if resp.StatusCode() != http.StatusOK || resp.JSON200 == nil {
		return jobdb.JobSchemaInfo{}, responseError("archive job schema", resp.StatusCode(), resp.Body, jobdb.ErrJobSchemaNotFound)
	}
	return jobSchemaInfoFromAPI(*resp.JSON200), nil
}

func (r *Runtime) GetChapter(ctx context.Context, ref jobdb.ChapterRef) (jobdb.Chapter, error) {
	if ref.LeaseID != "" || ref.LeaseToken != "" {
		return r.getDelegatedChapter(ctx, ref)
	}
	resp, err := r.client.GetChapterWithResponse(ctx, ref.JobKey.TenantId, ref.JobKey.JobId, ref.Ordinal)
	if err != nil {
		return jobdb.Chapter{}, jobdb.ClassifyRuntimeIO(err, "get_chapter", &ref.JobKey, &ref.Ordinal)
	}
	if resp.StatusCode() != http.StatusOK || resp.JSON200 == nil {
		return jobdb.Chapter{}, responseErrorAt("get chapter", resp.StatusCode(), resp.Body, jobdb.ErrChapterNotFound, &ref.JobKey, &ref.Ordinal)
	}
	ch, err := fromAPIStoredChapter(*resp.JSON200)
	return ch, jobdb.ClassifyExecutionInfrastructure(err, jobdb.ExecutionInfrastructureDurableDecode, "decode_chapter_response", &ref.JobKey, &ref.Ordinal)
}

func (r *Runtime) ListChapters(ctx context.Context, req jobdb.ListChaptersRequest) ([]jobdb.Chapter, error) {
	if req.LeaseID != "" || req.LeaseToken != "" {
		return r.listDelegatedChapters(ctx, req)
	}
	params := &runtimeapi.ListChaptersParams{
		StartOrdinal: req.StartOrdinal,
	}
	if req.EndOrdinal != nil {
		end := runtimeapi.EndOrdinal(*req.EndOrdinal)
		params.EndOrdinal = &end
	}
	resp, err := r.client.ListChaptersWithResponse(ctx, req.JobKey.TenantId, req.JobKey.JobId, params)
	if err != nil {
		return nil, jobdb.ClassifyRuntimeIO(err, "list_chapters", &req.JobKey, nil)
	}
	if resp.StatusCode() != http.StatusOK || resp.JSON200 == nil {
		return nil, responseErrorAt("list chapters", resp.StatusCode(), resp.Body, jobdb.ErrChapterNotFound, &req.JobKey, nil)
	}
	out := make([]jobdb.Chapter, 0, len(resp.JSON200.Chapters))
	for _, chapter := range resp.JSON200.Chapters {
		converted, err := fromAPIStoredChapter(chapter)
		if err != nil {
			n := int64(chapter.Ordinal)
			return nil, jobdb.ClassifyExecutionInfrastructure(err, jobdb.ExecutionInfrastructureDurableDecode, "decode_chapter_response", &req.JobKey, &n)
		}
		out = append(out, converted)
	}
	return out, nil
}

func (r *Runtime) PutChapter(ctx context.Context, req jobdb.PutChapterRequest) error {
	// Delegated writes retain their existing server-side authorization precedence.
	if !isDelegationToken(req.LeaseToken) {
		var record []byte
		switch body := req.Chapter.Body.(type) {
		case jobdb.ExecutionChapter:
			record = body.Record
		case *jobdb.ExecutionChapter:
			if body != nil {
				record = body.Record
			}
		}
		if record != nil {
			if _, err := jobdb.DecodeExecutionRecord(record); err != nil {
				return err
			}
		}
	}
	if req.LeaseID == "" {
		return fmt.Errorf("leaseId is required")
	}
	if req.LeaseToken == "" {
		return fmt.Errorf("leaseToken is required")
	}
	body, err := runtimeChapterToAddRequest(ctx, req.Chapter, req.ArtifactUploads)
	if err != nil {
		return err
	}
	ctx = withRequestInfrastructureSource(ctx, req.Ref.JobKey, &req.Ref.Ordinal)
	resp, err := r.client.AddChapterWithLeaseWithResponse(
		ctx,
		req.Ref.JobKey.TenantId,
		req.Ref.JobKey.JobId,
		req.LeaseID,
		&runtimeapi.AddChapterWithLeaseParams{XJobDBLeaseToken: req.LeaseToken},
		body,
	)
	if err != nil {
		return jobdb.ClassifyRuntimeIO(err, "put_chapter", &req.Ref.JobKey, &req.Ref.Ordinal)
	}
	if resp.StatusCode() == http.StatusNoContent {
		return nil
	}
	return responseErrorWithConflict("put chapter", resp.StatusCode(), resp.Body, jobdb.ErrJobNotFound, jobdb.ErrConflict, &req.Ref.JobKey, &req.Ref.Ordinal)
}

func (r *Runtime) OpenArtifact(ctx context.Context, ref jobdb.ArtifactRef) (jobdb.ArtifactReader, error) {
	resp, err := r.raw.OpenArtifact(ctx, ref.JobKey.TenantId, ref.JobKey.JobId, ref.Ordinal, ref.Name)
	if err != nil {
		return nil, jobdb.ClassifyRuntimeIO(err, "open_artifact", &ref.JobKey, &ref.Ordinal)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		return nil, responseErrorAt("open artifact", resp.StatusCode, body, nil, &ref.JobKey, &ref.Ordinal)
	}
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, jobdb.ClassifyRuntimeIO(err, "read_artifact_response", &ref.JobKey, &ref.Ordinal)
	}
	return &remoteArtifactReader{
		name: ref.Name,
		size: int64(len(body)),
		body: body,
	}, nil
}

type remoteExecutionLease struct {
	cell           jobdb.ResolvedCell
	delegation     *jobdb.DelegationInfo
	workerID       string
	expiresAt      time.Time
	runtime        *Runtime
	leaseID        string
	jobKey         jobdb.JobKey
	route          jobdb.Route
	schemaHash     string
	clientPayload  json.RawMessage
	clientRevision int64
	state          jobdb.ExecutionState
	mu             sync.RWMutex
	leaseToken     string
}

func (l *remoteExecutionLease) LeaseID() string { return l.leaseID }
func (l *remoteExecutionLease) Job() jobdb.JobHandle {
	return l.cell.Handle(l.jobKey)
}
func (l *remoteExecutionLease) Route() jobdb.Route { return l.route }
func (l *remoteExecutionLease) LeaseSchemaHash() string {
	return l.schemaHash
}
func (l *remoteExecutionLease) StopKeepAlive() {}
func (l *remoteExecutionLease) LeaseToken() string {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.leaseToken
}
func (l *remoteExecutionLease) ClientPayload() json.RawMessage {
	return cloneRawMessage(l.clientPayload)
}
func (l *remoteExecutionLease) ClientPayloadRevision() int64 { return l.clientRevision }
func (l *remoteExecutionLease) ExecutionState() jobdb.ExecutionState {
	return jobdb.CloneExecutionState(l.state)
}
func (l *remoteExecutionLease) KeepAlive(ctx context.Context) error {
	response, err := l.requestRenewal(ctx, "keep_alive")
	if err != nil {
		return err
	}
	// Legacy servers return only a token. Full snapshots must validate before
	// updating the credentials or expiry of the existing lease.
	token := response.LeaseToken
	var expiry time.Time
	if response.Lease != nil {
		next, err := l.renewedSnapshot(response, "keep_alive")
		if err != nil {
			return err
		}
		token = next.(interface{ LeaseToken() string }).LeaseToken()
		expiry = next.LeaseExpiry()
	} else if token == "" {
		return l.renewalError("keep_alive", LeasePhaseSnapshot, LeaseFailureSnapshot, http.StatusOK, jobdb.ErrExecutionLeaseLost)
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.leaseToken = token
	if !expiry.IsZero() {
		l.expiresAt = expiry
	}
	return nil
}

func (l *remoteExecutionLease) Complete(ctx context.Context, req jobdb.CompleteExecutionRequest) error {
	if l.delegation != nil {
		return jobdb.ErrLeasePermissionDenied
	}
	if req.Chapter == nil {
		return fmt.Errorf("complete lease requires final chapter")
	}
	chapterWrite, err := runtimeChapterToAddRequest(ctx, *req.Chapter, req.ArtifactUploads)
	if err != nil {
		return err
	}
	body := runtimeapi.CompleteExecutionRequest{
		ClientPayloadUpdate: req.ClientPayloadUpdate,
		Status:              req.Status,
		Detail:              stringPtrOrNil(req.Detail),
		Chapter:             chapterWrite.Chapter,
		ArtifactUploads:     chapterWrite.ArtifactUploads,
	}
	ctx = withRequestInfrastructureSource(ctx, l.jobKey, &req.Chapter.Ordinal)
	resp, err := l.runtime.client.CompleteJobWithLeaseWithResponse(
		ctx,
		l.jobKey.TenantId,
		l.jobKey.JobId,
		l.leaseID,
		&runtimeapi.CompleteJobWithLeaseParams{XJobDBLeaseToken: l.LeaseToken()},
		body,
	)
	if err != nil {
		return jobdb.ClassifyRuntimeIO(err, "complete", &l.jobKey, &req.Chapter.Ordinal)
	}
	if resp.StatusCode() == http.StatusNoContent {
		return nil
	}
	return responseErrorAt("complete job with lease", resp.StatusCode(), resp.Body, jobdb.ErrExecutionLeaseLost, &l.jobKey, &req.Chapter.Ordinal)
}

func optionalArtifactWrites(items []runtimeapi.ArtifactWrite) *[]runtimeapi.ArtifactWrite {
	if len(items) == 0 {
		return nil
	}
	out := append([]runtimeapi.ArtifactWrite(nil), items...)
	return &out
}

func (l *remoteExecutionLease) Reschedule(ctx context.Context, req jobdb.RescheduleExecutionRequest) error {
	if err := jobdb.ValidateDependencyReschedule(req); err != nil {
		return err
	}
	if req.DependencyWait != nil {
		// Verify the read contract before an older server could silently discard a
		// structured wait and release this lease as ordinary ready work.
		_, err := l.runtime.GetDependencyWait(ctx, jobdb.DependencyWaitKey{JobKey: l.jobKey, WaitID: req.DependencyWait.WaitID})
		if err != nil && !errors.Is(err, jobdb.ErrDependencyWaitNotFound) {
			return err
		}
	}

	if l.delegation != nil {
		return jobdb.ErrLeasePermissionDenied
	}
	task, err := jobdb.RescheduleTaskWait(req.NextRoute, req.TaskWait)
	if err != nil {
		return err
	}
	if err := jobdb.ValidateAlternateRoute(req.AlternateRoute, req.AlternateAfter, task); err != nil {
		return err
	}
	body := runtimeapi.RescheduleExecutionRequest{DependencyWait: req.DependencyWait,
		AlternateAfter:      toAPIStdDurationValue(req.AlternateAfter),
		AlternateRoute:      routePtrToAPI(req.AlternateRoute),
		NextRoute:           runtimeapi.Route(req.NextRoute),
		TaskWait:            taskWaitToAPI(req.TaskWait),
		ClientPayloadUpdate: req.ClientPayloadUpdate,
		WaitUntil:           req.WaitUntil,
	}
	if len(req.WaitForJobIDs) > 0 {
		waitFor := append([]string(nil), req.WaitForJobIDs...)
		body.WaitForJobIds = &waitFor
	}
	resp, err := l.runtime.client.RescheduleJobWithLeaseWithResponse(
		ctx,
		l.jobKey.TenantId,
		l.jobKey.JobId,
		l.leaseID,
		&runtimeapi.RescheduleJobWithLeaseParams{XJobDBLeaseToken: l.LeaseToken()},
		body,
	)
	if err != nil {
		return jobdb.ClassifyRuntimeIO(err, "reschedule", &l.jobKey, nil)
	}
	if resp.StatusCode() == http.StatusNoContent {
		return nil
	}
	return responseErrorAt("reschedule job with lease", resp.StatusCode(), resp.Body, jobdb.ErrExecutionLeaseLost, &l.jobKey, nil)
}

func (l *remoteExecutionLease) SubmitJob(ctx context.Context, req jobdb.SubmitJobRequest) (jobdb.JobHandle, error) {
	if err := exactinput.Submit(req.Job); err != nil {
		return jobdb.JobHandle{}, err
	}
	if req.Job.Supersede != "" {
		return jobdb.JobHandle{}, jobdb.ErrLeasePermissionDenied
	}
	body, err := submitJobRequestToAPI(ctx, req)
	if err != nil {
		return jobdb.JobHandle{}, err
	}
	if req.Job.JobID != "" {
		resp, err := l.runtime.client.PutJobWithLeaseWithResponse(
			ctx,
			l.jobKey.TenantId,
			l.jobKey.JobId,
			l.leaseID,
			req.Job.JobID,
			&runtimeapi.PutJobWithLeaseParams{XJobDBLeaseToken: l.LeaseToken()},
			body,
		)
		if err != nil {
			return jobdb.JobHandle{}, err
		}
		if resp.StatusCode() != http.StatusOK || resp.JSON200 == nil {
			return jobdb.JobHandle{}, explicitLeaseJobCreateError("put child job", resp.StatusCode(), resp.Body, resp.JSON409)
		}
		return fromAPIJobHandle(*resp.JSON200)
	}
	resp, err := l.runtime.client.SubmitJobWithLeaseWithResponse(
		ctx,
		l.jobKey.TenantId,
		l.jobKey.JobId,
		l.leaseID,
		&runtimeapi.SubmitJobWithLeaseParams{XJobDBLeaseToken: l.LeaseToken()},
		body,
	)
	if err != nil {
		return jobdb.JobHandle{}, err
	}
	if resp.StatusCode() != http.StatusOK || resp.JSON200 == nil {
		return jobdb.JobHandle{}, responseError("submit child job", resp.StatusCode(), resp.Body, jobdb.ErrExecutionLeaseLost)
	}
	return fromAPIJobHandle(*resp.JSON200)
}

func (l *remoteExecutionLease) SubmitRestartJob(ctx context.Context, req jobdb.SubmitRestartJobRequest) (jobdb.JobHandle, error) {
	if err := exactinput.Restart(req.Job); err != nil {
		return jobdb.JobHandle{}, err
	}
	if req.Job.Supersede != "" {
		return jobdb.JobHandle{}, jobdb.ErrLeasePermissionDenied
	}
	if l.delegation != nil {
		return jobdb.JobHandle{}, jobdb.ErrLeasePermissionDenied
	}
	body, err := submitRestartJobRequestToAPI(ctx, req)
	if err != nil {
		return jobdb.JobHandle{}, err
	}
	if req.Job.JobID != "" {
		resp, err := l.runtime.client.PutRestartJobWithLeaseWithResponse(
			ctx,
			l.jobKey.TenantId,
			l.jobKey.JobId,
			l.leaseID,
			req.Job.JobID,
			&runtimeapi.PutRestartJobWithLeaseParams{XJobDBLeaseToken: l.LeaseToken()},
			body,
		)
		if err != nil {
			return jobdb.JobHandle{}, err
		}
		if resp.StatusCode() != http.StatusOK || resp.JSON200 == nil {
			return jobdb.JobHandle{}, explicitLeaseJobCreateError("put child restart job", resp.StatusCode(), resp.Body, resp.JSON409)
		}
		return fromAPIJobHandle(*resp.JSON200)
	}
	resp, err := l.runtime.client.SubmitRestartJobWithLeaseWithResponse(
		ctx,
		l.jobKey.TenantId,
		l.jobKey.JobId,
		l.leaseID,
		&runtimeapi.SubmitRestartJobWithLeaseParams{XJobDBLeaseToken: l.LeaseToken()},
		body,
	)
	if err != nil {
		return jobdb.JobHandle{}, err
	}
	if resp.StatusCode() != http.StatusOK || resp.JSON200 == nil {
		return jobdb.JobHandle{}, responseError("submit child restart job", resp.StatusCode(), resp.Body, jobdb.ErrExecutionLeaseLost)
	}
	return fromAPIJobHandle(*resp.JSON200)
}

func (r *Runtime) executionLeaseFromAPI(lease runtimeapi.ExecutionLease) (jobdb.ExecutionLease, error) {
	if _, err := fromAPIJobHandle(lease.Job); err != nil {
		return nil, err
	}
	state, err := executionStateFromAPI(lease.ExecutionState)
	if err != nil {
		return nil, err
	}
	revision, err := payloadRevision(lease.ClientPayloadRevision)
	if err != nil {
		return nil, err
	}
	return &remoteExecutionLease{
		cell:          jobdb.ResolvedCell{Cell: lease.Job.Cell, CellID: lease.Job.CellId, CellRepo: lease.Job.CellRepo},
		delegation:    lease.Delegation,
		runtime:       r,
		leaseID:       lease.LeaseId,
		jobKey:        fromAPIJobKey(lease.Job.JobKey),
		route:         jobdb.Route(lease.Route),
		schemaHash:    stringValue(lease.SchemaHash),
		clientPayload: cloneRawMessage(lease.ClientPayload), clientRevision: revision, state: state,
		leaseToken: lease.LeaseToken,
		workerID:   stringValue(lease.WorkerId), expiresAt: timeValue(lease.ExpiresAt),
	}, nil
}

type remoteArtifactReader struct {
	name string
	size int64
	body []byte
}

func (r *remoteArtifactReader) Open() (io.ReadCloser, error) {
	return io.NopCloser(bytes.NewReader(append([]byte(nil), r.body...))), nil
}

func (r *remoteArtifactReader) Size() int64 { return r.size }

func (r *remoteArtifactReader) Name() string { return r.name }

func toAPIPrerequisites(prereqs []jobdb.JobPrerequisite) *[]runtimeapi.JobPrerequisite {
	if len(prereqs) == 0 {
		return nil
	}
	out := make([]runtimeapi.JobPrerequisite, 0, len(prereqs))
	for _, prereq := range prereqs {
		out = append(out, runtimeapi.JobPrerequisite{
			Condition: runtimeapi.JobPrerequisiteCondition(prereq.Condition),
			JobId:     prereq.JobID,
		})
	}
	return &out
}

func cellResponseError(status int, body []byte) error {
	var cellError struct{ Code string }
	if json.Unmarshal(body, &cellError) == nil {
		switch cellError.Code {
		case "invalid_request", "forbidden", "not_found", "cell_repo_mismatch", "cell_conflict", "cell_retired", "cell_busy", "request_conflict", "precondition_failed", "precondition_required", "invalid_page_token", "job_supersession_unsupported":
			return &jobdb.CellError{Code: cellError.Code, Status: status}
		}
	}
	return nil
}

func responseError(operation string, status int, body []byte, sentinel error) error {
	return responseErrorAt(operation, status, body, sentinel, nil, nil)
}

// Request context belongs to locally constructed fallbacks only. A valid typed
// server error may identify a different source, or explicitly leave it unknown.
func responseErrorAt(operation string, status int, body []byte, sentinel error, key *jobdb.JobKey, ordinal *int64) error {
	if err := projectBodyError(body); err != nil {
		return err
	}
	if status == http.StatusInternalServerError {
		if err := infrastructureResponseError(body); err != nil {
			return err
		}
	}
	if err := goalResponseErrorAt(status, body); err != nil {
		return err
	}
	if status >= 500 || status >= 200 && status < 300 {
		return jobdb.ClassifyExecutionInfrastructure(&jobdb.RemoteExecutionCause{Code: "runtime_response", Message: "runtime response unavailable or malformed"}, jobdb.ExecutionInfrastructureRuntimeIO, operation, key, ordinal)
	}
	var structured runtimeapi.ErrorResponse
	if status == http.StatusNotFound && json.Unmarshal(body, &structured) == nil && structured.Code == runtimeapi.ErrorCodeJobSchemaNotFound {
		return fmt.Errorf("%w: %s", jobdb.ErrJobSchemaNotFound, structured.Message)
	}
	if err := appendResponseError(body); err != nil {
		return err
	}

	if err := cellResponseError(status, body); err != nil {
		return err
	}
	if err := payloadSizeResponseError(body); err != nil {
		return err
	}
	if err := goalResponseError(body); err != nil {
		return err
	}
	if err := delegationResponseError(status, body); err != nil {
		return err
	}
	if status == http.StatusForbidden {
		return jobdb.ErrLeasePermissionDenied
	}
	message := strings.TrimSpace(string(body))
	if message == "" {
		message = http.StatusText(status)
	}
	switch status {
	case http.StatusNotFound:
		if sentinel != nil {
			return fmt.Errorf("%w: %s", sentinel, message)
		}
	case http.StatusConflict:
		var conflict runtimeapi.ErrorResponse
		if json.Unmarshal(body, &conflict) == nil && conflict.Code == runtimeapi.ErrorCodeExistingJobMismatch {
			return jobdb.NewExistingJobMismatchError(conflict.Message)
		}
		if strings.Contains(message, jobdb.ErrConflict.Error()) {
			return fmt.Errorf("%w: %s", jobdb.ErrConflict, message)
		}
		if err := archivedSchemaError(message); err != nil {
			return err
		}
		if sentinel != nil {
			return fmt.Errorf("%w: %s", sentinel, message)
		}
	case http.StatusRequestEntityTooLarge:
		return fmt.Errorf("%w: %s", clientpayload.ErrTooLarge, message)
	case http.StatusBadRequest:
		if strings.Contains(message, clientpayload.ErrInvalid.Error()) {
			return fmt.Errorf("%w: %s", clientpayload.ErrInvalid, message)
		}
		if strings.Contains(message, jobdb.ErrJobSchemaValidation.Error()) {
			return fmt.Errorf("%w: %s", jobdb.ErrJobSchemaValidation, message)
		}
		return fmt.Errorf("%s: %s", operation, message)
	}
	if sentinel != nil && (status == http.StatusNotFound || status == http.StatusConflict) {
		return fmt.Errorf("%w: %s", sentinel, message)
	}
	return fmt.Errorf("%s: http %d: %s", operation, status, message)
}

func responseErrorWithConflict(operation string, status int, body []byte, notFoundSentinel error, conflictSentinel error, key *jobdb.JobKey, ordinal *int64) error {
	if status == http.StatusInternalServerError {
		if err := infrastructureResponseError(body); err != nil {
			return err
		}
	}
	if err := goalResponseErrorAt(status, body); err != nil {
		return err
	}
	if status >= 500 || status >= 200 && status < 300 {
		return jobdb.ClassifyExecutionInfrastructure(&jobdb.RemoteExecutionCause{Code: "runtime_response", Message: "runtime response unavailable or malformed"}, jobdb.ExecutionInfrastructureRuntimeIO, operation, key, ordinal)
	}
	if err := cellResponseError(status, body); err != nil {
		return err
	}
	if err := payloadSizeResponseError(body); err != nil {
		return err
	}
	if err := delegationResponseError(status, body); err != nil {
		return err
	}
	if status == http.StatusForbidden {
		return jobdb.ErrLeasePermissionDenied
	}
	message := strings.TrimSpace(string(body))
	if message == "" {
		message = http.StatusText(status)
	}
	switch status {
	case http.StatusRequestEntityTooLarge:
		return fmt.Errorf("%w: %s", clientpayload.ErrTooLarge, message)
	case http.StatusBadRequest:
		if strings.Contains(message, clientpayload.ErrInvalid.Error()) {
			return fmt.Errorf("%w: %s", clientpayload.ErrInvalid, message)
		}
		if strings.Contains(message, jobdb.ErrJobSchemaValidation.Error()) {
			return fmt.Errorf("%w: %s", jobdb.ErrJobSchemaValidation, message)
		}
		return fmt.Errorf("%s: %s", operation, message)
	case http.StatusNotFound:
		if notFoundSentinel != nil {
			return fmt.Errorf("%w: %s", notFoundSentinel, message)
		}
	case http.StatusConflict:
		if strings.Contains(message, jobdb.ErrExecutionLeaseLost.Error()) {
			return jobdb.ErrExecutionLeaseLost
		}
		if strings.Contains(message, jobdb.ErrConflict.Error()) {
			return fmt.Errorf("%w: %s", jobdb.ErrConflict, message)
		}
		if err := archivedSchemaError(message); err != nil {
			return err
		}
		if conflictSentinel != nil {
			return fmt.Errorf("%w: %s", conflictSentinel, message)
		}
	}
	return fmt.Errorf("%s: http %d: %s", operation, status, message)
}

func explicitJobCreateError(operation string, status int, body []byte, conflict *runtimeapi.ErrorResponse) error {
	if err := goalResponseErrorAt(status, body); err != nil {
		return err
	}
	if status >= 500 || status >= 200 && status < 300 {
		return responseError(operation, status, body, nil)
	}
	if err := cellResponseError(status, body); err != nil {
		return err
	}
	if err := payloadSizeResponseError(body); err != nil {
		return err
	}
	if err := goalResponseError(body); err != nil {
		return err
	}
	message := strings.TrimSpace(string(body))
	if conflict != nil && conflict.Message != "" {
		message = conflict.Message
	}
	if message == "" {
		message = http.StatusText(status)
	}
	switch status {
	case http.StatusRequestEntityTooLarge:
		return fmt.Errorf("%w: %s", clientpayload.ErrTooLarge, message)
	case http.StatusBadRequest:
		if strings.Contains(message, clientpayload.ErrInvalid.Error()) {
			return fmt.Errorf("%w: %s", clientpayload.ErrInvalid, message)
		}
		if strings.Contains(message, jobdb.ErrJobSchemaValidation.Error()) {
			return fmt.Errorf("%w: %s", jobdb.ErrJobSchemaValidation, message)
		}
		return fmt.Errorf("%s: %s", operation, message)
	case http.StatusConflict:
		if strings.Contains(message, jobdb.ErrConflict.Error()) {
			return fmt.Errorf("%w: %s", jobdb.ErrConflict, message)
		}
		if err := archivedSchemaError(message); err != nil {
			return err
		}
		if conflict != nil && conflict.Code == runtimeapi.ErrorCodeExistingJobMismatch {
			return jobdb.NewExistingJobMismatchError(message)
		}
		return fmt.Errorf("%w: %s", jobdb.ErrConflict, message)
	default:
		return fmt.Errorf("%s: http %d: %s", operation, status, message)
	}
}

func explicitLeaseJobCreateError(operation string, status int, body []byte, conflict *runtimeapi.ErrorResponse) error {
	if err := payloadSizeResponseError(body); err != nil {
		return err
	}
	if err := delegationResponseError(status, body); err != nil {
		return err
	}
	if status == http.StatusForbidden {
		return jobdb.ErrLeasePermissionDenied
	}
	message := strings.TrimSpace(string(body))
	if conflict != nil && conflict.Message != "" {
		message = conflict.Message
	}
	if status == http.StatusConflict && strings.Contains(message, jobdb.ErrExecutionLeaseLost.Error()) {
		return fmt.Errorf("%w: %s", jobdb.ErrExecutionLeaseLost, message)
	}
	return explicitJobCreateError(operation, status, body, conflict)
}

func archivedSchemaError(message string) error {
	if !strings.Contains(message, jobdb.ErrJobSchemaArchived.Error()) {
		return nil
	}
	if message == jobdb.ErrJobSchemaArchived.Error() {
		return jobdb.ErrJobSchemaArchived
	}
	return fmt.Errorf("%w: %s", jobdb.ErrJobSchemaArchived, message)
}

func predicatesFilter(predicates []jobdb.MetadataPredicate) jobdb.MetadataFilter {
	if len(predicates) == 0 {
		return nil
	}
	filter := jobdb.Metadata()
	for _, predicate := range predicates {
		if len(predicate.Path) == 0 || len(predicate.Values) == 0 {
			continue
		}
		var clause jobdb.MetadataFilter
		for idx, value := range predicate.Values {
			eq, err := jobdb.Metadata().EqualFilter(jobdb.FieldName(predicate.Path[0]), value)
			if err != nil {
				continue
			}
			if idx == 0 {
				clause = eq
				continue
			}
			next, err := clause.OrFilter(eq)
			if err != nil {
				continue
			}
			clause = next
		}
		if clause == nil {
			continue
		}
		next, err := filter.AndFilter(clause)
		if err != nil {
			continue
		}
		filter = next
	}
	return filter
}

func stringValue(value *string) string {
	if value == nil {
		return ""
	}
	return *value
}

func int64Ptr(value int64) *int64 {
	return &value
}

func intPtr(value int) *int {
	if value == 0 {
		return nil
	}
	return &value
}

func timePtr(value time.Time) *time.Time {
	if value.IsZero() {
		return nil
	}
	v := value.UTC()
	return &v
}

func payloadSizeResponseError(body []byte) error {
	var v struct {
		Code    string                                `json:"code"`
		Details *jobdb.ChapterApplicationPayloadError `json:"details"`
	}
	if json.Unmarshal(body, &v) == nil && v.Code == jobdb.ChapterApplicationPayloadTooLargeCode {
		if v.Details != nil {
			return v.Details
		}
		return jobdb.ErrChapterApplicationPayloadTooLarge
	}
	return nil
}

func optionalCellNames(names []string) *[]string {
	if names == nil {
		return nil
	}
	return &names
}
