package remote

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/clientpayload"
	"github.com/colony-2/jobdb/pkg/jobdb/configuration"
	"github.com/colony-2/jobdb/pkg/jobdb/internal/leaseauth"
	"github.com/colony-2/jobdb/pkg/jobdb/internal/runtimeapi"
	"github.com/colony-2/jobdb/pkg/jobdb/provider/secretsutil"
	"github.com/go-chi/chi/v5"
)

type leaseOperationRuntime interface {
	KeepAliveLeaseByID(ctx context.Context, jobKey jobdb.JobKey, leaseID string, workerID string, leaseDuration time.Duration) error
	CompleteJobWithLeaseByID(ctx context.Context, jobKey jobdb.JobKey, leaseID string, workerID string, req jobdb.CompleteExecutionRequest) error
	RescheduleJobWithLeaseByID(ctx context.Context, jobKey jobdb.JobKey, leaseID string, workerID string, req jobdb.RescheduleExecutionRequest) error
	SubmitJobWithLeaseByID(ctx context.Context, parentJobKey jobdb.JobKey, leaseID string, workerID string, req jobdb.SubmitJobRequest) (jobdb.JobHandle, error)
	SubmitRestartJobWithLeaseByID(ctx context.Context, parentJobKey jobdb.JobKey, leaseID string, workerID string, req jobdb.SubmitRestartJobRequest) (jobdb.JobHandle, error)
}

type leaseRenewalRuntime interface {
	KeepAliveLeaseByIDWithExpiry(ctx context.Context, jobKey jobdb.JobKey, leaseID string, workerID string, leaseDuration time.Duration) (time.Time, error)
}

type proxyServer struct {
	configurationAdmin jobdb.ConfigurationAdmin
	runtime            jobdb.ConsumerRuntime
	leaseOps           leaseOperationRuntime
	schemaRegistry     jobdb.JobSchemaRegistry
	tokens             *leaseTokenSigner
}

var _ runtimeapi.ConsumerStrictServerInterface = (*proxyServer)(nil)
var _ runtimeapi.StrictServerInterface = (*proxyServer)(nil)

// ServerOptions configures the JobDB runtime HTTP handler.
type ServerOptions struct {
	// LeaseTokenSigningKey signs short-lived execution lease tokens. It must
	// contain at least 32 bytes and must be shared by server replicas which
	// should accept one another's tokens.
	LeaseTokenSigningKey []byte
	// LeaseTokenAudience separates trust domains even when signing keys are shared.
	// Empty selects "jobdb"; replicas must use the same value.
	LeaseTokenAudience string
}

// NewServer builds a handler for retained runtime operations.
func NewServer(runtime jobdb.WorkflowRuntime) http.Handler {
	handler, err := newServer(runtime, newLeaseTokenSigner())
	if err != nil {
		panic(err)
	}
	return handler
}

// NewDevelopmentServer enables SQLite secret-name listing. Serve this handler
// only on a trusted development listener; it does not authenticate list callers.
func NewDevelopmentServer(runtime jobdb.WorkflowRuntime) http.Handler {
	handler, err := newRuntimeServerWithDevSecretListing(runtime, newLeaseTokenSigner(), true)
	if err != nil {
		panic(err)
	}
	return handler
}

// NewServerWithOptions builds a JobDB runtime HTTP handler with explicit
// server configuration.
func NewServerWithOptions(runtime jobdb.WorkflowRuntime, opts ServerOptions) (http.Handler, error) {
	return newServerWithOptions(runtime, opts)
}

// NewConsumerServer builds a handler for retained runtime operations. Candidate
// PUT is absent from its registered routes; no mutation implementation is needed.
func NewConsumerServer(runtime jobdb.ConsumerRuntime) http.Handler {
	handler, err := newRuntimeServer(runtime, newLeaseTokenSigner())
	if err != nil {
		panic(err)
	}
	return handler
}

// NewConsumerServerWithOptions configures the retained handler's lease authority.
// Decorators must explicitly forward configuration administration, schema and
// tokenized lease operations when they support them, just as for NewServer.
func NewConsumerServerWithOptions(runtime jobdb.ConsumerRuntime, opts ServerOptions) (http.Handler, error) {
	return newServerWithOptions(runtime, opts)
}

func newServerWithOptions(runtime jobdb.ConsumerRuntime, opts ServerOptions) (http.Handler, error) {
	tokens, err := newLeaseTokenSignerWithKey(opts.LeaseTokenSigningKey)
	if err != nil {
		return nil, err
	}
	tokens.audience = opts.LeaseTokenAudience
	return newRuntimeServer(runtime, tokens)
}

func newServer(runtime jobdb.WorkflowRuntime, tokens *leaseTokenSigner) (http.Handler, error) {
	return newRuntimeServer(runtime, tokens)
}

func newRuntimeServer(runtime jobdb.ConsumerRuntime, tokens *leaseTokenSigner) (http.Handler, error) {
	return newRuntimeServerWithDevSecretListing(runtime, tokens, false)
}

func newRuntimeServerWithDevSecretListing(runtime jobdb.ConsumerRuntime, tokens *leaseTokenSigner, listDevSecrets bool) (http.Handler, error) {
	if runtime == nil {
		return nil, errors.New("runtime is required")
	}
	if tokens == nil {
		return nil, errors.New("lease token signer is required")
	}
	admin, ok := runtime.(jobdb.ConfigurationAdmin)
	if !ok {
		return nil, errors.New("runtime configuration administration is required")
	}
	server := &proxyServer{
		configurationAdmin: admin,
		runtime:            runtime,
		leaseOps:           runtimeLeaseOps(runtime),
		schemaRegistry:     runtimeSchemaRegistry(runtime),
		tokens:             tokens,
	}
	strictOptions := runtimeapi.StrictHTTPServerOptions{
		RequestErrorHandlerFunc: func(w http.ResponseWriter, r *http.Request, err error) {
			if isCellPath(r.URL.EscapedPath()) || isLeaseEventsPath(r.URL.EscapedPath()) {
				writeCellError(w, jobdb.ErrInvalidCell)
				return
			}
			if isConfigurationPath(r.URL.EscapedPath()) {
				configuration.WriteError(w, jobdb.ErrInvalidConfigurationRequest)
				return
			}
			if isSecretResolutionPath(r.URL.EscapedPath()) {
				secretsutil.WriteError(w, jobdb.ErrInvalidSecretRequest)
				return
			}
			http.Error(w, err.Error(), http.StatusBadRequest)
		},
		ResponseErrorHandlerFunc: func(w http.ResponseWriter, r *http.Request, err error) {
			if isProjectError(err) {
				projectError(w, err)
				return
			}
			if writeInfrastructureError(w, err) {
				return
			}
			if writeCellError(w, err) {
				return
			}
			if writeDelegationError(w, err) {
				return
			}
			if isConfigurationPath(r.URL.EscapedPath()) {
				configuration.WriteError(w, jobdb.ErrInvalidConfigurationRequest)
				return
			}
			if isSecretResolutionPath(r.URL.EscapedPath()) {
				secretsutil.WriteError(w, jobdb.ErrInvalidSecretRequest)
				return
			}
			if errors.Is(err, jobdb.ErrExistingJobMismatch) {
				writeAPIError(w, http.StatusConflict, runtimeapi.ErrorResponse{
					Code:    runtimeapi.ErrorCodeExistingJobMismatch,
					Message: err.Error(),
				})
				return
			}
			if errors.Is(err, jobdb.ErrJobSchemaNotFound) {
				writeAPIError(w, http.StatusNotFound, runtimeapi.ErrorResponse{
					Code:    runtimeapi.ErrorCodeJobSchemaNotFound,
					Message: err.Error(),
				})
				return
			}
			if writeAppendError(w, err) {
				return
			}
			if writePayloadSizeError(w, err) {
				return
			}
			if writeGoalError(w, err) {
				return
			}
			status := http.StatusInternalServerError
			var statusErr *httpStatusError
			if errors.As(err, &statusErr) {
				status = statusErr.status
			} else {
				switch {
				case errors.Is(err, jobdb.ErrResourceBackoffUnsupported):
					status = http.StatusNotImplemented
				case errors.Is(err, jobdb.ErrInvalidResourceBackoff):
					status = http.StatusBadRequest
				case errors.Is(err, jobdb.ErrInvalidJobDeletion), errors.Is(err, jobdb.ErrInvalidJobMetadata):
					status = http.StatusBadRequest
				case errors.Is(err, jobdb.ErrJobDeletionUnsupported), errors.Is(err, jobdb.ErrJobMetadataUnsupported):
					status = http.StatusNotImplemented
				case errors.Is(err, jobdb.ErrJobNotFound), errors.Is(err, jobdb.ErrChapterNotFound):
					status = http.StatusNotFound
				case errors.Is(err, jobdb.ErrExecutionLeaseLost), errors.Is(err, jobdb.ErrConflict):
					status = http.StatusConflict
				case errors.Is(err, jobdb.ErrJobSchemaArchived):
					status = http.StatusConflict
				case errors.Is(err, clientpayload.ErrTooLarge):
					status = http.StatusRequestEntityTooLarge
				case errors.Is(err, clientpayload.ErrInvalid), errors.Is(err, jobdb.ErrJobSchemaValidation):
					status = http.StatusBadRequest
				}
			}
			http.Error(w, err.Error(), status)
		},
	}
	router := chi.NewRouter()
	middlewares := []runtimeapi.StrictMiddlewareFunc{strictRequestFields}
	strict := runtimeapi.NewConsumerStrictHandlerWithOptions(server, middlewares, strictOptions)
	handler := runtimeapi.ConsumerHandlerFromMux(strict, router)
	devHandler := server.devSecretHandler(listDevSecrets)
	main := projectCatalogHandler(runtime, projectResourceHandler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if id, ok := r.Context().Value(projectRequestKey{}).(string); ok {
			// Preserve the original protected handler's denial before revealing
			// catalog state. Successful reads require an active installation;
			// mutations also require runtime admission before any effects.
			p, _ := runtime.(jobdb.ProjectExistence)
			w = &projectExistenceWriter{ResponseWriter: w, ctx: r.Context(), projects: p, id: id}
		}
		if r.URL.EscapedPath() == jobSupersessionCapabilityPath {
			w.Header().Set("Cache-Control", "no-store")
		}
		if isLeaseEventsPath(r.URL.EscapedPath()) {
			w.Header().Set("Cache-Control", "no-store")
			if r.Header.Get("X-JobDB-Lease-Token") != "" || isDelegationToken(strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")) {
				writeDelegationError(w, delegationDenied())
				return
			}
		}
		if isProvenancePath(r.URL.EscapedPath()) {
			if !prepareCellRequest(w, r) {
				return
			}
			server.serveProvenance(w, r)
			return
		}
		if !prepareCellRequest(w, r) {
			return
		}
		if server.serveComments(w, r) {
			return
		}
		if !server.prepareDelegationRequest(w, r) {
			return
		}
		if strings.Contains(r.URL.Path, "/leases/") {
			w.Header().Set("Cache-Control", "no-store")
		}
		if isConfigurationPath(r.URL.EscapedPath()) && !server.prepareConfigurationRequest(w, r) {
			return
		}
		if strings.HasPrefix(r.URL.Path, "/dev/v1/") {
			w.Header().Set("Cache-Control", "no-store")
			devHandler.ServeHTTP(w, r)
			return
		}
		if isSecretResolutionPath(r.URL.EscapedPath()) {
			w.Header().Set("Cache-Control", "no-store")
			if r.Header.Get("X-JobDB-Lease-Token") == "" {
				secretsutil.WriteError(w, jobdb.ErrExecutionLeaseLost)
				return
			}
			var body runtimeapi.ResolveSecretsBody
			if r.Body == nil {
				secretsutil.WriteError(w, jobdb.ErrInvalidSecretRequest)
				return
			}
			if err := secretsutil.ReadJSON(r.Body, server.secretLimits().MaxRequestBytes, &body); err != nil {
				secretsutil.WriteError(w, err)
				return
			}
			raw, _ := json.Marshal(body)
			r.Body = io.NopCloser(bytes.NewReader(raw))
		}
		if r.Body != nil {
			raw, err := io.ReadAll(r.Body)
			if err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			r.Body = io.NopCloser(bytes.NewReader(raw))
			r = r.WithContext(context.WithValue(r.Context(), requestBodyKey{}, raw))
		}
		if r.Method == http.MethodPost && r.URL.Path == "/v1/jobs/poll" {
			if err := rejectLegacyPollWorkFields(r); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
		}
		handler.ServeHTTP(w, r)
	})))
	return cellSecretAdminHandler(runtime, main), nil
}

func rejectLegacyPollWorkFields(r *http.Request) error {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		return err
	}
	r.Body = io.NopCloser(bytes.NewReader(body))

	fields := make(map[string]json.RawMessage)
	if err := json.Unmarshal(body, &fields); err != nil {
		return nil
	}
	if _, ok := fields["tenantIds"]; ok {
		return fmt.Errorf("tenantIds is not supported; use tenantId")
	}
	return nil
}

func (s *proxyServer) PollWork(ctx context.Context, request runtimeapi.PollWorkRequestObject) (runtimeapi.PollWorkResponseObject, error) {
	if request.Body == nil {
		return nil, badRequest("poll work body is required")
	}
	req := jobdb.PollWorkRequest{CellNames: cloneStringSlice(request.Body.CellNames),
		TenantId:      request.Body.TenantId,
		WorkerID:      request.Body.WorkerId,
		Routes:        routesFromAPI(request.Body.Routes),
		Limit:         request.Body.Limit,
		LongPollUntil: request.Body.LongPollUntil,
	}
	if req.TenantId == "" {
		return nil, badRequest("tenantId is required")
	}
	var err error
	req.LeaseDuration, err = fromAPIDurationPointer(request.Body.LeaseDuration)
	if err != nil {
		return nil, badRequest(err.Error())
	}
	req.MetadataEquals, err = metadataPredicatesFromAPI(request.Body.MetadataEquals)
	if err != nil {
		return nil, badRequest(err.Error())
	}
	leases, err := s.runtime.PollWork(ctx, req)
	if err != nil {
		return nil, err
	}
	out := make([]runtimeapi.ExecutionLease, 0, len(leases))
	for _, lease := range leases {
		model, err := s.toAPIExecutionLease(lease, req.LeaseDuration)
		if err != nil {
			return nil, err
		}
		out = append(out, model)
	}
	return runtimeapi.PollWork200JSONResponse{Leases: out}, nil
}

func (s *proxyServer) SubmitJob(ctx context.Context, request runtimeapi.SubmitJobRequestObject) (runtimeapi.SubmitJobResponseObject, error) {
	if request.Body == nil {
		return nil, badRequest("submit job body is required")
	}
	req, err := submitJobRequestFromAPI(*request.Body, request.TenantId, "")
	if err != nil {
		return nil, badRequest(err.Error())
	}
	if err := requireSupersession(s.runtime, req.Job.Supersede); err != nil {
		return nil, err
	}
	handle, err := s.runtime.SubmitJob(ctx, req)
	if err != nil {
		return nil, err
	}
	return runtimeapi.SubmitJob200JSONResponse(toAPIJobHandle(handle)), nil
}

func (s *proxyServer) PutJob(ctx context.Context, request runtimeapi.PutJobRequestObject) (runtimeapi.PutJobResponseObject, error) {
	if request.Body == nil {
		return nil, badRequest("submit job body is required")
	}
	req, err := submitJobRequestFromAPI(*request.Body, request.TenantId, request.JobId)
	if err != nil {
		return nil, badRequest(err.Error())
	}
	if err := requireSupersession(s.runtime, req.Job.Supersede); err != nil {
		return nil, err
	}
	handle, err := s.runtime.SubmitJob(ctx, req)
	if err != nil {
		return nil, err
	}
	return runtimeapi.PutJob200JSONResponse(toAPIJobHandle(handle)), nil
}

func submitJobRequestFromAPI(body runtimeapi.SubmitJobRequest, tenantID string, jobID string) (jobdb.SubmitJobRequest, error) {
	data, err := taskDataFromAPIWrite(body.Job.Data)
	if err != nil {
		return jobdb.SubmitJobRequest{}, err
	}
	metadata, err := metadataAPIToJSON(body.Job.Metadata)
	if err != nil {
		return jobdb.SubmitJobRequest{}, err
	}
	runPolicy, err := runPolicyFromAPI(body.Job.RunPolicy)
	if err != nil {
		return jobdb.SubmitJobRequest{}, err
	}
	return jobdb.SubmitJobRequest{
		Job: jobdb.SubmitJob{Supersede: stringValue(body.Job.Supersede), Cell: body.Job.Cell, CellRepo: stringValue(body.Job.CellRepo), Dependencies: dependenciesFromAPI(body.Job.Dependencies),
			ClientPayloadUpdate: body.Job.ClientPayloadUpdate,
			AvailableAt:         cloneTime(body.Job.AvailableAt),
			TenantId:            tenantID,
			JobID:               jobID,
			JobType:             body.Job.JobType,
			Data:                jobdb.JobData(data),
			RunPolicy:           runPolicy,
			Metadata:            metadata,
			Prerequisites:       fromAPIPrerequisites(body.Job.Prerequisites),
			Schema:              jobSchemaSelectorFromAPI(body.Job.Schema),
		},
		RequestTime: derefTime(body.RequestTime),
		WorkerID:    stringValue(body.WorkerId),
	}, nil
}

func (s *proxyServer) ListJobs(ctx context.Context, request runtimeapi.ListJobsRequestObject) (runtimeapi.ListJobsResponseObject, error) {
	if request.Body == nil {
		return nil, badRequest("list jobs body is required")
	}
	if request.Body.LongPollUntil != nil && (request.Body.AvailableRoutes == nil || len(*request.Body.AvailableRoutes) == 0 || request.Body.PageToken != nil) {
		return nil, badRequest("longPollUntil requires availableRoutes and no pageToken")
	}
	metadataFilter, err := metadataFilterFromAPI(request.Body.MetadataPredicates)
	if err != nil {
		return nil, badRequest(err.Error())
	}
	req := jobdb.ListJobsRequest{CellNames: cloneStringSlice(request.Body.CellNames), GoalIDs: cloneStringSlice(request.Body.GoalIds),
		IncludeHidden:  boolValue(request.Body.IncludeHidden),
		TenantIds:      []string{request.TenantId},
		MetadataFilter: metadataFilter,
		CreatedAfter:   request.Body.CreatedAfter,
		CreatedBefore:  request.Body.CreatedBefore,
		PageSize:       derefInt(request.Body.PageSize),
		PageToken:      stringValue(request.Body.PageToken),
		LongPollUntil:  request.Body.LongPollUntil,
	}
	if request.Body.ParentJobIds != nil {
		req.ParentJobIDs = append(req.ParentJobIDs, (*request.Body.ParentJobIds)...)
	}
	if request.Body.RootOnly != nil {
		req.RootOnly = *request.Body.RootOnly
	}
	if request.Body.JobKeys != nil {
		for _, jobKey := range *request.Body.JobKeys {
			req.JobKeys = append(req.JobKeys, fromAPIJobKey(jobKey))
		}
	}
	if request.Body.JobTasks != nil {
		for _, jobTask := range *request.Body.JobTasks {
			req.JobTasks = append(req.JobTasks, jobdb.JobTaskFilter{
				JobType:  jobTask.JobType,
				TaskType: jobTask.TaskType,
			})
		}
	}
	if request.Body.AvailableRoutes != nil {
		req.AvailableRoutes = routesFromAPI(*request.Body.AvailableRoutes)
	}
	if request.Body.AppendKeys != nil {
		req.AppendKeys = *request.Body.AppendKeys
	}
	if request.Body.JobTypes != nil {
		req.JobTypes = append(req.JobTypes, (*request.Body.JobTypes)...)
	}
	if request.Body.Statuses != nil {
		for _, status := range *request.Body.Statuses {
			req.Statuses = append(req.Statuses, jobdb.JobStatus(status))
		}
	}
	if request.Body.Stores != nil {
		for _, store := range *request.Body.Stores {
			req.Stores = append(req.Stores, jobdb.JobStore(store))
		}
	}
	resp, err := s.runtime.ListJobs(ctx, req)
	if err != nil {
		return nil, err
	}
	jobs := make([]runtimeapi.JobSummary, 0, len(resp.Jobs))
	for _, job := range resp.Jobs {
		job.ExecutionState = s.resourceSnapshot(job.ExecutionState)
		converted, err := jobSummaryToAPI(job)
		if err != nil {
			return nil, err
		}
		jobs = append(jobs, converted)
	}
	out := runtimeapi.ListJobsResponse{
		Jobs: jobs,
	}
	if resp.NextPageToken != "" {
		out.NextPageToken = stringPtr(resp.NextPageToken)
	}
	return runtimeapi.ListJobs200JSONResponse(out), nil
}

func (s *proxyServer) RegisterJobSchema(ctx context.Context, request runtimeapi.RegisterJobSchemaRequestObject) (runtimeapi.RegisterJobSchemaResponseObject, error) {
	if request.Body == nil {
		return nil, badRequest("register job schema body is required")
	}
	registry, err := s.requireSchemaRegistry()
	if err != nil {
		return nil, err
	}
	info, err := registry.RegisterJobSchema(ctx, jobdb.RegisterJobSchemaRequest{
		TenantId: request.TenantId,
		Schema:   cloneRawMessage(request.Body.Schema),
	})
	if errors.Is(err, jobdb.ErrConflict) {
		return runtimeapi.RegisterJobSchema409JSONResponse{
			Code:    runtimeapi.ErrorCodeConflict,
			Message: err.Error(),
		}, nil
	}
	if err != nil {
		return nil, err
	}
	return runtimeapi.RegisterJobSchema200JSONResponse(jobSchemaInfoToAPI(info)), nil
}

func (s *proxyServer) GetJobSchema(ctx context.Context, request runtimeapi.GetJobSchemaRequestObject) (runtimeapi.GetJobSchemaResponseObject, error) {
	registry, err := s.requireSchemaRegistry()
	if err != nil {
		return nil, err
	}
	info, err := registry.GetJobSchema(ctx, jobdb.JobSchemaKey{
		TenantId:   request.TenantId,
		SchemaHash: request.SchemaHash,
	})
	if err != nil {
		return nil, err
	}
	return runtimeapi.GetJobSchema200JSONResponse(jobSchemaInfoToAPI(info)), nil
}

func (s *proxyServer) ListJobSchemas(ctx context.Context, request runtimeapi.ListJobSchemasRequestObject) (runtimeapi.ListJobSchemasResponseObject, error) {
	registry, err := s.requireSchemaRegistry()
	if err != nil {
		return nil, err
	}
	req := jobdb.ListJobSchemasRequest{TenantId: request.TenantId}
	if request.Params.State != nil {
		req.State = jobdb.JobSchemaListState(*request.Params.State)
	}
	resp, err := registry.ListJobSchemas(ctx, req)
	if err != nil {
		return nil, err
	}
	out := runtimeapi.ListJobSchemasResponse{
		Schemas: make([]runtimeapi.JobSchemaInfo, 0, len(resp.Schemas)),
	}
	for _, schema := range resp.Schemas {
		out.Schemas = append(out.Schemas, jobSchemaInfoToAPI(schema))
	}
	return runtimeapi.ListJobSchemas200JSONResponse(out), nil
}

func (s *proxyServer) ArchiveJobSchema(ctx context.Context, request runtimeapi.ArchiveJobSchemaRequestObject) (runtimeapi.ArchiveJobSchemaResponseObject, error) {
	registry, err := s.requireSchemaRegistry()
	if err != nil {
		return nil, err
	}
	info, err := registry.ArchiveJobSchema(ctx, jobdb.JobSchemaKey{
		TenantId:   request.TenantId,
		SchemaHash: request.SchemaHash,
	})
	if err != nil {
		return nil, err
	}
	return runtimeapi.ArchiveJobSchema200JSONResponse(jobSchemaInfoToAPI(info)), nil
}

func (s *proxyServer) SubmitRestartJob(ctx context.Context, request runtimeapi.SubmitRestartJobRequestObject) (runtimeapi.SubmitRestartJobResponseObject, error) {
	if request.Body == nil {
		return nil, badRequest("submit restart job body is required")
	}
	req, err := submitRestartJobRequestFromAPI(*request.Body, request.TenantId, "")
	if err != nil {
		return nil, badRequest(err.Error())
	}
	if err := requireSupersession(s.runtime, req.Job.Supersede); err != nil {
		return nil, err
	}
	handle, err := s.runtime.SubmitRestartJob(ctx, req)
	if err != nil {
		return nil, err
	}
	return runtimeapi.SubmitRestartJob200JSONResponse(toAPIJobHandle(handle)), nil
}

func (s *proxyServer) PutRestartJob(ctx context.Context, request runtimeapi.PutRestartJobRequestObject) (runtimeapi.PutRestartJobResponseObject, error) {
	if request.Body == nil {
		return nil, badRequest("submit restart job body is required")
	}
	req, err := submitRestartJobRequestFromAPI(*request.Body, request.TenantId, request.JobId)
	if err != nil {
		return nil, badRequest(err.Error())
	}
	if err := requireSupersession(s.runtime, req.Job.Supersede); err != nil {
		return nil, err
	}
	handle, err := s.runtime.SubmitRestartJob(ctx, req)
	if err != nil {
		return nil, err
	}
	return runtimeapi.PutRestartJob200JSONResponse(toAPIJobHandle(handle)), nil
}

func submitRestartJobRequestFromAPI(body runtimeapi.SubmitRestartJobRequest, tenantID string, jobID string) (jobdb.SubmitRestartJobRequest, error) {
	job := jobdb.SubmitRestartJob{Supersede: stringValue(body.Job.Supersede), Cell: body.Job.Cell, CellRepo: stringValue(body.Job.CellRepo), ShareGoal: boolValue(body.Job.ShareGoal), Dependencies: dependenciesFromAPI(body.Job.Dependencies),
		ClientPayloadUpdate: body.Job.ClientPayloadUpdate,
		PriorJobKey:         fromAPIJobKey(body.Job.PriorJobKey),
		LastStepToKeep:      body.Job.LastStepToKeep,
		JobID:               jobID,
		Prerequisites:       fromAPIPrerequisites(body.Job.Prerequisites),
		Schema:              jobSchemaSelectorFromAPI(body.Job.Schema),
	}
	if job.PriorJobKey.TenantId != "" && job.PriorJobKey.TenantId != tenantID {
		return jobdb.SubmitRestartJobRequest{}, fmt.Errorf("priorJobKey tenantId must match path tenantId")
	}
	job.PriorJobKey.TenantId = tenantID
	if body.Job.ExecutionRestart != nil {
		job.ExecutionRestart = &jobdb.ExecutionRestart{ScopeID: body.Job.ExecutionRestart.ScopeId}
		if body.Job.ExecutionRestart.Payload != nil {
			raw, err := applicationPayloadToRaw(*body.Job.ExecutionRestart.Payload)
			if err != nil {
				return jobdb.SubmitRestartJobRequest{}, err
			}
			job.ExecutionRestart.Payload = raw
		}
	}
	if body.Job.ExtraTaskInput != nil {
		data, err := taskDataFromAPIWrite(*body.Job.ExtraTaskInput)
		if err != nil {
			return jobdb.SubmitRestartJobRequest{}, err
		}
		job.ExtraTaskInput = data
	}
	if body.Job.ExtraTaskOutput != nil {
		data, err := taskDataFromAPIWrite(*body.Job.ExtraTaskOutput)
		if err != nil {
			return jobdb.SubmitRestartJobRequest{}, err
		}
		job.ExtraTaskOutput = data
	}
	return jobdb.SubmitRestartJobRequest{RequestID: stringValue(body.RequestId),
		Job:         job,
		RequestTime: derefTime(body.RequestTime),
		WorkerID:    stringValue(body.WorkerId),
	}, nil
}

func (s *proxyServer) GetJob(ctx context.Context, request runtimeapi.GetJobRequestObject) (runtimeapi.GetJobResponseObject, error) {
	jobKey := jobdb.JobKey{TenantId: request.TenantId, JobId: request.JobId}
	job, err := s.runtime.GetJob(ctx, jobKey)
	if err != nil {
		return nil, err
	}
	job.ExecutionState = s.resourceSnapshot(job.ExecutionState)
	converted, err := jobInfoToAPI(ctx, job)
	if err != nil {
		return nil, err
	}
	return runtimeapi.GetJob200JSONResponse(converted), nil
}

func (s *proxyServer) CancelJob(ctx context.Context, request runtimeapi.CancelJobRequestObject) (runtimeapi.CancelJobResponseObject, error) {
	if request.Body == nil {
		return nil, badRequest("cancel job body is required")
	}
	if err := requireSupersession(s.runtime, stringValue(request.Body.Superseded)); err != nil {
		return nil, err
	}
	err := s.runtime.CancelJob(ctx, jobdb.CancelJobRequest{
		Superseded: stringValue(request.Body.Superseded),
		JobKey: jobdb.JobKey{
			TenantId: request.TenantId,
			JobId:    request.JobId,
		},
		Reason:   stringValue(request.Body.Reason),
		WorkerID: stringValue(request.Body.WorkerId),
	})
	if err != nil {
		return nil, err
	}
	return runtimeapi.CancelJob204Response{}, nil
}

func (s *proxyServer) ListChapters(ctx context.Context, request runtimeapi.ListChaptersRequestObject) (runtimeapi.ListChaptersResponseObject, error) {
	jobKey := jobdb.JobKey{TenantId: request.TenantId, JobId: request.JobId}
	var endOrdinal *int64
	if request.Params.EndOrdinal != nil {
		value := int64(*request.Params.EndOrdinal)
		endOrdinal = &value
	}
	chapters, err := s.runtime.ListChapters(ctx, jobdb.ListChaptersRequest{
		JobKey:       jobKey,
		StartOrdinal: request.Params.StartOrdinal,
		EndOrdinal:   endOrdinal,
	})
	if err != nil {
		return nil, err
	}
	out := make([]runtimeapi.ChapterRecord, 0, len(chapters))
	for _, chapter := range chapters {
		converted, err := toAPIStoredChapter(ctx, chapter)
		if err != nil {
			return nil, err
		}
		out = append(out, converted)
	}
	return runtimeapi.ListChapters200JSONResponse(runtimeapi.ListChaptersResponse{Chapters: out}), nil
}

func (s *proxyServer) GetChapter(ctx context.Context, request runtimeapi.GetChapterRequestObject) (runtimeapi.GetChapterResponseObject, error) {
	chapter, err := s.runtime.GetChapter(ctx, jobdb.ChapterRef{
		JobKey: jobdb.JobKey{
			TenantId: request.TenantId,
			JobId:    request.JobId,
		},
		Ordinal: request.Ordinal,
	})
	if err != nil {
		return nil, err
	}
	converted, err := toAPIStoredChapter(ctx, chapter)
	if err != nil {
		return nil, err
	}
	return runtimeapi.GetChapter200JSONResponse(converted), nil
}

func (s *proxyServer) OpenArtifact(ctx context.Context, request runtimeapi.OpenArtifactRequestObject) (runtimeapi.OpenArtifactResponseObject, error) {
	reader, err := s.runtime.OpenArtifact(ctx, jobdb.ArtifactRef{
		JobKey: jobdb.JobKey{
			TenantId: request.TenantId,
			JobId:    request.JobId,
		},
		Ordinal: request.Ordinal,
		Name:    request.Name,
	})
	if err != nil {
		return nil, err
	}
	rc, err := reader.Open()
	if err != nil {
		return nil, err
	}
	return runtimeapi.OpenArtifact200ApplicationoctetStreamResponse{
		Body:          rc,
		ContentLength: reader.Size(),
	}, nil
}

func (s *proxyServer) CommitChapterIfWaiting(ctx context.Context, request runtimeapi.CommitChapterIfWaitingRequestObject) (runtimeapi.CommitChapterIfWaitingResponseObject, error) {
	if request.Body == nil {
		return nil, badRequest("commit chapter body is required")
	}
	if request.Body.OutputOrdinal != nil && *request.Body.OutputOrdinal != request.Ordinal {
		return nil, badRequest("outputOrdinal must match the path ordinal")
	}
	data, err := taskDataFromAPIWrite(request.Body.Data)
	if err != nil {
		return nil, badRequest(err.Error())
	}
	err = s.runtime.CompleteTaskIfWaiting(ctx, jobdb.CompleteTaskIfWaitingRequest{
		JobKey: jobdb.JobKey{
			TenantId: request.TenantId,
			JobId:    request.JobId,
		},
		Route:         jobdb.Route(request.Body.Route),
		ResumeJobType: stringValue(request.Body.ResumeJobType),
		InputOrdinal:  derefInt64(request.Body.InputOrdinal),
		OutputOrdinal: request.Ordinal,
		InputHash:     stringValue(request.Body.InputHash),
		Data:          data,
	})
	if err != nil {
		return nil, err
	}
	return runtimeapi.CommitChapterIfWaiting204Response{}, nil
}

func (s *proxyServer) GetJobLease(ctx context.Context, request runtimeapi.GetJobLeaseRequestObject) (runtimeapi.GetJobLeaseResponseObject, error) {
	if request.Body == nil {
		return nil, badRequest("get job lease body is required")
	}
	leaseDuration, err := fromAPIDurationPointer(request.Body.LeaseDuration)
	if err != nil {
		return nil, badRequest(err.Error())
	}
	lease, err := s.runtime.GetJobLease(ctx, jobdb.GetJobLeaseRequest{
		JobKey: jobdb.JobKey{
			TenantId: request.TenantId,
			JobId:    request.JobId,
		},
		WorkerID:      stringValue(request.Body.WorkerId),
		Routes:        routesFromAPI(request.Body.Routes),
		LeaseDuration: leaseDuration,
	})
	if err != nil {
		return nil, err
	}
	out := runtimeapi.GetJobLeaseResponse{}
	if lease != nil {
		converted, err := s.toAPIExecutionLease(lease, leaseDuration)
		if err != nil {
			return nil, err
		}
		out.Lease = &converted
	}
	return runtimeapi.GetJobLease200JSONResponse(out), nil
}

func (s *proxyServer) AddChapterWithLease(ctx context.Context, request runtimeapi.AddChapterWithLeaseRequestObject) (runtimeapi.AddChapterWithLeaseResponseObject, error) {
	if request.Body == nil {
		return nil, badRequest("add chapter body is required")
	}
	var kind jobdb.ChapterKind
	if request.Body.Kind != nil {
		kind = jobdb.ChapterKind(*request.Body.Kind)
		if kind != jobdb.ChapterNumbered {
			return nil, badRequest("lease append requires numbered kind")
		}
	}
	jobKey := jobdb.JobKey{TenantId: request.TenantId, JobId: request.JobId}
	claims, err := s.validatedLeaseClaims(ctx, request.Params.XJobDBLeaseToken, jobKey, request.LeaseId)
	if err != nil {
		return nil, err
	}
	chapter, uploads, err := writableChapterToRuntimeChapter(request.Body.Chapter, optionalRequestArtifactWrites(request.Body.ArtifactUploads))
	if err != nil {
		return nil, badRequest(err.Error())
	}
	if chapter.Ordinal < 0 {
		return nil, badRequest("chapter ordinal must be >= 0")
	}
	ctx = leaseauth.WithClaims(ctx, claims.leaseAuthClaims())
	_, err = s.runtime.AppendChapter(ctx, jobdb.AppendChapterRequest{Kind: kind, Numbered: &jobdb.PutChapterRequest{
		LeaseID:    request.LeaseId,
		LeaseToken: request.Params.XJobDBLeaseToken,
		Ref: jobdb.ChapterRef{
			JobKey:  jobKey,
			Ordinal: chapter.Ordinal,
		},
		Chapter:         chapter,
		ArtifactUploads: uploads,
	}})
	if err != nil {
		return nil, err
	}
	return runtimeapi.AddChapterWithLease204Response{}, nil
}

func (s *proxyServer) CompleteJobWithLease(ctx context.Context, request runtimeapi.CompleteJobWithLeaseRequestObject) (runtimeapi.CompleteJobWithLeaseResponseObject, error) {
	if request.Body == nil {
		return nil, badRequest("complete job body is required")
	}
	jobKey := jobdb.JobKey{TenantId: request.TenantId, JobId: request.JobId}
	claims, err := s.validatedLeaseClaims(ctx, request.Params.XJobDBLeaseToken, jobKey, request.LeaseId)
	if err != nil {
		return nil, err
	}
	ops, err := s.requireLeaseOps()
	if err != nil {
		return nil, err
	}
	chapter, uploads, err := writableChapterToRuntimeChapter(request.Body.Chapter, optionalRequestArtifactWrites(request.Body.ArtifactUploads))
	if err != nil {
		return nil, badRequest(err.Error())
	}
	err = ops.CompleteJobWithLeaseByID(ctx, jobKey, request.LeaseId, claims.WorkerID, jobdb.CompleteExecutionRequest{
		ClientPayloadUpdate: request.Body.ClientPayloadUpdate,
		Status:              request.Body.Status,
		Detail:              stringValue(request.Body.Detail),
		Chapter:             &chapter,
		ArtifactUploads:     uploads,
	})
	if err != nil {
		return nil, err
	}
	return runtimeapi.CompleteJobWithLease204Response{}, nil
}

func optionalRequestArtifactWrites(items *[]runtimeapi.ArtifactWrite) []runtimeapi.ArtifactWrite {
	if items == nil {
		return nil
	}
	return *items
}

func (s *proxyServer) KeepAliveLease(ctx context.Context, request runtimeapi.KeepAliveLeaseRequestObject) (runtimeapi.KeepAliveLeaseResponseObject, error) {
	if isDelegationToken(request.Params.XJobDBLeaseToken) {
		return s.renewDelegation(ctx, request.Params.XJobDBLeaseToken, jobdb.JobKey{TenantId: request.TenantId, JobId: request.JobId}, request.LeaseId)
	}
	jobKey := jobdb.JobKey{TenantId: request.TenantId, JobId: request.JobId}
	claims, err := s.validatedLeaseClaims(ctx, request.Params.XJobDBLeaseToken, jobKey, request.LeaseId)
	if err != nil {
		return nil, err
	}
	ops, err := s.requireLeaseOps()
	if err != nil {
		return nil, err
	}
	leaseDuration := claims.leaseDuration()
	if renewal, ok := ops.(interface {
		RenewExecutionLeaseByID(context.Context, jobdb.JobKey, string, string, time.Duration) (jobdb.RenewableExecutionLease, error)
	}); ok {
		lease, err := renewal.RenewExecutionLeaseByID(ctx, jobKey, request.LeaseId, claims.WorkerID, leaseDuration)
		if err != nil {
			return nil, err
		}
		snapshot, err := s.toAPIExecutionLease(lease, leaseDuration)
		if err != nil {
			return nil, err
		}
		if claims.Principal != nil {
			snapshot.LeaseToken, err = s.tokens.mintWithPrincipal(jobKey, request.LeaseId, claims.WorkerID, claims.SchemaHash, lease.LeaseExpiry(), leaseDuration, claims.Principal, claims.Cell)
			if err != nil {
				return nil, err
			}
		}
		return runtimeapi.KeepAliveLease200JSONResponse{LeaseToken: snapshot.LeaseToken, Lease: &snapshot}, nil
	}
	leaseExpiresAt := time.Now().UTC().Add(leaseDuration)
	if renewal, ok := ops.(leaseRenewalRuntime); ok {
		var err error
		leaseExpiresAt, err = renewal.KeepAliveLeaseByIDWithExpiry(ctx, jobKey, request.LeaseId, claims.WorkerID, leaseDuration)
		if err != nil {
			return nil, err
		}
	} else {
		if err := ops.KeepAliveLeaseByID(ctx, jobKey, request.LeaseId, claims.WorkerID, leaseDuration); err != nil {
			return nil, err
		}
	}
	token, err := s.tokens.mintWithPrincipal(jobKey, request.LeaseId, claims.WorkerID, claims.SchemaHash, leaseExpiresAt, leaseDuration, claims.Principal, claims.Cell)
	if err != nil {
		return nil, err
	}
	return runtimeapi.KeepAliveLease200JSONResponse{
		LeaseToken: token,
	}, nil
}

func (s *proxyServer) RescheduleJobWithLease(ctx context.Context, request runtimeapi.RescheduleJobWithLeaseRequestObject) (runtimeapi.RescheduleJobWithLeaseResponseObject, error) {
	if request.Body == nil {
		return nil, badRequest("reschedule job body is required")
	}
	alternateAfter, err := fromAPIStdDurationValue(request.Body.AlternateAfter)
	if err != nil {
		return nil, badRequest(err.Error())
	}
	jobKey := jobdb.JobKey{TenantId: request.TenantId, JobId: request.JobId}
	claims, err := s.validatedLeaseClaims(ctx, request.Params.XJobDBLeaseToken, jobKey, request.LeaseId)
	if err != nil {
		return nil, err
	}
	ops, err := s.requireLeaseOps()
	if err != nil {
		return nil, err
	}
	err = ops.RescheduleJobWithLeaseByID(ctx, jobKey, request.LeaseId, claims.WorkerID, jobdb.RescheduleExecutionRequest{DependencyWait: request.Body.DependencyWait,
		AlternateAfter:      alternateAfter,
		AlternateRoute:      routePtrFromAPI(request.Body.AlternateRoute),
		NextRoute:           jobdb.Route(request.Body.NextRoute),
		TaskWait:            taskWaitFromAPI(request.Body.TaskWait),
		ClientPayloadUpdate: request.Body.ClientPayloadUpdate,
		WaitUntil:           request.Body.WaitUntil,
		WaitForJobIDs:       cloneStringSlice(request.Body.WaitForJobIds),
	})
	if err != nil {
		return nil, err
	}
	return runtimeapi.RescheduleJobWithLease204Response{}, nil
}

func (s *proxyServer) SubmitJobWithLease(ctx context.Context, request runtimeapi.SubmitJobWithLeaseRequestObject) (runtimeapi.SubmitJobWithLeaseResponseObject, error) {
	if request.Body == nil {
		return nil, badRequest("submit job body is required")
	}
	jobKey := jobdb.JobKey{TenantId: request.TenantId, JobId: request.ParentJobId}
	claims, err := s.validatedSubmissionLeaseClaims(ctx, request.Params.XJobDBLeaseToken, jobKey, request.LeaseId)
	if err != nil {
		return nil, err
	}
	ops, err := s.requireLeaseOps()
	if err != nil {
		return nil, err
	}
	req, err := submitJobRequestFromAPI(*request.Body, request.TenantId, "")
	if err != nil {
		return nil, badRequest(err.Error())
	}
	if req.Job.Supersede != "" {
		return nil, jobdb.ErrLeasePermissionDenied
	}
	ctx = leaseauth.WithClaims(ctx, claims.leaseAuthClaims())
	handle, err := ops.SubmitJobWithLeaseByID(ctx, jobKey, request.LeaseId, claims.WorkerID, req)
	if err != nil {
		return nil, err
	}
	return runtimeapi.SubmitJobWithLease200JSONResponse(toAPIJobHandle(handle)), nil
}

func (s *proxyServer) PutJobWithLease(ctx context.Context, request runtimeapi.PutJobWithLeaseRequestObject) (runtimeapi.PutJobWithLeaseResponseObject, error) {
	if request.Body == nil {
		return nil, badRequest("submit job body is required")
	}
	jobKey := jobdb.JobKey{TenantId: request.TenantId, JobId: request.ParentJobId}
	claims, err := s.validatedSubmissionLeaseClaims(ctx, request.Params.XJobDBLeaseToken, jobKey, request.LeaseId)
	if err != nil {
		return nil, err
	}
	ops, err := s.requireLeaseOps()
	if err != nil {
		return nil, err
	}
	req, err := submitJobRequestFromAPI(*request.Body, request.TenantId, request.ChildJobId)
	if err != nil {
		return nil, badRequest(err.Error())
	}
	if req.Job.Supersede != "" {
		return nil, jobdb.ErrLeasePermissionDenied
	}
	ctx = leaseauth.WithClaims(ctx, claims.leaseAuthClaims())
	handle, err := ops.SubmitJobWithLeaseByID(ctx, jobKey, request.LeaseId, claims.WorkerID, req)
	if err != nil {
		return nil, err
	}
	return runtimeapi.PutJobWithLease200JSONResponse(toAPIJobHandle(handle)), nil
}

func (s *proxyServer) SubmitRestartJobWithLease(ctx context.Context, request runtimeapi.SubmitRestartJobWithLeaseRequestObject) (runtimeapi.SubmitRestartJobWithLeaseResponseObject, error) {
	if request.Body == nil {
		return nil, badRequest("submit restart job body is required")
	}
	jobKey := jobdb.JobKey{TenantId: request.TenantId, JobId: request.ParentJobId}
	claims, err := s.validatedSubmissionLeaseClaims(ctx, request.Params.XJobDBLeaseToken, jobKey, request.LeaseId)
	if err != nil {
		return nil, err
	}
	ops, err := s.requireLeaseOps()
	if err != nil {
		return nil, err
	}
	req, err := submitRestartJobRequestFromAPI(*request.Body, request.TenantId, "")
	if err != nil {
		return nil, badRequest(err.Error())
	}
	if req.Job.Supersede != "" {
		return nil, jobdb.ErrLeasePermissionDenied
	}
	ctx = leaseauth.WithClaims(ctx, claims.leaseAuthClaims())
	handle, err := ops.SubmitRestartJobWithLeaseByID(ctx, jobKey, request.LeaseId, claims.WorkerID, req)
	if err != nil {
		return nil, err
	}
	return runtimeapi.SubmitRestartJobWithLease200JSONResponse(toAPIJobHandle(handle)), nil
}

func (s *proxyServer) PutRestartJobWithLease(ctx context.Context, request runtimeapi.PutRestartJobWithLeaseRequestObject) (runtimeapi.PutRestartJobWithLeaseResponseObject, error) {
	if request.Body == nil {
		return nil, badRequest("submit restart job body is required")
	}
	jobKey := jobdb.JobKey{TenantId: request.TenantId, JobId: request.ParentJobId}
	claims, err := s.validatedSubmissionLeaseClaims(ctx, request.Params.XJobDBLeaseToken, jobKey, request.LeaseId)
	if err != nil {
		return nil, err
	}
	ops, err := s.requireLeaseOps()
	if err != nil {
		return nil, err
	}
	req, err := submitRestartJobRequestFromAPI(*request.Body, request.TenantId, request.ChildJobId)
	if err != nil {
		return nil, badRequest(err.Error())
	}
	if req.Job.Supersede != "" {
		return nil, jobdb.ErrLeasePermissionDenied
	}
	ctx = leaseauth.WithClaims(ctx, claims.leaseAuthClaims())
	handle, err := ops.SubmitRestartJobWithLeaseByID(ctx, jobKey, request.LeaseId, claims.WorkerID, req)
	if err != nil {
		return nil, err
	}
	return runtimeapi.PutRestartJobWithLease200JSONResponse(toAPIJobHandle(handle)), nil
}

func (s *proxyServer) toAPIExecutionLease(lease jobdb.ExecutionLease, requestedDuration time.Duration) (runtimeapi.ExecutionLease, error) {
	snapshot := s.resourceSnapshot(lease.ExecutionState())
	state, err := executionStateToAPI(snapshot)
	if err != nil {
		return runtimeapi.ExecutionLease{}, err
	}
	token, err := s.tokens.mintForLease(lease, leaseTokenTTL(requestedDuration))
	if err != nil {
		return runtimeapi.ExecutionLease{}, err
	}
	// Publish the exact signed deadline; clients never decode private token claims.
	claims, err := s.tokens.parse(token)
	if err != nil {
		return runtimeapi.ExecutionLease{}, err
	}
	expiry, worker := claims.expiresAt(), claims.WorkerID
	return runtimeapi.ExecutionLease{
		Route:      runtimeapi.Route(lease.Route()),
		Job:        toAPIJobHandle(lease.Job()),
		LeaseId:    lease.LeaseID(),
		LeaseToken: token,
		ExpiresAt:  &expiry, WorkerId: &worker,
		ExecutionState: state, ClientPayload: lease.ClientPayload(), ClientPayloadRevision: strconv.FormatInt(lease.ClientPayloadRevision(), 10),
		SchemaHash: schemaHashPtr(leaseSchemaHash(lease)),
	}, nil
}

func metadataPredicatesFromAPI(predicates *[]runtimeapi.MetadataPredicate) ([]jobdb.MetadataPredicate, error) {
	if predicates == nil {
		return nil, nil
	}
	out := make([]jobdb.MetadataPredicate, 0, len(*predicates))
	for _, predicate := range *predicates {
		values := make([]any, 0, len(predicate.Values))
		for _, value := range predicate.Values {
			converted, err := metadataAPIValueToAny(value)
			if err != nil {
				return nil, err
			}
			values = append(values, converted)
		}
		out = append(out, jobdb.MetadataPredicate{
			Path:   append([]string(nil), predicate.Path...),
			Values: values,
		})
	}
	return out, nil
}

func fromAPIPrerequisites(prereqs *[]runtimeapi.JobPrerequisite) []jobdb.JobPrerequisite {
	if prereqs == nil {
		return nil
	}
	out := make([]jobdb.JobPrerequisite, 0, len(*prereqs))
	for _, prereq := range *prereqs {
		out = append(out, jobdb.JobPrerequisite{
			Condition: jobdb.JobPrereqCondition(prereq.Condition),
			JobID:     prereq.JobId,
		})
	}
	return out
}

type httpStatusError struct {
	status int
	err    error
}

func (e *httpStatusError) Error() string {
	if e.err == nil {
		return http.StatusText(e.status)
	}
	return e.err.Error()
}

func (e *httpStatusError) Unwrap() error { return e.err }

func badRequest(message string) error {
	return &httpStatusError{
		status: http.StatusBadRequest,
		err:    errors.New(message),
	}
}

func runtimeLeaseOps(runtime jobdb.ConsumerRuntime) leaseOperationRuntime {
	if runtime == nil {
		return nil
	}
	ops, _ := runtime.(leaseOperationRuntime)
	return ops
}

func runtimeSchemaRegistry(runtime jobdb.ConsumerRuntime) jobdb.JobSchemaRegistry {
	if runtime == nil {
		return nil
	}
	registry, _ := runtime.(jobdb.JobSchemaRegistry)
	return registry
}

func (s *proxyServer) requireLeaseOps() (leaseOperationRuntime, error) {
	if s == nil || s.leaseOps == nil {
		return nil, errors.New("runtime does not support tokenized lease operations")
	}
	return s.leaseOps, nil
}

func (s *proxyServer) requireSchemaRegistry() (jobdb.JobSchemaRegistry, error) {
	if s == nil || s.schemaRegistry == nil {
		return nil, &httpStatusError{
			status: http.StatusNotImplemented,
			err:    errors.New("runtime does not support job schema registry operations"),
		}
	}
	return s.schemaRegistry, nil
}

func (s *proxyServer) validatedLeaseClaims(ctx context.Context, token string, jobKey jobdb.JobKey, leaseID string) (leaseTokenClaims, error) {
	if isDelegationToken(token) {
		c, _, err := s.checkedDelegation(ctx, token, jobKey, leaseID)
		if err != nil {
			return leaseTokenClaims{}, err
		}
		return c.accessClaims(), nil
	}
	claims, err := s.tokens.validateAndParse(token, jobKey, leaseID, time.Now().UTC())
	if err != nil {
		return leaseTokenClaims{}, leaseTokenValidationError(err)
	}
	return claims, nil
}

// A signed token binds the requested parent, but cannot establish that its lease
// is still live. Enforce that boundary here for every provider, before dispatching
// child creation or an idempotent retry to its submission implementation.
func (s *proxyServer) validatedSubmissionLeaseClaims(ctx context.Context, token string, parent jobdb.JobKey, leaseID string) (leaseTokenClaims, error) {
	claims, err := s.validatedLeaseClaims(ctx, token, parent, leaseID)
	if err != nil {
		return leaseTokenClaims{}, err
	}
	if parent.Validate() != nil || leaseID == "" || claims.WorkerID == "" {
		return leaseTokenClaims{}, jobdb.ErrExecutionLeaseLost
	}
	checker, ok := s.runtime.(interface {
		ValidateExecutionLeaseByID(context.Context, jobdb.JobKey, string, string) (jobdb.LeaseValidity, error)
	})
	if !ok {
		return leaseTokenClaims{}, &httpStatusError{status: http.StatusNotImplemented, err: errors.New("runtime does not support live submission lease validation")}
	}
	validity, err := checker.ValidateExecutionLeaseByID(ctx, parent, leaseID, claims.WorkerID)
	if errors.Is(err, jobdb.ErrJobNotFound) {
		err = jobdb.ErrExecutionLeaseLost
	}
	if err != nil {
		return leaseTokenClaims{}, err
	}
	if !validity.ExpiresAt.After(time.Now()) || claims.Cell.CellID == "" ||
		claims.Cell.CellID != validity.Cell.CellID || claims.Cell.CellRepo != validity.Cell.CellRepo {
		return leaseTokenClaims{}, jobdb.ErrExecutionLeaseLost
	}
	return claims, nil
}

func writeAPIError(w http.ResponseWriter, status int, payload runtimeapi.ErrorResponse) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}

func derefInt(value *int) int {
	if value == nil {
		return 0
	}
	return *value
}

func derefInt64(value *int64) int64 {
	if value == nil {
		return 0
	}
	return *value
}

func derefTime(value *time.Time) time.Time {
	if value == nil {
		return time.Time{}
	}
	return value.UTC()
}

func cloneStringSlice(values *[]string) []string {
	if values == nil {
		return nil
	}
	if *values == nil {
		return nil
	}
	return append([]string{}, (*values)...)
}

func writePayloadSizeError(w http.ResponseWriter, err error) bool {
	if !errors.Is(err, jobdb.ErrChapterApplicationPayloadTooLarge) {
		return false
	}
	message := jobdb.ErrChapterApplicationPayloadTooLarge.Error()
	var size *jobdb.ChapterApplicationPayloadError
	if errors.As(err, &size) && size != nil {
		message = size.Error()
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusRequestEntityTooLarge)
	_ = json.NewEncoder(w).Encode(struct {
		Code    string                                `json:"code"`
		Message string                                `json:"message"`
		Details *jobdb.ChapterApplicationPayloadError `json:"details,omitempty"`
	}{jobdb.ChapterApplicationPayloadTooLargeCode, message, size})
	return true
}

// resourceSnapshot preserves discovery only when this transport can honor it.
func (s *proxyServer) resourceSnapshot(snapshot jobdb.ExecutionState) jobdb.ExecutionState {
	snapshot = jobdb.CloneExecutionState(snapshot)
	_, transport := s.runtime.(jobdb.ResourceBackoffTransport)
	_, reader := s.runtime.(jobdb.ResourceBackoffReceiptReader)
	if !transport || !reader {
		snapshot.ResourceBackoff = nil
	} else if snapshot.ResourceBackoff != nil && !s.tokens.stable {
		snapshot.ResourceBackoff.DurabilityVersion = 0
	}
	return snapshot
}
