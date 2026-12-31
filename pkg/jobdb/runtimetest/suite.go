package runtimetest

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/celltest"
	"github.com/colony-2/jobdb/pkg/jobdb/provider/runtimecodec"
)

func appTaskAttemptChapterForTest(t *testing.T, ordinal int64, taskType string, inputHash string, data []byte, metadata json.RawMessage) jobdb.Chapter {
	t.Helper()
	chapterMetadata, err := runtimecodec.ChapterMetadataFromJSON(metadata)
	if err != nil {
		t.Fatalf("chapter metadata: %v", err)
	}
	return jobdb.Chapter{
		Ordinal:   ordinal,
		TaskType:  taskType,
		InputHash: inputHash,
		CreatedAt: time.Now().UTC(),
		Metadata:  chapterMetadata,
		Body: jobdb.TaskAttemptOutcomeChapter{Outcome: jobdb.ApplicationOutputOutcome{
			Output: jobdb.ApplicationOutputBytes{Data: append([]byte(nil), data...)},
		}},
	}
}

func appChapterPayloadForTest(t *testing.T, chapter jobdb.Chapter) []byte {
	t.Helper()
	payloadKind, payload, err := runtimecodec.ChapterPayload(chapter)
	if err != nil {
		t.Fatalf("chapter payload: %v", err)
	}
	if payloadKind != runtimecodec.PayloadKindApp {
		t.Fatalf("payload kind = %s, want %s", payloadKind, runtimecodec.PayloadKindApp)
	}
	return payload
}

func leaseTokenForTest(lease jobdb.ExecutionLease) string {
	if leaseWithToken, ok := lease.(interface{ LeaseToken() string }); ok {
		return leaseWithToken.LeaseToken()
	}
	return ""
}

func RunRuntimeConformance(t *testing.T, harnesses ...Harness) {
	t.Helper()
	if len(harnesses) == 0 {
		t.Fatal("runtimetest: at least one harness is required")
	}
	t.Run("submission_availability", func(t *testing.T) { RunSubmissionAvailabilityConformance(t, harnesses...) })
	t.Run("crash_concern_excludes_ready_work", func(t *testing.T) {
		runCrashConcern(t, harnesses)
	})
	t.Run("schema_registry", func(t *testing.T) {
		runSchemaRegistry(t, harnesses)
	})
	t.Run("execution_lease_submit_job_tracks_parent", func(t *testing.T) {
		runExecutionLeaseSubmitJobTracksParent(t, harnesses)
	})
	t.Run("submission_restart_boundaries", func(t *testing.T) { runSubmissionRestartBoundaries(t, harnesses) })
	t.Run("restart_clones_metadata", func(t *testing.T) {
		runRestartClonesMetadata(t, harnesses)
	})
	t.Run("chapter_and_artifact_round_trip", func(t *testing.T) {
		runChapterAndArtifactRoundTrip(t, harnesses)
	})
	t.Run("available_routes", func(t *testing.T) { RunAvailableRoutesConformance(t, harnesses...) })
	t.Run("long_poll", func(t *testing.T) { RunLongPollConformance(t, harnesses...) })
	t.Run("typed_routes", func(t *testing.T) { RunRouteConformance(t, harnesses...) })
	t.Run("lease_events", func(t *testing.T) {
		for _, h := range harnesses {
			t.Run(h.Name, func(t *testing.T) {
				f := h.New(t)
				if f.Cleanup != nil {
					t.Cleanup(func() {
						if err := f.Cleanup(context.Background()); err != nil {
							t.Error(err)
						}
					})
				}
				_, err := jobdb.ListLeaseEvents(celltest.Context(context.Background()), f.Runtime, jobdb.ListLeaseEventsRequest{TenantID: "lease-event-probe"})
				if err != nil {
					t.Fatal(err)
				}
				RunLeaseEventConformance(t, h)
			})
		}
	})
	t.Run("client_payload", func(t *testing.T) { RunClientPayloadConformance(t, harnesses...) })
	t.Run("completion_summaries", func(t *testing.T) { runCompletionSummaries(t, harnesses) })
	t.Run("lease_operations", func(t *testing.T) {
		runLeaseOperations(t, harnesses)
	})
	t.Run("poll_work_requires_tenant", func(t *testing.T) {
		runPollWorkRequiresTenant(t, harnesses)
	})
	t.Run("explicit_job_id_conflict_classes", func(t *testing.T) {
		runExplicitJobIDConflictClasses(t, harnesses)
	})
	t.Run("explicit_job_id_tenant_scoped", func(t *testing.T) {
		runExplicitJobIDTenantScoped(t, harnesses)
	})
	t.Run("poll_work_metadata_filtering", func(t *testing.T) {
		runPollWorkMetadataFiltering(t, harnesses)
	})
	t.Run("get_job_lease", func(t *testing.T) {
		runGetJobLease(t, harnesses)
	})
}

func runSchemaRegistry(t *testing.T, harnesses []Harness) {
	for _, harness := range harnesses {
		harness := harness
		t.Run(harness.Name, func(t *testing.T) {
			if !harness.Capabilities.SchemaRegistry {
				t.Skip("runtime does not support schema registry")
			}
			built := buildFixture(t, harness)
			defer built.Shutdown(t)
			if built.SchemaRegistry == nil {
				t.Fatalf("%s fixture schema registry is required", harness.Name)
			}

			ctx, cancel := context.WithTimeout(celltest.Context(context.Background()), 20*time.Second)
			defer cancel()

			tenantID := "tenant-schema-" + safeHarnessName(harness.Name)
			schema := json.RawMessage(`{"description":"conformance","chapterShape":true}`)
			registered, err := built.SchemaRegistry.RegisterJobSchema(ctx, jobdb.RegisterJobSchemaRequest{
				TenantId: tenantID,
				Schema:   schema,
			})
			if err != nil {
				t.Fatalf("register schema: %v", err)
			}
			if registered.SchemaHash == "" || registered.State != jobdb.JobSchemaStateActive {
				t.Fatalf("unexpected registered schema %+v", registered)
			}
			got, err := built.SchemaRegistry.GetJobSchema(ctx, jobdb.JobSchemaKey{
				TenantId:   tenantID,
				SchemaHash: registered.SchemaHash,
			})
			if err != nil {
				t.Fatalf("get schema: %v", err)
			}
			if got.SchemaHash != registered.SchemaHash || got.State != jobdb.JobSchemaStateActive {
				t.Fatalf("unexpected stored schema %+v", got)
			}
			active, err := built.SchemaRegistry.ListJobSchemas(ctx, jobdb.ListJobSchemasRequest{TenantId: tenantID})
			if err != nil {
				t.Fatalf("list active schemas: %v", err)
			}
			if len(active.Schemas) != 1 || active.Schemas[0].SchemaHash != registered.SchemaHash {
				t.Fatalf("active schemas = %+v, want %s", active.Schemas, registered.SchemaHash)
			}

			handle, err := celltest.Submit(built.Runtime, ctx, jobdb.SubmitJobRequest{
				Job: jobdb.SubmitJob{Cell: "test", CellRepo: "example.test/test",
					TenantId: tenantID,
					JobID:    "schema-runtime-submit",
					JobType:  "schema-runtime-job",
					Data:     NumberTaskData(1),
					Schema:   &jobdb.JobSchemaSelector{Hash: registered.SchemaHash},
				},
				RequestTime: time.Now().UTC(),
			})
			if err != nil {
				t.Fatalf("submit schema-selected job: %v", err)
			}
			info, err := built.Runtime.GetJob(ctx, handle.JobKey)
			if err != nil {
				t.Fatalf("get schema-selected job: %v", err)
			}
			if info.SchemaHash != registered.SchemaHash {
				t.Fatalf("job schema hash = %q, want %q", info.SchemaHash, registered.SchemaHash)
			}

			archived, err := built.SchemaRegistry.ArchiveJobSchema(ctx, jobdb.JobSchemaKey{
				TenantId:   tenantID,
				SchemaHash: registered.SchemaHash,
			})
			if err != nil {
				t.Fatalf("archive schema: %v", err)
			}
			if archived.State != jobdb.JobSchemaStateArchived || archived.ArchivedAt == nil {
				t.Fatalf("schema was not archived: %+v", archived)
			}
			all, err := built.SchemaRegistry.ListJobSchemas(ctx, jobdb.ListJobSchemasRequest{
				TenantId: tenantID,
				State:    jobdb.JobSchemaListStateAll,
			})
			if err != nil {
				t.Fatalf("list all schemas: %v", err)
			}
			if len(all.Schemas) != 1 || all.Schemas[0].State != jobdb.JobSchemaStateArchived {
				t.Fatalf("all schemas = %+v, want archived schema", all.Schemas)
			}
			_, err = celltest.Submit(built.Runtime, ctx, jobdb.SubmitJobRequest{
				Job: jobdb.SubmitJob{Cell: "test", CellRepo: "example.test/test",
					TenantId: tenantID,
					JobID:    "schema-archived-submit",
					JobType:  "schema-runtime-job",
					Data:     NumberTaskData(1),
					Schema:   &jobdb.JobSchemaSelector{Hash: registered.SchemaHash},
				},
				RequestTime: time.Now().UTC(),
			})
			if !errors.Is(err, jobdb.ErrJobSchemaArchived) {
				t.Fatalf("submit archived schema error = %v, want ErrJobSchemaArchived", err)
			}
			_, err = built.SchemaRegistry.RegisterJobSchema(ctx, jobdb.RegisterJobSchemaRequest{
				TenantId: tenantID,
				Schema:   json.RawMessage(`{"chapterShape":{"type":"not-a-real-type"}}`),
			})
			if !errors.Is(err, jobdb.ErrJobSchemaValidation) {
				t.Fatalf("register invalid schema error = %v, want ErrJobSchemaValidation", err)
			}
		})
	}
}

func runExecutionLeaseSubmitJobTracksParent(t *testing.T, harnesses []Harness) {
	for _, harness := range harnesses {
		harness := harness
		t.Run(harness.Name, func(t *testing.T) {
			if !harness.Capabilities.Leases {
				t.Skip("runtime does not support leases")
			}
			built := buildFixture(t, harness)
			defer built.Shutdown(t)
			assertExecutionLeaseSubmitJobTracksParent(t, built)
		})
	}
}

func assertExecutionLeaseSubmitJobTracksParent(t *testing.T, built *builtFixture) {
	t.Helper()
	ctx, cancel := context.WithTimeout(celltest.Context(context.Background()), 20*time.Second)
	defer cancel()

	const parentType = "parent-tracking-parent"
	parent, err := celltest.Submit(built.Runtime, ctx, jobdb.SubmitJobRequest{
		Job: jobdb.SubmitJob{Cell: "test", CellRepo: "example.test/test",
			TenantId: built.WorkerTenantID,
			JobID:    "parent-tracking-root",
			JobType:  parentType,
			Data:     NumberTaskData(1),
		},
		RequestTime: time.Now().UTC(),
	})
	if err != nil {
		t.Fatalf("submit parent job: %v", err)
	}

	lease, err := built.Runtime.GetJobLease(ctx, jobdb.GetJobLeaseRequest{
		JobKey:        parent.JobKey,
		WorkerID:      "parent-tracking-worker",
		Routes:        []jobdb.Route{{JobType: parentType}},
		LeaseDuration: 5 * time.Second,
	})
	if err != nil {
		t.Fatalf("get parent lease: %v", err)
	}
	if lease == nil {
		t.Fatal("expected parent lease")
	}

	child, err := lease.SubmitJob(ctx, jobdb.SubmitJobRequest{
		Job: jobdb.SubmitJob{Cell: "test", CellRepo: "example.test/test",
			JobID:   "parent-tracking-child",
			JobType: "parent-tracking-child-type",
			Data:    NumberTaskData(2),
		},
		RequestTime: time.Now().UTC(),
	})
	if err != nil {
		t.Fatalf("submit child job through lease: %v", err)
	}
	if child.JobKey.TenantId != parent.JobKey.TenantId {
		t.Fatalf("child tenant = %q, want %q", child.JobKey.TenantId, parent.JobKey.TenantId)
	}

	const restartSourceType = "parent-tracking-restart-source"
	restartSource, err := celltest.Submit(built.Runtime, ctx, jobdb.SubmitJobRequest{
		Job: jobdb.SubmitJob{Cell: "test", CellRepo: "example.test/test",
			TenantId: built.WorkerTenantID,
			JobID:    "parent-tracking-restart-source",
			JobType:  restartSourceType,
			Data:     NumberTaskData(3),
		},
		RequestTime: time.Now().UTC(),
	})
	if err != nil {
		t.Fatalf("submit restart source job: %v", err)
	}
	restartSourceLease, err := built.Runtime.GetJobLease(ctx, jobdb.GetJobLeaseRequest{
		JobKey:        restartSource.JobKey,
		WorkerID:      "parent-tracking-source-worker",
		Routes:        []jobdb.Route{{JobType: restartSourceType}},
		LeaseDuration: 5 * time.Second,
	})
	if err != nil {
		t.Fatalf("get restart source lease: %v", err)
	}
	if restartSourceLease == nil {
		t.Fatal("expected restart source lease")
	}
	completeLeaseForTest(t, ctx, restartSourceLease, 1)

	restartChild, err := lease.SubmitRestartJob(ctx, jobdb.SubmitRestartJobRequest{
		Job: jobdb.SubmitRestartJob{Cell: "test",
			JobID:          "parent-tracking-restart-child",
			PriorJobKey:    restartSource.JobKey,
			LastStepToKeep: 0,
		},
		RequestTime: time.Now().UTC(),
	})
	if err != nil {
		t.Fatalf("submit child restart job through lease: %v", err)
	}
	if restartChild.JobKey.TenantId != parent.JobKey.TenantId {
		t.Fatalf("restart child tenant = %q, want %q", restartChild.JobKey.TenantId, parent.JobKey.TenantId)
	}

	children, err := built.Runtime.ListJobs(ctx, jobdb.ListJobsRequest{
		TenantIds:    []string{parent.JobKey.TenantId},
		JobKeys:      []jobdb.JobKey{parent.JobKey, child.JobKey, restartChild.JobKey},
		ParentJobIDs: []string{parent.JobKey.JobId},
		PageSize:     10,
	})
	if err != nil {
		t.Fatalf("list child jobs by parent: %v", err)
	}
	if len(children.Jobs) != 2 {
		t.Fatalf("listed children = %d, want 2", len(children.Jobs))
	}
	listedChildren := make(map[jobdb.JobKey]jobdb.JobSummary, len(children.Jobs))
	for _, childSummary := range children.Jobs {
		listedChildren[childSummary.JobKey] = childSummary
		if childSummary.ParentJobID != parent.JobKey.JobId {
			t.Fatalf("listed child parent = %q, want %q", childSummary.ParentJobID, parent.JobKey.JobId)
		}
	}
	if _, ok := listedChildren[child.JobKey]; !ok {
		t.Fatalf("submitted child %+v not listed in %+v", child.JobKey, children.Jobs)
	}
	if _, ok := listedChildren[restartChild.JobKey]; !ok {
		t.Fatalf("submitted restart child %+v not listed in %+v", restartChild.JobKey, children.Jobs)
	}

	roots, err := built.Runtime.ListJobs(ctx, jobdb.ListJobsRequest{
		TenantIds: []string{parent.JobKey.TenantId},
		JobKeys:   []jobdb.JobKey{parent.JobKey, child.JobKey, restartChild.JobKey},
		RootOnly:  true,
		PageSize:  10,
	})
	if err != nil {
		t.Fatalf("list root jobs: %v", err)
	}
	if len(roots.Jobs) != 1 {
		t.Fatalf("listed roots = %d, want 1", len(roots.Jobs))
	}
	if roots.Jobs[0].JobKey != parent.JobKey {
		t.Fatalf("listed root key = %+v, want %+v", roots.Jobs[0].JobKey, parent.JobKey)
	}
	if roots.Jobs[0].ParentJobID != "" {
		t.Fatalf("root parent = %q, want empty", roots.Jobs[0].ParentJobID)
	}

	if _, err := built.Runtime.ListJobs(ctx, jobdb.ListJobsRequest{
		TenantIds:    []string{parent.JobKey.TenantId},
		ParentJobIDs: []string{parent.JobKey.JobId},
		RootOnly:     true,
	}); err == nil {
		t.Fatal("expected list error when RootOnly and ParentJobIDs are combined")
	}
}

func runChapterAndArtifactRoundTrip(t *testing.T, harnesses []Harness) {
	for _, harness := range harnesses {
		harness := harness
		t.Run(harness.Name, func(t *testing.T) {
			if !harness.Capabilities.RuntimeStorage {
				t.Skip("runtime does not support chapter/artifact storage")
			}

			built := buildFixture(t, harness)
			defer built.Shutdown(t)

			ctx, cancel := context.WithTimeout(celltest.Context(context.Background()), 20*time.Second)
			defer cancel()

			handle, err := celltest.Submit(built.Runtime, ctx, jobdb.SubmitJobRequest{
				Job: jobdb.SubmitJob{Cell: "test", CellRepo: "example.test/test",
					TenantId: built.WorkerTenantID,
					JobType:  "manual-storage",
					Data:     NumberTaskData(1),
				},
				RequestTime: time.Now().UTC(),
			})
			if err != nil {
				t.Fatalf("start job for chapter storage: %v", err)
			}

			lease, err := built.Runtime.GetJobLease(ctx, jobdb.GetJobLeaseRequest{
				JobKey:        handle.JobKey,
				WorkerID:      "runtime-storage-test",
				Routes:        []jobdb.Route{{JobType: "manual-storage"}},
				LeaseDuration: 2 * time.Second,
			})
			if err != nil {
				t.Fatalf("get job lease: %v", err)
			}
			if lease == nil {
				t.Fatal("expected lease for chapter storage test")
			}

			artifactBytes := []byte("hello runtime")
			req := jobdb.PutChapterRequest{
				LeaseID:    lease.LeaseID(),
				LeaseToken: leaseTokenForTest(lease),
				Ref: jobdb.ChapterRef{
					JobKey:  handle.JobKey,
					Ordinal: 1,
				},
				Chapter: appTaskAttemptChapterForTest(t, 1, "manual", "manual-input-hash", []byte(`{"n":99}`), nil),
				ArtifactUploads: []jobdb.ArtifactUpload{
					{
						Name: "hello.txt",
						Size: int64(len(artifactBytes)),
						Open: func() (io.ReadCloser, error) {
							return io.NopCloser(bytes.NewReader(artifactBytes)), nil
						},
					},
				},
			}
			if err := built.Runtime.PutChapter(ctx, req); err != nil {
				t.Fatalf("put chapter: %v", err)
			}

			storedChapter, err := built.Runtime.GetChapter(ctx, req.Ref)
			if err != nil {
				t.Fatalf("get chapter: %v", err)
			}
			if storedChapter.Ordinal != 1 || storedChapter.TaskType != "manual" {
				t.Fatalf("unexpected stored chapter %+v", storedChapter)
			}
			if payload := appChapterPayloadForTest(t, storedChapter); string(payload) != `{"n":99}` {
				t.Fatalf("unexpected chapter payload %s", payload)
			}
			if len(storedChapter.Artifacts) != 1 || storedChapter.Artifacts[0].Name != "hello.txt" {
				t.Fatalf("unexpected stored artifacts %+v", storedChapter.Artifacts)
			}
			reader, err := built.Runtime.OpenArtifact(ctx, jobdb.ArtifactRef{
				JobKey:  handle.JobKey,
				Ordinal: 1,
				Name:    storedChapter.Artifacts[0].Name,
				Digest:  storedChapter.Artifacts[0].Digest,
			})
			if err != nil {
				t.Fatalf("open artifact: %v", err)
			}
			rc, err := reader.Open()
			if err != nil {
				t.Fatalf("artifact open: %v", err)
			}
			data, err := io.ReadAll(rc)
			_ = rc.Close()
			if err != nil {
				t.Fatalf("read artifact: %v", err)
			}
			if string(data) != string(artifactBytes) {
				t.Fatalf("unexpected artifact bytes %q", string(data))
			}

			completeLeaseForTest(t, ctx, lease, 2)
		})
	}
}

func runLeaseOperations(t *testing.T, harnesses []Harness) {
	for _, harness := range harnesses {
		harness := harness
		t.Run(harness.Name, func(t *testing.T) {
			if !harness.Capabilities.Leases {
				t.Skip("runtime does not support leases")
			}

			built := buildFixture(t, harness)
			defer built.Shutdown(t)

			ctx, cancel := context.WithTimeout(celltest.Context(context.Background()), 20*time.Second)
			defer cancel()

			handle, err := celltest.Submit(built.Runtime, ctx, jobdb.SubmitJobRequest{
				Job: jobdb.SubmitJob{Cell: "test", CellRepo: "example.test/test",
					TenantId: built.WorkerTenantID,
					JobType:  "lease-job",
					Data:     NumberTaskData(7),
				},
				RequestTime: time.Now().UTC(),
			})
			if err != nil {
				t.Fatalf("start job: %v", err)
			}

			leases, err := built.Runtime.PollWork(ctx, jobdb.PollWorkRequest{
				TenantId: handle.JobKey.TenantId,
				WorkerID: "lease-worker",
				Routes:   []jobdb.Route{{JobType: "lease-job"}},
				Limit:    1,
			})
			if err != nil {
				t.Fatalf("poll work: %v", err)
			}
			if len(leases) != 1 {
				t.Fatalf("expected 1 lease, got %d", len(leases))
			}
			if leases[0].Job().JobKey != handle.JobKey {
				t.Fatalf("unexpected lease job %+v", leases[0].Job().JobKey)
			}
			if leases[0].Route() != (jobdb.Route{JobType: "lease-job"}) {
				t.Fatalf("unexpected route %q", leases[0].Route())
			}
			if err := leases[0].KeepAlive(ctx); err != nil {
				t.Fatalf("keepalive: %v", err)
			}
			if err := leases[0].Reschedule(ctx, jobdb.RescheduleExecutionRequest{
				NextRoute:           jobdb.Route{JobType: "lease-job"},
				ClientPayloadUpdate: &jobdb.ClientPayloadUpdate{Mode: "reset", Value: json.RawMessage(`{"kind":"rescheduled"}`), ExpectedRevision: new(int64)},
			}); err != nil {
				t.Fatalf("reschedule: %v", err)
			}

			leases, err = built.Runtime.PollWork(ctx, jobdb.PollWorkRequest{
				TenantId: handle.JobKey.TenantId,
				WorkerID: "lease-worker",
				Routes:   []jobdb.Route{{JobType: "lease-job"}},
				Limit:    1,
			})
			if err != nil {
				t.Fatalf("poll work second time: %v", err)
			}
			if len(leases) != 1 {
				t.Fatalf("expected 1 lease after reschedule, got %d", len(leases))
			}
			payload := map[string]string{}
			if err := json.Unmarshal(leases[0].ClientPayload(), &payload); err != nil {
				t.Fatalf("unmarshal lease payload: %v", err)
			}
			if payload["kind"] != "rescheduled" {
				t.Fatalf("unexpected lease payload %+v", payload)
			}
			completeLeaseForTest(t, ctx, leases[0], 1)

			WaitForRuntimeStatus(t, ctx, built.Runtime, handle.JobKey, jobdb.JobStatusCompleted)
		})
	}
}

func runPollWorkRequiresTenant(t *testing.T, harnesses []Harness) {
	for _, harness := range harnesses {
		harness := harness
		t.Run(harness.Name, func(t *testing.T) {
			built := buildFixture(t, harness)
			defer built.Shutdown(t)

			ctx, cancel := context.WithTimeout(celltest.Context(context.Background()), 5*time.Second)
			defer cancel()

			_, err := built.Runtime.PollWork(ctx, jobdb.PollWorkRequest{
				WorkerID: "tenant-required-worker",
				Routes:   []jobdb.Route{{JobType: "tenant-required-job"}},
				Limit:    1,
			})
			if err == nil {
				t.Fatal("expected PollWork without tenantId to fail")
			}
		})
	}
}

func runExplicitJobIDConflictClasses(t *testing.T, harnesses []Harness) {
	baseRunPolicy := jobdb.RunPolicy{
		Retry: jobdb.RetryPolicy{
			MaximumAttempts: 3,
			InitialInterval: jobdb.Duration(250 * time.Millisecond),
		},
	}
	basePrereqs := []jobdb.JobPrerequisite{{JobID: "dep-a", Condition: jobdb.JobPrereqSuccess}}

	testCases := []struct {
		name            string
		expectedMessage string
		mutate          func(jobdb.SubmitJob) jobdb.SubmitJob
	}{
		{
			name:            "job-type",
			expectedMessage: "different job type",
			mutate: func(job jobdb.SubmitJob) jobdb.SubmitJob {
				job.JobType = "shape-other"
				return job
			},
		},
		{
			name:            "input",
			expectedMessage: "different input",
			mutate: func(job jobdb.SubmitJob) jobdb.SubmitJob {
				job.Data = NumberTaskData(2)
				return job
			},
		},
		{
			name:            "metadata",
			expectedMessage: "different metadata",
			mutate: func(job jobdb.SubmitJob) jobdb.SubmitJob {
				job.Metadata = json.RawMessage(`{"queue":"green"}`)
				return job
			},
		},
		{
			name:            "run-policy",
			expectedMessage: "different run policy",
			mutate: func(job jobdb.SubmitJob) jobdb.SubmitJob {
				job.RunPolicy.Retry.MaximumAttempts = 5
				return job
			},
		},
		{
			name:            "prerequisites",
			expectedMessage: "different prerequisites",
			mutate: func(job jobdb.SubmitJob) jobdb.SubmitJob {
				job.Prerequisites = []jobdb.JobPrerequisite{{JobID: "dep-b", Condition: jobdb.JobPrereqComplete}}
				return job
			},
		},
	}

	for _, harness := range harnesses {
		harness := harness
		t.Run(harness.Name, func(t *testing.T) {
			for _, tc := range testCases {
				tc := tc
				t.Run(tc.name, func(t *testing.T) {
					built := buildFixture(t, harness)
					defer built.Shutdown(t)

					ctx, cancel := context.WithTimeout(celltest.Context(context.Background()), 20*time.Second)
					defer cancel()

					base := jobdb.SubmitJob{Cell: "test", CellRepo: "example.test/test",
						TenantId:  built.WorkerTenantID,
						JobID:     "explicit-shape-" + tc.name,
						JobType:   "shape-base",
						Data:      NumberTaskData(1),
						Metadata:  json.RawMessage(`{"queue":"blue"}`),
						RunPolicy: baseRunPolicy,
						Prerequisites: append([]jobdb.JobPrerequisite(nil),
							basePrereqs...,
						),
					}
					for _, depID := range []string{"dep-a", "dep-b"} {
						if _, err := celltest.Submit(built.Runtime, ctx, jobdb.SubmitJobRequest{
							Job: jobdb.SubmitJob{Cell: "test", CellRepo: "example.test/test",
								TenantId: base.TenantId,
								JobID:    depID,
								JobType:  "dep-job",
								Data:     NumberTaskData(0),
							},
							RequestTime: time.Now().UTC(),
						}); err != nil {
							t.Fatalf("seed prerequisite %s: %v", depID, err)
						}
					}
					if _, err := celltest.Submit(built.Runtime, ctx, jobdb.SubmitJobRequest{
						Job:         base,
						RequestTime: time.Now().UTC(),
					}); err != nil {
						t.Fatalf("submit base explicit job id: %v", err)
					}

					_, err := celltest.Submit(built.Runtime, ctx, jobdb.SubmitJobRequest{
						Job:         tc.mutate(base),
						RequestTime: time.Now().UTC(),
					})
					if !errors.Is(err, jobdb.ErrConflict) {
						t.Fatalf("expected %s conflict, got %v", tc.name, err)
					}
					if !strings.Contains(err.Error(), tc.expectedMessage) {
						t.Fatalf("expected %s message %q, got %v", tc.name, tc.expectedMessage, err)
					}
				})
			}
		})
	}
}

func runExplicitJobIDTenantScoped(t *testing.T, harnesses []Harness) {
	for _, harness := range harnesses {
		harness := harness
		t.Run(harness.Name, func(t *testing.T) {
			built := buildFixture(t, harness)
			defer built.Shutdown(t)

			ctx, cancel := context.WithTimeout(celltest.Context(context.Background()), 20*time.Second)
			defer cancel()

			reqA := jobdb.SubmitJobRequest{
				Job: jobdb.SubmitJob{Cell: "test", CellRepo: "example.test/test",
					TenantId: "tenant-explicit-scope-a-" + harness.Name,
					JobID:    "shared-explicit-id",
					JobType:  "tenant-scope-job",
					Data:     NumberTaskData(1),
				},
				RequestTime: time.Now().UTC(),
			}
			reqB := jobdb.SubmitJobRequest{
				Job: jobdb.SubmitJob{Cell: "test", CellRepo: "example.test/test",
					TenantId: "tenant-explicit-scope-b-" + harness.Name,
					JobID:    reqA.Job.JobID,
					JobType:  reqA.Job.JobType,
					Data:     reqA.Job.Data,
				},
				RequestTime: time.Now().UTC(),
			}

			handleA, err := celltest.Submit(built.Runtime, ctx, reqA)
			if err != nil {
				t.Fatalf("submit tenant A explicit job id: %v", err)
			}
			handleB, err := celltest.Submit(built.Runtime, ctx, reqB)
			if err != nil {
				t.Fatalf("submit tenant B explicit job id: %v", err)
			}
			if handleA.JobKey == handleB.JobKey {
				t.Fatalf("expected tenant-scoped job keys, got %+v and %+v", handleA.JobKey, handleB.JobKey)
			}

			repeatA, err := celltest.Submit(built.Runtime, ctx, reqA)
			if err != nil {
				t.Fatalf("repeat tenant A explicit job id: %v", err)
			}
			if repeatA.JobKey != handleA.JobKey {
				t.Fatalf("unexpected tenant A matching handle %+v", repeatA.JobKey)
			}

			listedA, err := built.Runtime.ListJobs(ctx, jobdb.ListJobsRequest{
				TenantIds: []string{reqA.Job.TenantId},
				JobKeys:   []jobdb.JobKey{handleA.JobKey},
				PageSize:  10,
			})
			if err != nil {
				t.Fatalf("list tenant A explicit job id: %v", err)
			}
			if len(listedA.Jobs) != 1 {
				t.Fatalf("expected 1 tenant A logical job, got %d", len(listedA.Jobs))
			}

			listedB, err := built.Runtime.ListJobs(ctx, jobdb.ListJobsRequest{
				TenantIds: []string{reqB.Job.TenantId},
				JobKeys:   []jobdb.JobKey{handleB.JobKey},
				PageSize:  10,
			})
			if err != nil {
				t.Fatalf("list tenant B explicit job id: %v", err)
			}
			if len(listedB.Jobs) != 1 {
				t.Fatalf("expected 1 tenant B logical job, got %d", len(listedB.Jobs))
			}
		})
	}
}

func runPollWorkMetadataFiltering(t *testing.T, harnesses []Harness) {
	for _, harness := range harnesses {
		harness := harness
		t.Run(harness.Name, func(t *testing.T) {
			built := buildFixture(t, harness)
			defer built.Shutdown(t)

			ctx, cancel := context.WithTimeout(celltest.Context(context.Background()), 20*time.Second)
			defer cancel()

			matching, err := celltest.Submit(built.Runtime, ctx, jobdb.SubmitJobRequest{
				Job: jobdb.SubmitJob{Cell: "test", CellRepo: "example.test/test",
					TenantId: built.WorkerTenantID,
					JobID:    "metadata-blue-" + harness.Name,
					JobType:  "metadata-job",
					Data:     NumberTaskData(11),
					Metadata: json.RawMessage(`{"queue":"blue"}`),
				},
				RequestTime: time.Now().UTC(),
			})
			if err != nil {
				t.Fatalf("submit matching job: %v", err)
			}
			if _, err := celltest.Submit(built.Runtime, ctx, jobdb.SubmitJobRequest{
				Job: jobdb.SubmitJob{Cell: "test", CellRepo: "example.test/test",
					TenantId: built.WorkerTenantID,
					JobID:    "metadata-green-" + harness.Name,
					JobType:  "metadata-job",
					Data:     NumberTaskData(13),
					Metadata: json.RawMessage(`{"queue":"green"}`),
				},
				RequestTime: time.Now().UTC(),
			}); err != nil {
				t.Fatalf("submit non-matching job: %v", err)
			}

			leases, err := built.Runtime.PollWork(ctx, jobdb.PollWorkRequest{
				TenantId:      matching.JobKey.TenantId,
				WorkerID:      "metadata-worker",
				Routes:        []jobdb.Route{{JobType: "metadata-job"}},
				Limit:         1,
				LeaseDuration: 1500 * time.Millisecond,
				MetadataEquals: []jobdb.MetadataPredicate{{
					Path:   []string{"queue"},
					Values: []any{"blue"},
				}},
			})
			if err != nil {
				t.Fatalf("poll work with metadata filter: %v", err)
			}
			if len(leases) != 1 {
				t.Fatalf("expected 1 metadata-filtered lease, got %d", len(leases))
			}
			if leases[0].Job().JobKey != matching.JobKey {
				t.Fatalf("unexpected metadata-filtered lease job %+v", leases[0].Job().JobKey)
			}
			completeLeaseForTest(t, ctx, leases[0], 1)

			misses, err := built.Runtime.PollWork(ctx, jobdb.PollWorkRequest{
				TenantId: matching.JobKey.TenantId,
				WorkerID: "metadata-worker",
				Routes:   []jobdb.Route{{JobType: "metadata-job"}},
				Limit:    1,
				MetadataEquals: []jobdb.MetadataPredicate{{
					Path:   []string{"queue"},
					Values: []any{"red"},
				}},
			})
			if err != nil {
				t.Fatalf("poll work with metadata miss filter: %v", err)
			}
			if len(misses) != 0 {
				t.Fatalf("expected no metadata-filtered lease miss, got %d", len(misses))
			}
		})
	}
}

func runGetJobLease(t *testing.T, harnesses []Harness) {
	for _, harness := range harnesses {
		harness := harness
		t.Run(harness.Name, func(t *testing.T) {
			built := buildFixture(t, harness)
			defer built.Shutdown(t)

			ctx, cancel := context.WithTimeout(celltest.Context(context.Background()), 20*time.Second)
			defer cancel()

			handle, err := celltest.Submit(built.Runtime, ctx, jobdb.SubmitJobRequest{
				Job: jobdb.SubmitJob{Cell: "test", CellRepo: "example.test/test",
					TenantId: built.WorkerTenantID,
					JobID:    "targeted-job-" + harness.Name,
					JobType:  "targeted-job",
					Data:     NumberTaskData(5),
				},
				RequestTime: time.Now().UTC(),
			})
			if err != nil {
				t.Fatalf("submit targeted lease job: %v", err)
			}

			lease, err := built.Runtime.GetJobLease(ctx, jobdb.GetJobLeaseRequest{
				JobKey:        handle.JobKey,
				WorkerID:      "targeted-worker-a",
				Routes:        []jobdb.Route{{JobType: "targeted-job"}},
				LeaseDuration: 2 * time.Second,
			})
			if err != nil {
				t.Fatalf("get job lease: %v", err)
			}
			if lease == nil {
				t.Fatal("expected targeted job lease")
			}
			if lease.Job().JobKey != handle.JobKey {
				t.Fatalf("unexpected targeted lease job %+v", lease.Job().JobKey)
			}
			if lease.Route() != (jobdb.Route{JobType: "targeted-job"}) {
				t.Fatalf("unexpected targeted lease route %q", lease.Route())
			}

			miss, err := built.Runtime.GetJobLease(ctx, jobdb.GetJobLeaseRequest{
				JobKey:   handle.JobKey,
				WorkerID: "targeted-worker-b",
				Routes:   []jobdb.Route{{JobType: "targeted-job"}},
			})
			if err != nil {
				t.Fatalf("get job lease while leased: %v", err)
			}
			if miss != nil {
				t.Fatalf("expected nil lease while job is already leased, got %+v", miss.Job().JobKey)
			}

			completeLeaseForTest(t, ctx, lease, 1)
			WaitForRuntimeStatus(t, ctx, built.Runtime, handle.JobKey, jobdb.JobStatusCompleted)

			miss, err = built.Runtime.GetJobLease(ctx, jobdb.GetJobLeaseRequest{
				JobKey:   handle.JobKey,
				WorkerID: "targeted-worker-c",
				Routes:   []jobdb.Route{{JobType: "targeted-job"}},
			})
			if err != nil {
				t.Fatalf("get job lease after completion: %v", err)
			}
			if miss != nil {
				t.Fatalf("expected nil lease after completion, got %+v", miss.Job().JobKey)
			}
		})
	}
}
