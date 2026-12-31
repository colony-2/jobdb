package remote

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/celltest"

	toyruntime "github.com/colony-2/jobdb/pkg/jobdb/runtime/toy"
)

func leaseTokenForTest(lease jobdb.ExecutionLease) string {
	if leaseWithToken, ok := lease.(interface{ LeaseToken() string }); ok {
		return leaseWithToken.LeaseToken()
	}
	return ""
}

func completeLeaseForTest(t *testing.T, ctx context.Context, lease jobdb.ExecutionLease, ordinal int64) {
	t.Helper()
	chapter := jobdb.Chapter{
		Ordinal:   ordinal,
		TaskType:  lease.Route().JobType,
		CreatedAt: time.Now().UTC(),
		Body: jobdb.JobAttemptOutcomeChapter{Outcome: jobdb.ApplicationOutputOutcome{
			Output: jobdb.ApplicationOutputBytes{Data: []byte(`{"ok":true}`)},
		}},
	}
	if err := lease.Complete(ctx, jobdb.CompleteExecutionRequest{
		Status:  "succeeded",
		Chapter: &chapter,
	}); err != nil {
		t.Fatalf("complete lease: %v", err)
	}
}

func TestRemoteServerPollWorkRejectsInvalidTenantId(t *testing.T) {
	server := httptest.NewServer(celltest.Handler(NewServer(toyruntime.New(toyruntime.WithProjects(celltest.UnrestrictedProjects{})))))
	defer server.Close()

	tests := []struct {
		name string
		body string
	}{
		{
			name: "missing tenantId",
			body: `{"workerId":"worker","routes":[{"jobType":"job"}],"limit":1}`,
		},
		{
			name: "empty tenantId",
			body: `{"tenantId":"","workerId":"worker","routes":[{"jobType":"job"}],"limit":1}`,
		},
		{
			name: "legacy tenantIds",
			body: `{"tenantIds":["tenant-a"],"workerId":"worker","routes":[{"jobType":"job"}],"limit":1}`,
		},
		{
			name: "tenantId with legacy tenantIds",
			body: `{"tenantId":"tenant-a","tenantIds":["tenant-a"],"workerId":"worker","routes":[{"jobType":"job"}],"limit":1}`,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			resp, err := server.Client().Post(server.URL+"/v1/jobs/poll", "application/json", strings.NewReader(tc.body))
			if err != nil {
				t.Fatalf("post poll work: %v", err)
			}
			defer resp.Body.Close()
			if resp.StatusCode != http.StatusBadRequest {
				body, _ := io.ReadAll(resp.Body)
				t.Fatalf("expected 400, got %d body=%s", resp.StatusCode, string(body))
			}
		})
	}
}

func remoteChapterValidationSchemaForTest() []byte {
	return []byte(`{
		"chapterShape":{
			"type":"object",
			"required":["body"],
			"properties":{
				"body":{
					"type":"object",
					"required":["kind","outcome"],
					"properties":{
						"kind":{"const":"taskAttemptOutcome"},
						"outcome":{
							"type":"object",
							"required":["kind","output"],
							"properties":{
								"kind":{"const":"success"},
								"output":{
									"type":"object",
									"required":["ok"],
									"properties":{"ok":{"const":true}}
								}
							}
						}
					}
				}
			}
		},
		"firstChapterShape":{
			"type":"object",
			"required":["ordinal","body"],
			"properties":{
				"ordinal":{"const":0},
				"body":{
					"type":"object",
					"required":["kind","input"],
					"properties":{
						"kind":{"const":"jobStart"},
						"input":{
							"type":"object",
							"required":["kind"],
							"properties":{"kind":{"const":"valid"}}
						}
					}
				}
			}
		}
	}`)
}

func waitForRuntimeStatus(t *testing.T, ctx context.Context, runtime jobdb.WorkflowRuntime, jobKey jobdb.JobKey, want jobdb.JobStatus) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		job, err := runtime.GetJob(ctx, jobKey)
		if err == nil && job.Status == want {
			return
		}
		if err != nil && !errors.Is(err, jobdb.ErrJobNotFound) && !errors.Is(err, context.Canceled) {
			t.Fatalf("check runtime status: %v", err)
		}
		select {
		case <-ctx.Done():
			t.Fatalf("wait for runtime status: %v", ctx.Err())
		case <-time.After(20 * time.Millisecond):
		}
	}
	t.Fatalf("job %s did not reach status %s", jobKey, want)
}
