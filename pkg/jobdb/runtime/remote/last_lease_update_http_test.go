package remote_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/celltest"
	"github.com/colony-2/jobdb/pkg/jobdb/runtime/remote"
	"github.com/colony-2/jobdb/pkg/jobdb/runtime/sqlite"
)

func TestPublishedLastLeaseUpdateLists(t *testing.T) {
	ctx := celltest.Context(context.Background())
	runtime, err := sqlite.NewFromConfig(ctx, sqlite.Config{Projects: celltest.UnrestrictedProjects{}, DBPath: filepath.Join(t.TempDir(), "jobs.db")})
	listCheck(t, err)
	defer runtime.Close(ctx)
	makeJob := func(id, kind string) jobdb.JobKey {
		handle, err := celltest.Submit(runtime, ctx, jobdb.SubmitJobRequest{Job: jobdb.SubmitJob{TenantId: "tenant", JobID: id, Cell: "test", CellRepo: "example.test/test", JobType: kind, Data: jobdb.NewTaskDataOrPanic(1)}})
		listCheck(t, err)
		return handle.JobKey
	}
	never := makeJob("never", "listed")
	active := makeJob("active", "listed")
	makeJob("excluded", "filtered")
	hidden := makeJob("hidden", "listed")
	deleted, err := runtime.DeleteJobs(ctx, jobdb.DeleteJobsRequest{TenantID: "tenant", JobIDs: []string{hidden.JobId}})
	listCheck(t, err)
	if deleted.DeletedCount != 1 {
		t.Fatalf("hidden job was not deleted: %+v", deleted)
	}
	lease, err := runtime.GetJobLease(ctx, jobdb.GetJobLeaseRequest{JobKey: active, WorkerID: "worker", Routes: []jobdb.Route{{JobType: "listed"}}, LeaseDuration: time.Hour})
	listCheck(t, err)
	renewed, err := runtime.RenewExecutionLeaseByID(ctx, active, lease.LeaseID(), "worker", time.Minute)
	listCheck(t, err)
	wantExpiry := renewed.LeaseExpiry()
	wantUpdate := wantExpiry.Add(-time.Minute)
	request := jobdb.ListJobsRequest{TenantIds: []string{"tenant"}, JobTypes: []string{"listed"}, CellNames: []string{"test"}, PageSize: 1}
	first, err := runtime.ListJobs(ctx, request)
	listCheck(t, err)
	if len(first.Jobs) != 1 || first.Jobs[0].JobKey != active || first.NextPageToken == "" {
		t.Fatalf("unexpected direct first page: %+v", first)
	}
	for _, scope := range []string{"tenants", "projects"} {
		t.Run(scope, func(t *testing.T) {
			handler := celltest.Handler(remote.NewServer(runtime))
			server := httptest.NewServer(handler)
			t.Cleanup(server.Close)
			type listRow struct {
				JobKey  jobdb.JobKey
				WireKey struct {
					ProjectID string
					TenantID  string
					JobID     string
				} `json:"jobKey"`
				LastLeaseUpdatedAt *time.Time `json:"lastLeaseUpdatedAt"`
				LeaseExpiresAt     *time.Time `json:"leaseExpiresAt"`
			}
			type listPage struct {
				Jobs          []listRow
				NextPageToken string
			}
			query := func(pageToken string) (listPage, []byte) {
				t.Helper()
				body, err := json.Marshal(map[string]any{"jobTypes": request.JobTypes, "cellNames": request.CellNames, "pageSize": request.PageSize, "pageToken": pageToken})
				listCheck(t, err)
				response, err := server.Client().Post(server.URL+"/v1/"+scope+"/tenant/jobs/query", "application/json", bytes.NewReader(body))
				listCheck(t, err)
				defer response.Body.Close()
				raw, err := io.ReadAll(response.Body)
				listCheck(t, err)
				if response.StatusCode != http.StatusOK {
					t.Fatalf("list HTTP %d: %s", response.StatusCode, raw)
				}
				var page listPage
				listCheck(t, json.Unmarshal(raw, &page))
				for index, row := range page.Jobs {
					if scope == "projects" {
						page.Jobs[index].JobKey.TenantId = row.WireKey.ProjectID
					} else {
						page.Jobs[index].JobKey.TenantId = row.WireKey.TenantID
					}
					page.Jobs[index].JobKey.JobId = row.WireKey.JobID
				}
				return page, raw
			}
			page, raw := query("")
			if len(page.Jobs) != 1 || page.Jobs[0].JobKey != active || page.NextPageToken != first.NextPageToken {
				t.Fatalf("unexpected first page: %+v", page)
			}
			row := page.Jobs[0]
			if row.LastLeaseUpdatedAt == nil || !row.LastLeaseUpdatedAt.Equal(wantUpdate) || row.LeaseExpiresAt == nil || !row.LeaseExpiresAt.Equal(wantExpiry) {
				t.Fatalf("unexpected lease time or expiry: %+v", row)
			}
			if !bytes.Contains(raw, []byte(`"lastLeaseUpdatedAt":"`+wantUpdate.Format(time.RFC3339Nano)+`"`)) {
				t.Fatalf("missing exact wire time in %s", raw)
			}
			if bytes.Contains(raw, []byte(`"goalId"`)) || bytes.Contains(raw, []byte(`"otherGoalIds"`)) {
				t.Fatalf("retired goal fields in list response: %s", raw)
			}
			var legacy struct {
				Jobs          []struct{ LeaseExpiresAt *time.Time }
				NextPageToken string
			}
			listCheck(t, json.NewDecoder(bytes.NewReader(raw)).Decode(&legacy))
			if len(legacy.Jobs) != 1 || legacy.Jobs[0].LeaseExpiresAt == nil || !legacy.Jobs[0].LeaseExpiresAt.Equal(wantExpiry) || legacy.NextPageToken != page.NextPageToken {
				t.Fatalf("legacy fields changed: %+v", legacy)
			}
			if baseline := os.Getenv("JOBDB_LAST_LEASE_BASELINE"); baseline != "" {
				t.Run("old-decoder-rejection", func(t *testing.T) {
					timeout, cancel := context.WithTimeout(ctx, 10*time.Second)
					defer cancel()
					output, err := exec.CommandContext(timeout, baseline, "list", scope, server.URL).CombinedOutput()
					if err == nil || !bytes.Contains(output, []byte("server response missing required goal fields")) {
						t.Fatalf("expected pinned old decoder to reject retired fields: %v: %s", err, output)
					}
				})
			}
			page, raw = query(page.NextPageToken)
			if len(page.Jobs) != 1 || page.Jobs[0].JobKey != never || page.Jobs[0].LastLeaseUpdatedAt != nil || page.Jobs[0].LeaseExpiresAt != nil || page.NextPageToken != "" || bytes.Contains(raw, []byte(`"lastLeaseUpdatedAt"`)) {
				t.Fatalf("unknown time not omitted or pagination changed: %s", raw)
			}
		})
	}
}

func listCheck(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
