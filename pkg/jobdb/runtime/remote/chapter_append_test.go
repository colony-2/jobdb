package remote

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/celltest"
	"github.com/stretchr/testify/require"
)

func TestChapterAppendHTTP(t *testing.T) {
	for _, backendKind := range []string{"toy", "sqlite"} {
		t.Run(backendKind, func(t *testing.T) {
			backend := consumerBackend(t, backendKind)
			ctx := celltest.Context(context.Background())
			for _, scope := range []string{"tenants", "projects"} {
				t.Run(scope, func(t *testing.T) {
					key := submitCommentJob(t, ctx, backend)
					lease, err := backend.GetJobLease(ctx, jobdb.GetJobLeaseRequest{JobKey: key, WorkerID: "worker", Routes: []jobdb.Route{{JobType: "comment-job"}}, LeaseDuration: time.Minute})
					require.NoError(t, err)
					require.NotNil(t, lease)
					signingKey := []byte(strings.Repeat("k", 32))
					serverHandler, err := NewServerWithOptions(backend, ServerOptions{LeaseTokenSigningKey: signingKey})
					require.NoError(t, err)
					handler := celltest.Handler(serverHandler)
					signer, err := newLeaseTokenSignerWithKey(signingKey)
					require.NoError(t, err)
					token, err := signer.mintForLease(lease, time.Minute)
					require.NoError(t, err)
					owner, err := signer.parse(token)
					require.NoError(t, err)
					delegated, _, err := attenuateGrant(owner.Grant, jobdb.CreateDelegationRequest{Permissions: delegationPolicy()})
					require.NoError(t, err)
					server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
						requestCtx := jobdb.WithInterludeWriteAuthorizer(req.Context(), func(_ context.Context, written jobdb.JobKey) (string, error) {
							if req.Header.Get("X-Test-Writer") != "allowed" || written != key {
								return "", jobdb.ErrCellForbidden
							}
							return "writer", nil
						})
						handler.ServeHTTP(w, req.WithContext(requestCtx))
					}))
					defer server.Close()
					path := "/" + scope + "/" + key.TenantId + "/jobs/" + key.JobId
					post := func(path, body string, allowed bool, leaseToken string, status int) []byte {
						t.Helper()
						req, err := http.NewRequest(http.MethodPost, server.URL+path, strings.NewReader(body))
						require.NoError(t, err)
						req.Header.Set("Content-Type", "application/json")
						if allowed {
							req.Header.Set("X-Test-Writer", "allowed")
						}
						if leaseToken != "" {
							req.Header.Set("X-JobDB-Lease-Token", leaseToken)
						}
						response, err := server.Client().Do(req)
						require.NoError(t, err)
						defer response.Body.Close()
						raw, err := io.ReadAll(response.Body)
						require.NoError(t, err)
						require.Equal(t, status, response.StatusCode, "%s: %s", path, raw)
						return raw
					}
					interlude := `{"kind":"interlude","anchor":0,"retryKey":"first","payloadBase64":"aGk=","attachments":[{"name":"a.txt","dataBase64":"aGk="}]}`
					post("/v2"+path+"/comments", interlude, true, "", 405)
					post("/v1"+path+"/add_chapter", interlude, false, "", 403)
					post("/v1"+path+"/add_chapter", interlude, true, "not-job-authority", 403)
					post("/v1"+path+"/add_chapter", interlude, true, delegated, 403)
					post("/v1"+path+"/add_chapter", `{"anchor":0,"retryKey":"first"}`, true, "", 400)
					post("/v1"+path+"/add_chapter", `{"kind":"interlude","retryKey":"first"}`, true, "", 400)
					post("/v1"+path+"/add_chapter", strings.Replace(interlude, `"retryKey"`, `"chapter":{},"retryKey"`, 1), true, "", 400)
					post("/v1"+path+"/leases/"+lease.LeaseID()+"/add_chapter", interlude, true, "", 400)
					badInterlude := strings.Replace(interlude, "a.txt", "rejected.txt", 1)
					post("/v1"+path+"/add_chapter", badInterlude+"\n"+badInterlude, true, "", 400)
					post("/v1"+path+"/add_chapter", badInterlude+" trailing-text", true, "", 400)
					empty, err := backend.ListInterludes(ctx, jobdb.ListInterludesRequest{InterludeRead: jobdb.InterludeRead{JobKey: key}})
					require.NoError(t, err)
					require.Zero(t, empty.Through)
					require.Empty(t, empty.Comments)
					before := post("/v1"+path+"/add_chapter", interlude+" \r\n\t", true, "", 200)
					var receipt jobdb.Interlude
					require.NoError(t, json.Unmarshal(before, &receipt))
					require.EqualValues(t, 1, receipt.Sequence)
					require.Len(t, receipt.Artifacts, 1)
					testInterludeInvocation(t, server, "/v2"+path, lease.LeaseID(), token, receipt)
					leaseAppend := "/v1" + path + "/leases/" + lease.LeaseID() + "/add_chapter"
					for ordinal := int64(1); ordinal <= 2; ordinal++ {
						record, err := toAPIStoredChapter(ctx, jobdb.Chapter{Ordinal: ordinal, TaskType: "task", CreatedAt: time.Now(), Body: jobdb.TaskAttemptOutcomeChapter{Outcome: jobdb.ApplicationOutputOutcome{Output: jobdb.ApplicationOutputBytes{Data: []byte(`0`)}}}})
						require.NoError(t, err)
						body := map[string]any{"chapter": record}
						if ordinal == 2 {
							body["kind"] = "numbered"
						}
						wire, err := json.Marshal(body)
						require.NoError(t, err)
						credential := token
						if ordinal == 1 {
							credential = delegated
						} else {
							post(leaseAppend, string(wire), true, delegated, 403)
							body["kind"] = nil
							invalid, err := json.Marshal(body)
							require.NoError(t, err)
							post(leaseAppend, string(invalid), true, token, 400)
						}
						post(leaseAppend, string(wire), true, credential, 204)
					}
					require.NoError(t, backend.CancelJob(ctx, jobdb.CancelJobRequest{JobKey: key}))
					require.JSONEq(t, string(before), string(post("/v1"+path+"/add_chapter", interlude, true, "", 200)))
					post("/v1"+path+"/add_chapter", interlude, false, "", 403)
					post("/v1"+path+"/add_chapter", strings.Replace(interlude, "aGk=", "Ynll", 1), true, "", 409)
					page, err := backend.(jobdb.InterludeReader).ListMixedChaptersV2(ctx, jobdb.ListMixedChaptersV2Request{JobKey: key})
					require.NoError(t, err)
					require.NotNil(t, page.Items[0].Chapter)
					require.Equal(t, receipt.ID, page.Items[1].Interlude.ID)
					numbered, err := backend.ListChapters(ctx, jobdb.ListChaptersRequest{JobKey: key})
					require.NoError(t, err)
					require.Len(t, numbered, 3)
					clone, err := backend.SubmitRestartJob(ctx, jobdb.SubmitRestartJobRequest{Job: jobdb.SubmitRestartJob{Cell: "test", PriorJobKey: key, LastStepToKeep: 1}})
					require.NoError(t, err)
					cloned, err := backend.(jobdb.InterludeReader).ListMixedChaptersV2(ctx, jobdb.ListMixedChaptersV2Request{JobKey: clone.JobKey})
					require.NoError(t, err)
					require.Len(t, cloned.Items, 2)
					require.Nil(t, cloned.Items[1].Interlude)
				})
			}
		})
	}
}

func TestChapterAppendDecoratedHistoryHTTP(t *testing.T) {
	for _, backendKind := range []string{"toy", "sqlite"} {
		t.Run(backendKind, func(t *testing.T) {
			backend := consumerBackend(t, backendKind)
			ctx := celltest.Context(context.Background())
			decorator := struct {
				jobdb.ConsumerRuntime
				jobdb.ConfigurationAdmin
				jobdb.ProjectExistence
			}{backend, any(backend).(jobdb.ConfigurationAdmin), any(backend).(jobdb.ProjectExistence)}
			handler := celltest.Handler(NewConsumerServer(decorator))
			for _, scope := range []string{"tenants", "projects"} {
				t.Run(scope, func(t *testing.T) {
					key := submitCommentJob(t, ctx, backend)
					path := "/" + scope + "/" + key.TenantId + "/jobs/" + key.JobId
					call := func(method, route, body string, status int) []byte {
						t.Helper()
						req := httptest.NewRequest(method, route, strings.NewReader(body))
						req.Header.Set("Content-Type", "application/json")
						req = req.WithContext(jobdb.WithInterludeWriteAuthorizer(req.Context(), func(_ context.Context, target jobdb.JobKey) (string, error) {
							if target != key {
								return "", jobdb.ErrCellForbidden
							}
							return "writer", nil
						}))
						response := httptest.NewRecorder()
						handler.ServeHTTP(response, req)
						require.Equal(t, status, response.Code, "%s %s: %s", method, route, response.Body.String())
						return response.Body.Bytes()
					}
					var receipt jobdb.Interlude
					require.NoError(t, json.Unmarshal(call(http.MethodPost, "/v1"+path+"/add_chapter", `{"kind":"interlude","anchor":0,"retryKey":"decorated","attachments":[{"name":"a.txt","dataBase64":"aGk="}]}`, http.StatusOK), &receipt))
					var page mixedCommentPage
					require.NoError(t, json.Unmarshal(call(http.MethodGet, "/v2"+path+"/chapters", "", http.StatusOK), &page))
					require.Len(t, page.Items, 2)
					require.NotNil(t, page.Items[0].Chapter)
					require.NotNil(t, page.Items[1].Interlude)
					require.Equal(t, receipt.ID, page.Items[1].Interlude.ID)
					artifact := call(http.MethodGet, "/v2"+path+"/comments/"+receipt.ID+"/artifacts/a.txt", "", http.StatusOK)
					require.Equal(t, "hi", string(artifact))
				})
			}
		})
	}
}

func TestChapterAppendCancelsDuringUpload(t *testing.T) {
	for _, backendKind := range []string{"toy", "sqlite"} {
		t.Run(backendKind, func(t *testing.T) {
			backend := consumerBackend(t, backendKind)
			ctx := celltest.Context(context.Background())
			key := submitCommentJob(t, ctx, backend)
			lease, err := backend.GetJobLease(ctx, jobdb.GetJobLeaseRequest{JobKey: key, WorkerID: "worker", Routes: []jobdb.Route{{JobType: "comment-job"}}, LeaseDuration: time.Minute})
			require.NoError(t, err)
			require.NotNil(t, lease)
			write := jobdb.PutChapterRequest{LeaseID: lease.LeaseID(), Ref: jobdb.ChapterRef{JobKey: key, Ordinal: 1}, Chapter: jobdb.Chapter{Ordinal: 1, TaskType: "task", Body: jobdb.TaskAttemptOutcomeChapter{Outcome: jobdb.ApplicationOutputOutcome{Output: jobdb.ApplicationOutputBytes{Data: []byte(`0`)}}}}, ArtifactUploads: []jobdb.ArtifactUpload{{Name: "cancel.txt", Size: 2, Open: func() (io.ReadCloser, error) {
				err := backend.CancelJob(ctx, jobdb.CancelJobRequest{JobKey: key})
				return io.NopCloser(strings.NewReader("hi")), err
			}}}}
			err = backend.PutChapter(ctx, write)
			require.ErrorIs(t, err, jobdb.ErrExecutionLeaseLost)
			chapters, err := backend.ListChapters(ctx, jobdb.ListChaptersRequest{JobKey: key})
			require.NoError(t, err)
			require.Len(t, chapters, 1)
			_, err = backend.OpenArtifact(ctx, jobdb.ArtifactRef{JobKey: key, Ordinal: 1, Name: "cancel.txt"})
			require.Error(t, err)
		})
	}
}

func testInterludeInvocation(t *testing.T, server *httptest.Server, jobPath, leaseID, token string, receipt jobdb.Interlude) {
	t.Helper()
	taskPath := jobPath + "/leases/" + leaseID + "/comments"
	request := func(method, path, binding string, status int) ([]byte, string) {
		t.Helper()
		req, err := http.NewRequest(method, server.URL+path, nil)
		require.NoError(t, err)
		if strings.HasPrefix(path, taskPath) {
			req.Header.Set("X-JobDB-Lease-Token", token)
		}
		if binding != "" {
			req.Header.Set(commentInvocationHeader, binding)
		}
		if method == http.MethodPost {
			req.Header.Set(commentInvocationSentAtHeader, strconv.FormatInt(time.Now().UnixNano(), 10))
		}
		response, err := server.Client().Do(req)
		require.NoError(t, err)
		defer response.Body.Close()
		body, err := io.ReadAll(response.Body)
		require.NoError(t, err)
		require.Equal(t, status, response.StatusCode, "%s %s: %s", method, path, body)
		return body, response.Header.Get(commentInvocationHeader)
	}
	artifact, _ := request(http.MethodGet, jobPath+"/comments/"+receipt.ID+"/artifacts/a.txt", "", http.StatusOK)
	require.Equal(t, "hi", string(artifact))
	request(http.MethodGet, jobPath+"/comments/"+receipt.ID+"/artifacts/rejected.txt", "", http.StatusNotFound)
	request(http.MethodGet, taskPath, "", http.StatusForbidden)
	_, binding := request(http.MethodPost, taskPath+"/invocation", "", http.StatusOK)
	require.NotEmpty(t, binding)
	request(http.MethodGet, taskPath, binding, http.StatusOK)
	request(http.MethodGet, taskPath+"/"+receipt.ID, binding, http.StatusNotFound)
	request(http.MethodDelete, taskPath+"/invocation", binding, http.StatusOK)
	request(http.MethodGet, taskPath, binding, http.StatusForbidden)
}
