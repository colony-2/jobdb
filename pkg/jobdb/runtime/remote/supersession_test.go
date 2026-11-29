package remote

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/celltest"
	"github.com/colony-2/jobdb/pkg/jobdb/runtime/toy"
	"github.com/stretchr/testify/require"
)

func TestJobSupersessionHTTP(t *testing.T) {
	for _, project := range []bool{false, true} {
		name := "tenant"
		if project {
			name = "project"
		}
		t.Run(name, func(t *testing.T) {
			backend := toy.New(toy.WithProjects(celltest.UnrestrictedProjects{}))
			_, err := backend.CreateCell(celltest.Context(context.Background()), jobdb.CreateCellRequest{TenantID: "team", Name: "test", Repo: "example.test/test"})
			require.NoError(t, err)
			application := NewServer(backend)
			peer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				ctx := celltest.Context(req.Context())
				switch req.Header.Get("Test-Policy") {
				case "both":
					ctx = jobdb.WithJobCancellationAuthorizer(ctx, func(context.Context, jobdb.JobKey) error { return nil })
					ctx = jobdb.WithJobReadAuthorizer(ctx, func(context.Context, jobdb.JobKey) error { return nil })
					ctx = jobdb.WithPrimaryGoalSelectionAuthorizer(ctx, func(context.Context, jobdb.GoalKey, jobdb.ResolvedCell) error { return nil })
				case "old-only":
					ctx = jobdb.WithJobReadAuthorizer(ctx, func(_ context.Context, key jobdb.JobKey) error {
						if key.JobId == "old" {
							return nil
						}
						return jobdb.ErrCellForbidden
					})
				}
				application.ServeHTTP(w, req.WithContext(ctx))
			}))
			defer peer.Close()
			newClient := New
			if project {
				newClient = NewProjectRuntime
			}
			makeClient := func(policy string) *Runtime {
				transport := peer.Client().Transport
				httpClient := &http.Client{Transport: projectTestTransport(func(req *http.Request) (*http.Response, error) {
					req = req.Clone(req.Context())
					req.Header.Set("Test-Policy", policy)
					return transport.RoundTrip(req)
				})}
				client, err := newClient(peer.URL, httpClient)
				require.NoError(t, err)
				return client
			}
			admin, limited := makeClient("both"), makeClient("old-only")
			ctx := context.Background()
			submit := func(id, target string) jobdb.SubmitJobRequest {
				return jobdb.SubmitJobRequest{WorkerID: "test-admin", Job: jobdb.SubmitJob{TenantId: "team", Cell: "test", JobType: "test", JobID: id, Supersede: target, Data: jobdb.NewTaskDataOrPanic(nil)}}
			}
			old, err := admin.SubmitJob(ctx, submit("old", ""))
			require.NoError(t, err)
			require.Nil(t, old.SupersedeOutcome)
			_, err = limited.SubmitJob(ctx, submit("candidate", "old"))
			require.ErrorIs(t, err, jobdb.ErrCellForbidden)
			_, err = admin.GetJob(ctx, jobdb.JobKey{TenantId: "team", JobId: "candidate"})
			require.ErrorIs(t, err, jobdb.ErrJobNotFound)
			replacement, err := admin.SubmitJob(ctx, submit("", "old"))
			require.NoError(t, err)
			require.Equal(t, &jobdb.SupersedeOutcome{PreviousJobID: "old", Status: jobdb.SupersedeCancelled}, replacement.SupersedeOutcome)
			for _, client := range []*Runtime{admin, limited, makeClient("")} {
				want := ""
				if client == admin {
					want = replacement.JobKey.JobId
				}
				detail, err := client.GetJob(ctx, old.JobKey)
				require.NoError(t, err)
				require.Equal(t, want, detail.Superseded)
				page, err := client.ListJobs(ctx, jobdb.ListJobsRequest{TenantIds: []string{"team"}, JobKeys: []jobdb.JobKey{old.JobKey}})
				require.NoError(t, err)
				require.Len(t, page.Jobs, 1)
				require.Equal(t, want, page.Jobs[0].Superseded)
			}
			sourceHistory, err := admin.ListChapters(ctx, jobdb.ListChaptersRequest{JobKey: old.JobKey})
			require.NoError(t, err)
			require.Len(t, sourceHistory, 1)
			restart := jobdb.SubmitRestartJobRequest{RequestID: "restart", Job: jobdb.SubmitRestartJob{PriorJobKey: old.JobKey, Supersede: replacement.JobKey.JobId, Cell: "test", JobID: "restart", ShareGoal: true}}
			handle, err := admin.SubmitRestartJob(ctx, restart)
			require.NoError(t, err)
			require.Equal(t, jobdb.SupersedeCancelled, handle.SupersedeOutcome.Status)
			require.Equal(t, old.GoalID, handle.GoalID)
			source, err := admin.GetJob(ctx, old.JobKey)
			require.NoError(t, err)
			require.Equal(t, replacement.JobKey.JobId, source.Superseded, "restart must preserve the source's cancellation link")
			restarted, err := admin.GetJob(ctx, handle.JobKey)
			require.NoError(t, err)
			require.Empty(t, restarted.Superseded, "the restarted job must not inherit the source's cancellation link")
			restartedHistory, err := admin.ListChapters(ctx, jobdb.ListChaptersRequest{JobKey: handle.JobKey})
			require.NoError(t, err)
			require.Equal(t, sourceHistory, restartedHistory)
			replay, err := admin.SubmitRestartJob(ctx, restart)
			require.NoError(t, err)
			require.Equal(t, handle, replay)
			request := jobdb.CancelJobRequest{JobKey: handle.JobKey, Superseded: replacement.JobKey.JobId, Reason: "direct"}
			require.ErrorIs(t, limited.CancelJob(ctx, request), jobdb.ErrCellForbidden)
			require.NoError(t, admin.CancelJob(ctx, request))
			detail, err := admin.GetJob(ctx, handle.JobKey)
			require.NoError(t, err)
			require.Equal(t, "direct", detail.CompletionDetail)
			require.Equal(t, replacement.JobKey.JobId, detail.Superseded)
			selected := submit("selected", replacement.JobKey.JobId)
			selected.Job.GoalID = old.GoalID
			selectedHandle, err := admin.SubmitJob(ctx, selected)
			require.NoError(t, err)
			require.Equal(t, old.GoalID, selectedHandle.GoalID)
			require.Equal(t, jobdb.SupersedeAlreadyFinished, selectedHandle.SupersedeOutcome.Status)
			selectedReplay, err := admin.SubmitJob(ctx, selected)
			require.NoError(t, err)
			require.Equal(t, selectedHandle, selectedReplay)
		})
	}
}

func TestJobSupersessionLegacyPeerFailsBeforeWrite(t *testing.T) {
	peer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.Method != http.MethodGet {
			t.Error("legacy peer must not receive a write")
		}
		http.NotFound(w, req)
	}))
	defer peer.Close()
	client, err := New(peer.URL, peer.Client())
	require.NoError(t, err)
	ctx := context.Background()
	_, err = client.SubmitJob(ctx, jobdb.SubmitJobRequest{Job: jobdb.SubmitJob{Supersede: "old"}})
	require.ErrorIs(t, err, jobdb.ErrJobSupersessionUnsupported)
	_, err = client.SubmitRestartJob(ctx, jobdb.SubmitRestartJobRequest{Job: jobdb.SubmitRestartJob{Supersede: "old"}})
	require.ErrorIs(t, err, jobdb.ErrJobSupersessionUnsupported)
	require.ErrorIs(t, client.CancelJob(ctx, jobdb.CancelJobRequest{Superseded: "new"}), jobdb.ErrJobSupersessionUnsupported)
}
