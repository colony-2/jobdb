package publication_test

import (
	"context"
	"errors"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/projectcatalog"
	"github.com/colony-2/jobdb/pkg/jobdb/runtime/sqlite"
	"github.com/colony-2/jobdb/pkg/jobdb/runtime/toy"
)

// This consumer imports only public APIs. The publication checker copies these
// authored tests into an independent module; it never copies JobDB source.
func TestPublishedGoals(t *testing.T) {
	for _, backend := range []string{"toy", "sqlite"} {
		t.Run(backend, func(t *testing.T) {
			ctx := jobdb.WithCellAuthority(context.Background(), jobdb.CellAuthority{
				Principal: "publication-test", TenantID: "c2", Permissions: map[string]bool{
					"cells.create": true, "cells.get": true, "jobs.submit": true, "jobs.get": true, "jobs.list": true, "jobs.acquire": true,
				},
			})
			catalog := &projectcatalog.Service{Store: &projectcatalog.MemoryStore{}}
			admin := jobdb.WithProjectAdministration(ctx, func(context.Context) error { return nil })
			must(t, catalog.Install(admin, projectcatalog.Installation{Manifest: projectcatalog.InstallationDigest([]byte("isolated publication fixture")), Seeds: []projectcatalog.Seed{{ID: "c2", Name: "c2"}}}))
			var rt jobdb.WorkflowRuntime
			cfg := sqlite.Config{Projects: catalog, DBPath: filepath.Join(t.TempDir(), "goals.db")}
			if backend == "toy" {
				rt = toy.New(toy.WithProjects(catalog))
			} else {
				r, err := sqlite.NewFromConfig(ctx, cfg)
				must(t, err)
				t.Cleanup(func() { must(t, r.Close(ctx)) })
				rt = r
			}
			_, err := rt.CreateCell(ctx, jobdb.CreateCellRequest{TenantID: "c2", Name: "work", Repo: "example.com/publication/work"})
			must(t, err)
			request := func(id string) jobdb.SubmitJobRequest {
				return jobdb.SubmitJobRequest{Job: jobdb.SubmitJob{TenantId: "c2", JobID: id, Cell: "work", CellRepo: "example.com/publication/work", JobType: "work", Data: jobdb.NewTaskDataOrPanic(nil)}}
			}
			producer, err := rt.SubmitJob(ctx, request("producer"))
			must(t, err)
			consumerRequest := request("consumer")
			consumerRequest.Job.Dependencies = []jobdb.Dependency{{Target: jobdb.DependencyTarget{JobID: producer.JobKey.JobId}, Condition: jobdb.JobPrereqSuccess}}
			consumer, err := rt.SubmitJob(ctx, consumerRequest)
			must(t, err)
			for _, id := range []string{"consumer", "not-published"} {
				obsolete := request(id)
				obsolete.Job.GoalID = "retired"
				rejected, err := rt.SubmitJob(ctx, obsolete)
				mustBe(t, err, jobdb.ErrPrimaryGoalSelectionUnsupported)
				if rejected.JobKey.JobId != "" {
					t.Fatal("obsolete submission leaked a job")
				}
			}
			_, err = rt.GetJob(ctx, jobdb.JobKey{TenantId: "c2", JobId: "not-published"})
			mustBe(t, err, jobdb.ErrJobNotFound)
			retry, err := rt.SubmitJob(ctx, consumerRequest)
			must(t, err)
			if !reflect.DeepEqual(consumer, retry) {
				t.Fatal("valid retry changed identity")
			}
			must(t, rt.CancelJob(ctx, jobdb.CancelJobRequest{JobKey: producer.JobKey}))
			key := jobdb.DependencyWaitKey{JobKey: consumer.JobKey, WaitID: "submission"}
			check := func(rt jobdb.WorkflowRuntime) {
				wait, err := rt.GetDependencyWait(ctx, key)
				must(t, err)
				var failure *jobdb.DependencyFailedError
				if wait.State != jobdb.DependencyFailed || !errors.As(wait.Err(), &failure) || !failure.NonRetryable() || failure.Failure.JobID != producer.JobKey.JobId {
					t.Fatalf("wrong exact failure: %+v", wait)
				}
			}
			check(rt)
			if backend == "sqlite" {
				must(t, rt.(*sqlite.Runtime).Close(ctx))
				reopened, err := sqlite.NewFromConfig(ctx, cfg)
				must(t, err)
				t.Cleanup(func() { must(t, reopened.Close(ctx)) })
				check(reopened)
			}
		})
	}
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func mustBe(t *testing.T, err, target error) {
	t.Helper()
	if !errors.Is(err, target) {
		t.Fatalf("got %v, want %v", err, target)
	}
}
