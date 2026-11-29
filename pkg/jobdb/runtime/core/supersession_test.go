package runtimecore_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/celltest"
	"github.com/colony-2/jobdb/pkg/jobdb/configuration"
	runtimecore "github.com/colony-2/jobdb/pkg/jobdb/runtime/core"
	"github.com/stretchr/testify/require"
)

type supersessionScheduler struct {
	*goalCaptureScheduler
	prior                        jobdb.JobKey
	receipt                      runtimecore.HandoffReceipt
	prepareCalls, cancelCalls    int
	failPublication, omitReceipt bool
}

func (scheduler *supersessionScheduler) PrepareJob(ctx context.Context, prep runtimecore.JobPreparation) (runtimecore.PreparedJob, error) {
	scheduler.prepareCalls++
	return scheduler.goalCaptureScheduler.PrepareJob(ctx, prep)
}

func (scheduler *supersessionScheduler) DiscardJobPreparation(context.Context, jobdb.JobKey) error {
	return nil
}

func (scheduler *supersessionScheduler) CreateJob(ctx context.Context, request runtimecore.CreateJobRequest) (runtimecore.StoredJob, error) {
	if scheduler.failPublication {
		return runtimecore.StoredJob{}, errors.New("publish failed")
	}
	job, err := scheduler.goalCaptureScheduler.CreateJob(ctx, request)
	if err != nil || scheduler.omitReceipt {
		return job, err
	}
	var descriptor struct {
		Job       jobdb.SubmitJob
		Principal string
	}
	if err := json.Unmarshal([]byte(scheduler.preparation.Descriptor), &descriptor); err != nil {
		return runtimecore.StoredJob{}, err
	}
	scheduler.receipt = runtimecore.HandoffReceipt{Key: job.JobKey, Intent: runtimecore.HandoffIntent{PreviousJobID: descriptor.Job.Supersede, Principal: descriptor.Principal}}
	return job, nil
}

func (scheduler *supersessionScheduler) LoadHandoff(_ context.Context, key jobdb.JobKey, _ string) (runtimecore.HandoffReceipt, error) {
	if scheduler.receipt.Key == key {
		return scheduler.receipt, nil
	}
	return runtimecore.HandoffReceipt{}, nil
}

func (scheduler *supersessionScheduler) VisibleJob(_ context.Context, key jobdb.JobKey) error {
	if key == scheduler.prior || (scheduler.published && key == scheduler.created.JobKey) {
		return nil
	}
	return jobdb.ErrJobNotFound
}

func (scheduler *supersessionScheduler) CancelHandoff(ctx context.Context, receipt runtimecore.HandoffReceipt) (jobdb.SupersedeStatus, error) {
	if err := scheduler.VisibleJob(ctx, receipt.Key); err != nil {
		return "", err
	}
	scheduler.cancelCalls++
	scheduler.receipt.Status = jobdb.SupersedeCancelled
	return scheduler.receipt.Status, nil
}

func TestJobSupersessionCorePublication(t *testing.T) {
	for _, test := range []struct {
		name                                                string
		supported, authorized, failPublication, omitReceipt bool
		wantPrepare, wantCancel                             int
		wantError                                           bool
	}{
		{name: "unsupported", authorized: true, wantError: true},
		{name: "not authorized", supported: true, wantError: true},
		{name: "publish failed", supported: true, authorized: true, failPublication: true, wantPrepare: 1, wantError: true},
		{name: "publish unconfirmed", supported: true, authorized: true, omitReceipt: true, wantPrepare: 1, wantError: true},
		{name: "confirmed", supported: true, authorized: true, wantPrepare: 1, wantCancel: 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			history := &goalCaptureHistory{}
			fixture := &supersessionScheduler{
				goalCaptureScheduler: &goalCaptureScheduler{history: history},
				prior:                jobdb.JobKey{TenantId: "tenant", JobId: "old"},
				failPublication:      test.failPublication, omitReceipt: test.omitReceipt,
			}
			var scheduler runtimecore.Scheduler = fixture
			if !test.supported {
				scheduler = fixture.goalCaptureScheduler
			}
			projects := celltest.UnrestrictedProjects{}
			runtime, err := runtimecore.NewRuntime(runtimecore.Config{Projects: projects, Configurations: &configuration.MemoryStore{Projects: projects}, Scheduler: scheduler, Chapters: history, Schemas: readTestSchemas{}})
			require.NoError(t, err)
			ctx := celltest.Context(context.Background())
			if test.authorized {
				ctx = jobdb.WithJobCancellationAuthorizer(ctx, func(_ context.Context, key jobdb.JobKey) error {
					require.Equal(t, fixture.prior, key)
					return nil
				})
			}
			handle, err := runtime.SubmitJob(ctx, jobdb.SubmitJobRequest{Job: jobdb.SubmitJob{TenantId: "tenant", Cell: "test", CellRepo: "example.test/test", JobType: "work", Supersede: "old", Data: jobdb.NewTaskDataOrPanic(nil)}})
			if test.wantError {
				require.Error(t, err)
				require.True(t, handle.JobKey.IsZero())
			} else {
				require.NoError(t, err)
				require.Equal(t, jobdb.SupersedeCancelled, handle.SupersedeOutcome.Status)
			}
			require.Equal(t, test.wantPrepare, fixture.prepareCalls)
			require.Equal(t, test.wantCancel, fixture.cancelCalls)
		})
	}
}
