package secretplugin

import (
	"context"
	"testing"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/celltest"

	"github.com/colony-2/jobdb/pkg/jobdb/runtime/toy"

	"github.com/stretchr/testify/require"
)

type gatedProvider struct {
	provider jobdb.SecretProvider
	entered  chan struct{}
	proceed  chan struct{}
}

func (p gatedProvider) ResolveSecrets(ctx context.Context, r jobdb.SecretResolveRequest) (jobdb.SecretResolveResult, error) {
	close(p.entered)
	<-p.proceed
	return p.provider.ResolveSecrets(ctx, r)
}

func TestPluginResultRejectedAfterLeaseRevocation(t *testing.T) {
	p := fixture(t)
	gate := gatedProvider{p, make(chan struct{}), make(chan struct{})}
	runtime := toy.New(toy.WithSecretProvider(gate), toy.WithProjects(celltest.UnrestrictedProjects{}))
	ctx := celltest.Context(context.Background())
	job, err := celltest.Submit(runtime, ctx, jobdb.SubmitJobRequest{Job: jobdb.SubmitJob{Cell: "test", CellRepo: "example.test/test", TenantId: "tenant", JobType: "test", Data: jobdb.NewTaskDataOrPanic(1)}})
	require.NoError(t, err)
	lease, err := runtime.GetJobLease(ctx, jobdb.GetJobLeaseRequest{JobKey: job.JobKey, WorkerID: "worker", Routes: []jobdb.Route{{JobType: "test"}}, LeaseDuration: time.Minute})
	require.NoError(t, err)
	done := make(chan error, 1)
	go func() {
		r, err := lease.ResolveSecrets(ctx, []string{"token"})
		if len(r.Secrets) > 0 {
			t.Error("revoked lease received values")
		}
		done <- err
	}()
	<-gate.entered
	require.NoError(t, runtime.CancelJob(ctx, jobdb.CancelJobRequest{JobKey: job.JobKey}))
	close(gate.proceed)
	require.ErrorIs(t, <-done, jobdb.ErrExecutionLeaseLost)
}
