package sqlite

import (
	"context"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/celltest"
	runtimecore "github.com/colony-2/jobdb/pkg/jobdb/runtime/core"
	"github.com/stretchr/testify/require"
)

func TestCommentsV2SQLiteInvocationRefreshFence(t *testing.T) {
	ctx := celltest.Context(context.Background())
	runtime, err := NewFromConfig(ctx, Config{DBPath: filepath.Join(t.TempDir(), "invocations.sqlite"), Projects: celltest.UnrestrictedProjects{}})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, runtime.Close(ctx)) })
	var clock atomic.Int64
	clock.Store(time.Now().UnixNano())
	runtime.clock = func() time.Time { return time.Unix(0, clock.Load()) }
	handle, err := celltest.Submit(runtime, ctx, jobdb.SubmitJobRequest{Job: jobdb.SubmitJob{TenantId: "c2", JobType: "job", Cell: "test", CellRepo: "example.test/test", Data: jobdb.NewTaskDataOrPanic(1)}})
	require.NoError(t, err)
	lease, err := runtime.GetJobLease(ctx, jobdb.GetJobLeaseRequest{JobKey: handle.JobKey, WorkerID: "worker", Routes: []jobdb.Route{{JobType: "job"}}, LeaseDuration: time.Minute})
	require.NoError(t, err)
	require.NotNil(t, lease)
	binding := runtimecore.InterludeInvocationBinding{JobKey: handle.JobKey, LeaseID: lease.LeaseID(), WorkerID: "worker", Namespace: "signer", ID: "invocation"}
	update := func(action runtimecore.InterludeInvocationAction) error {
		return runtime.UpdateInterludeInvocation(ctx, binding, action, runtime.now().Add(5*time.Second))
	}
	require.ErrorIs(t, runtime.ValidateInterludeInvocation(ctx, binding), jobdb.ErrLeasePermissionDenied)
	require.NoError(t, update(runtimecore.RegisterInterludeInvocation))
	otherSigner := binding
	otherSigner.Namespace = "other"
	require.ErrorIs(t, runtime.ValidateInterludeInvocation(ctx, otherSigner), jobdb.ErrLeasePermissionDenied)
	clock.Add(int64(4 * time.Second))
	require.NoError(t, update(runtimecore.RefreshInterludeInvocation))
	require.NoError(t, runtime.UpdateInterludeInvocation(ctx, binding, runtimecore.RefreshInterludeInvocation, runtime.now().Add(time.Second)), "reordered renewal cannot shorten the later deadline")
	require.ErrorIs(t, runtime.UpdateInterludeInvocation(ctx, binding, runtimecore.RefreshInterludeInvocation, runtime.now().Add(-time.Second)), jobdb.ErrLeasePermissionDenied, "the store must not translate a stale deadline into a fresh TTL")
	clock.Add(int64(4 * time.Second))
	require.NoError(t, runtime.ValidateInterludeInvocation(ctx, binding))
	clock.Add(int64(time.Second))
	require.ErrorIs(t, runtime.ValidateInterludeInvocation(ctx, binding), jobdb.ErrLeasePermissionDenied)
	require.ErrorIs(t, update(runtimecore.RefreshInterludeInvocation), jobdb.ErrLeasePermissionDenied)
	binding.ID = "next-invocation"
	require.NoError(t, update(runtimecore.RegisterInterludeInvocation))
	require.NoError(t, update(runtimecore.RevokeInterludeInvocation))
	require.NoError(t, update(runtimecore.RevokeInterludeInvocation))
	require.ErrorIs(t, update(runtimecore.RefreshInterludeInvocation), jobdb.ErrLeasePermissionDenied)
	_, err = runtime.ValidateExecutionLeaseByID(ctx, binding.JobKey, binding.LeaseID, binding.WorkerID)
	require.NoError(t, err)
}
