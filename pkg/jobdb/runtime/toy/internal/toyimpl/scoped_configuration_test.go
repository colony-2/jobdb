package toyimpl

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/celltest"
	"github.com/stretchr/testify/require"
)

func TestNamedCellConfigurationToySnapshot(t *testing.T) {
	runtime := New(WithProjects(celltest.UnrestrictedProjects{}))
	const tenant = "tenant"
	ctx := jobdb.WithTenantConfigurationPolicy(celltest.Context(t.Context()), func(string, jobdb.TenantConfigurationAction) bool { return true })
	cell, err := runtime.CreateCell(ctx, jobdb.CreateCellRequest{TenantID: tenant, Name: "build", Repo: "example.test/build"})
	require.NoError(t, err)
	key := jobdb.CellKey{TenantID: tenant, CellID: cell.ID}
	local, err := runtime.GetCellConfiguration(ctx, key)
	require.NoError(t, err)
	revision, err := runtime.SetCellConfigurationValue(ctx, jobdb.SetCellConfigurationValueRequest{CellKey: key, Name: "local", Value: json.RawMessage("1"), ExpectedRevision: local.Revision})
	require.NoError(t, err)
	defaultsLocked, releaseDefaults := make(chan struct{}), make(chan struct{})
	defer func() {
		select {
		case <-releaseDefaults:
		default:
			close(releaseDefaults)
		}
	}()
	tenantWrite := make(chan error, 1)
	go func() {
		_, err := runtime.Store.Update(ctx, tenant, func(jobdb.ConfigurationSnapshot) (jobdb.ConfigurationSnapshot, error) {
			close(defaultsLocked)
			select {
			case <-releaseDefaults:
				return jobdb.ConfigurationSnapshot{Revision: "cfg-locked", Values: map[string]json.RawMessage{"default": json.RawMessage("2")}}, nil
			case <-ctx.Done():
				return jobdb.ConfigurationSnapshot{}, ctx.Err()
			}
		})
		tenantWrite <- err
	}()
	<-defaultsLocked
	type result struct {
		values map[string]json.RawMessage
		err    error
	}
	read := make(chan result, 1)
	go func() {
		snapshot, err := runtime.GetNamedCellConfiguration(ctx, tenant, "build", false)
		read <- result{snapshot.Values, err}
	}()
	require.Eventually(t, func() bool {
		if runtime.engine.mu.TryLock() {
			runtime.engine.mu.Unlock()
			return false
		}
		return true
	}, time.Second, time.Millisecond, "cell snapshot must stay locked while the tenant layer is copied")
	cellWrite := make(chan error, 1)
	go func() {
		_, err := runtime.SetCellConfigurationValue(ctx, jobdb.SetCellConfigurationValueRequest{CellKey: key, Name: "local", Value: json.RawMessage("3"), ExpectedRevision: revision})
		cellWrite <- err
	}()
	close(releaseDefaults)
	require.NoError(t, <-tenantWrite)
	captured := <-read
	require.NoError(t, captured.err)
	require.Equal(t, map[string]json.RawMessage{"default": json.RawMessage("2"), "local": json.RawMessage("1")}, captured.values)
	require.NoError(t, <-cellWrite)
	current, err := runtime.GetNamedCellConfiguration(context.Background(), tenant, "build", false)
	require.ErrorIs(t, err, jobdb.ErrConfigurationForbidden)
	require.Empty(t, current.Values)
	current, err = runtime.GetNamedCellConfiguration(ctx, tenant, "build", false)
	require.NoError(t, err)
	require.Equal(t, "3", string(current.Values["local"]))
}
