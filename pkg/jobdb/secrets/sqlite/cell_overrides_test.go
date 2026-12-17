package sqlitesecrets

import (
	"context"
	"database/sql"
	"encoding/json"
	"path/filepath"
	"testing"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/stretchr/testify/require"
)

func TestCellSecretSidecarUpgradeAndIsolation(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "legacy.db")
	legacy, err := sql.Open("sqlite", path)
	require.NoError(t, err)
	_, err = legacy.Exec(`CREATE TABLE secrets (tenant_id TEXT NOT NULL, name TEXT NOT NULL, value TEXT NOT NULL, PRIMARY KEY(tenant_id,name));
 INSERT INTO secrets(tenant_id,name,value) VALUES ('p','token','project-default'), ('p','inherited','inherited-default'), ('other','token','other-default')`)
	require.NoError(t, err)
	require.NoError(t, legacy.Close())
	first, err := Open(ctx, path, jobdb.SecretLimits{})
	require.NoError(t, err)
	key := jobdb.CellKey{TenantID: "p", CellID: "cell"}
	empty, err := first.WriteOverride(ctx, jobdb.SetCellSecretOverrideRequest{CellKey: key, Name: "token", IfAbsent: true})
	require.NoError(t, err)
	item, err := first.WriteOverride(ctx, jobdb.SetCellSecretOverrideRequest{CellKey: key, Name: "canary", Value: "NEVER-RETURN-THIS-VALUE"})
	require.NoError(t, err)
	require.NoError(t, first.Close())
	store, err := Open(ctx, path, jobdb.SecretLimits{})
	require.NoError(t, err)
	defer store.Close()
	inventory, err := store.ListOverrides(ctx, key)
	require.NoError(t, err)
	require.Equal(t, []jobdb.CellSecretOverride{item, empty}, inventory)
	raw, err := json.Marshal(inventory)
	require.NoError(t, err)
	require.NotContains(t, string(raw), "NEVER-RETURN-THIS-VALUE")
	req := jobdb.SecretResolveRequest{TenantID: "p", Names: []string{"token", "inherited", "missing"}, Lease: jobdb.SecretLeaseContext{Cell: jobdb.ResolvedCell{CellID: "cell", Cell: "renamed"}}}
	result, err := store.OverrideProvider().ResolveSecrets(ctx, req)
	require.NoError(t, err)
	require.Equal(t, map[string]jobdb.SecretValue{"token": {}, "inherited": {Value: "inherited-default"}}, result.Secrets)
	result, err = store.ResolveSecrets(ctx, req)
	require.NoError(t, err)
	require.Equal(t, "project-default", result.Secrets["token"].Value)
	for _, cell := range []string{"", "other-cell"} {
		different := req
		different.Lease.Cell.CellID = cell
		result, err = store.OverrideProvider().ResolveSecrets(ctx, different)
		require.NoError(t, err)
		require.Equal(t, "project-default", result.Secrets["token"].Value)
	}
	different := req
	different.TenantID = "other"
	result, err = store.OverrideProvider().ResolveSecrets(ctx, different)
	require.NoError(t, err)
	require.Equal(t, "other-default", result.Secrets["token"].Value)
	require.NoError(t, store.DeleteOverride(ctx, jobdb.RemoveCellSecretOverrideRequest{CellKey: key, Name: "token", ExpectedRevision: empty.Revision}))
	result, err = store.OverrideProvider().ResolveSecrets(ctx, req)
	require.NoError(t, err)
	require.Equal(t, "project-default", result.Secrets["token"].Value)
	_, err = store.db.Exec(`DROP TABLE cell_secret_overrides`)
	require.NoError(t, err)
	result, err = store.OverrideProvider().ResolveSecrets(ctx, req)
	require.ErrorIs(t, err, jobdb.ErrSecretResolutionFailed)
	require.Empty(t, result.Secrets)
}

func TestCellSecretOverrideAtomicPreconditions(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "sidecar.db")
	first, err := Open(ctx, path, jobdb.SecretLimits{})
	require.NoError(t, err)
	defer first.Close()
	second, err := Open(ctx, path, jobdb.SecretLimits{})
	require.NoError(t, err)
	defer second.Close()
	key := jobdb.CellKey{TenantID: "p", CellID: "cell"}
	write := func(store *Store, absent bool, revision string) func() error {
		return func() error {
			_, err := store.WriteOverride(ctx, jobdb.SetCellSecretOverrideRequest{CellKey: key, Name: "name", Value: "same", IfAbsent: absent, ExpectedRevision: revision})
			return err
		}
	}
	race := func(left, right func() error) {
		t.Helper()
		start := make(chan struct{})
		errors := make(chan error, 2)
		go func() { <-start; errors <- left() }()
		go func() { <-start; errors <- right() }()
		close(start)
		require.ElementsMatch(t, []error{nil, jobdb.ErrCellSecretPreconditionFailed}, []error{<-errors, <-errors})
	}
	revision := func() string {
		t.Helper()
		list, err := first.ListOverrides(ctx, key)
		require.NoError(t, err)
		require.Len(t, list, 1)
		return list[0].Revision
	}
	race(write(first, true, ""), write(second, true, ""))
	initial := revision()
	race(write(first, false, initial), write(second, false, initial))
	replaced := revision()
	require.NotEqual(t, initial, replaced)
	race(write(first, false, replaced), func() error {
		return second.DeleteOverride(ctx, jobdb.RemoveCellSecretOverrideRequest{CellKey: key, Name: "name", ExpectedRevision: replaced})
	})
	for range 2 {
		require.NoError(t, first.DeleteOverride(ctx, jobdb.RemoveCellSecretOverrideRequest{CellKey: key, Name: "name"}))
	}
	require.NoError(t, write(second, false, "")())
	recreated := revision()
	require.NotEqual(t, replaced, recreated)
	require.ErrorIs(t, write(first, false, replaced)(), jobdb.ErrCellSecretPreconditionFailed)
	require.ErrorIs(t, first.DeleteOverride(ctx, jobdb.RemoveCellSecretOverrideRequest{CellKey: key, Name: "name", ExpectedRevision: replaced}), jobdb.ErrCellSecretPreconditionFailed)
	require.Equal(t, recreated, revision())
	_, err = second.db.Exec(`PRAGMA busy_timeout=0`)
	require.NoError(t, err)
	_, err = first.db.Exec(`BEGIN IMMEDIATE`)
	require.NoError(t, err)
	defer first.db.Exec(`ROLLBACK`)
	require.ErrorIs(t, write(second, false, recreated)(), jobdb.ErrSecretsUnavailable)
}
