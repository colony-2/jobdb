package sqlite

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"testing"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/celltest"
	"github.com/stretchr/testify/require"
)

type cellSecretProjectSpy struct {
	celltest.UnrestrictedProjects
	reads, writes int
	readError     error
}

func (spy *cellSecretProjectSpy) CheckProject(context.Context, string) error {
	spy.reads++
	return spy.readError
}

func (spy *cellSecretProjectSpy) AdmitWrite(context.Context, string) error {
	spy.writes++
	return nil
}

func TestCellSecretEmbeddedAuthorizationAndRetainedCell(t *testing.T) {
	ctx := celltest.Context(context.Background())
	projects := &cellSecretProjectSpy{}
	db, err := sql.Open("sqlite", ":memory:")
	require.NoError(t, err)
	defer db.Close()
	db.SetMaxOpenConns(1)
	runtime, err := New(db, WithProjects(projects))
	require.NoError(t, err)
	defer runtime.Close(ctx)
	cell, err := runtime.CreateCell(ctx, jobdb.CreateCellRequest{TenantID: "p", Name: "owning", Repo: "example.test/owning"})
	require.NoError(t, err)
	key := jobdb.CellKey{TenantID: "p", CellID: cell.ID}
	input := jobdb.SetCellSecretOverrideRequest{CellKey: key, Name: "token", Value: "VALUE-CANARY"}
	projectAdmin := jobdb.WithProjectAdministration(ctx, func(context.Context) error { return nil })
	caller := jobdb.WithCellSecretAdminCaller(ctx, "subject")
	edit := jobdb.WithCellSecretAdministration(caller, "subject", "p", jobdb.CellSecretEdit)
	inventory := jobdb.WithCellSecretAdministration(caller, "subject", "p", jobdb.CellSecretInventory)
	beforeReads, beforeWrites := projects.reads, projects.writes
	for _, deniedCtx := range []context.Context{ctx, projectAdmin, caller, inventory,
		jobdb.WithCellSecretAdministration(caller, "subject", "other", jobdb.CellSecretEdit),
		jobdb.WithCellSecretAdministration(caller, " ", "p", jobdb.CellSecretEdit),
		jobdb.WithCellSecretAdministration(ctx, "subject", "p", jobdb.CellSecretEdit),
		jobdb.WithCellSecretAdminCaller(edit, "another-subject"),
	} {
		_, err = runtime.SetCellSecretOverride(deniedCtx, input)
		require.ErrorIs(t, err, jobdb.ErrCellSecretAdminDenied)
		require.ErrorIs(t, runtime.RemoveCellSecretOverride(deniedCtx, jobdb.RemoveCellSecretOverrideRequest{CellKey: key, Name: "token"}), jobdb.ErrCellSecretAdminDenied)
	}
	for _, deniedCtx := range []context.Context{edit, caller,
		jobdb.WithCellSecretAdministration(ctx, "subject", "p", jobdb.CellSecretInventory),
		jobdb.WithCellSecretAdminCaller(inventory, "another-subject"),
	} {
		_, err = runtime.ListCellSecretOverrides(deniedCtx, key)
		require.ErrorIs(t, err, jobdb.ErrCellSecretAdminDenied)
	}
	require.Equal(t, beforeReads, projects.reads)
	require.Equal(t, beforeWrites, projects.writes)
	uncertain := fmt.Errorf("catalog error with VALUE-CANARY")
	projects.readError = uncertain
	_, err = runtime.SetCellSecretOverride(edit, input)
	require.ErrorIs(t, err, jobdb.ErrSecretResolutionFailed)
	require.NotContains(t, err.Error(), "VALUE-CANARY")
	projects.readError = nil
	first, err := runtime.SetCellSecretOverride(edit, input)
	require.NoError(t, err)
	_, err = runtime.RetireCell(ctx, jobdb.RetireCellRequest{CellKey: key, IfMatch: `"` + cell.Revision + `"`})
	require.NoError(t, err)
	items, err := runtime.ListCellSecretOverrides(inventory, key)
	require.NoError(t, err)
	require.Equal(t, []jobdb.CellSecretOverride{first}, items)
	require.NoError(t, runtime.RemoveCellSecretOverride(edit, jobdb.RemoveCellSecretOverrideRequest{CellKey: key, Name: "token"}))
	encoded, err := json.Marshal(input)
	require.NoError(t, err)
	for _, text := range []string{fmt.Sprint(input), fmt.Sprintf("%+v", input), fmt.Sprintf("%#v", input), string(encoded)} {
		require.NotContains(t, text, "VALUE-CANARY")
	}
}

func TestCellSecretInjectedProviderHasNoShadowStore(t *testing.T) {
	ctx := celltest.Context(context.Background())
	backend, err := NewFromConfig(ctx, Config{DSN: ":memory:", Projects: celltest.UnrestrictedProjects{}, SecretProvider: secretProviderFunc(func(context.Context, jobdb.SecretResolveRequest) (jobdb.SecretResolveResult, error) {
		return jobdb.SecretResolveResult{}, nil
	})})
	require.NoError(t, err)
	defer backend.Close(ctx)
	require.Nil(t, backend.devSecrets)
	require.Nil(t, backend.cellSecretStore)
	key := jobdb.CellKey{TenantID: "p", CellID: "any"}
	_, err = backend.ListCellSecretOverrides(ctx, key)
	require.ErrorIs(t, err, jobdb.ErrCellSecretAdminDenied)
	caller := jobdb.WithCellSecretAdminCaller(ctx, "subject")
	_, err = backend.ListCellSecretOverrides(jobdb.WithCellSecretAdministration(caller, "subject", "p", jobdb.CellSecretInventory), key)
	require.ErrorIs(t, err, jobdb.ErrCellSecretAdminUnsupported)
}
