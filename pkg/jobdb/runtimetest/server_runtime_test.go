package runtimetest_test

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/colony-2/jobdb/pkg/jobdb/celltest"
	"github.com/colony-2/jobdb/pkg/jobdb/runtime/sqlite"
	"github.com/colony-2/jobdb/pkg/jobdb/runtime/toy"
	"github.com/colony-2/jobdb/pkg/jobdb/runtimetest"
	"github.com/stretchr/testify/require"
)

func TestBuiltInRuntimeConformance(t *testing.T) {
	runtimetest.RunRuntimeConformance(t, nativeHarnesses()...)
}

func TestStartOrAppendConformance(t *testing.T) {
	runtimetest.RunStartOrAppendConformance(t, nativeHarnesses()...)
}

func nativeHarnesses() []runtimetest.Harness {
	ctx := celltest.Context(context.Background())
	capabilities := runtimetest.Capabilities{Leases: true, SchemaRegistry: true, RuntimeStorage: true}
	return []runtimetest.Harness{
		runtimetest.Harness{Name: "toy", Capabilities: capabilities, New: func(tb testing.TB) runtimetest.Fixture {
			return runtimetest.Fixture{Runtime: toy.New(toy.WithProjects(celltest.UnrestrictedProjects{}))}
		}},
		runtimetest.Harness{Name: "sqlite", Capabilities: capabilities, New: func(tb testing.TB) runtimetest.Fixture {
			store, err := sqlite.NewFromConfig(ctx, sqlite.Config{Projects: celltest.UnrestrictedProjects{}, DBPath: filepath.Join(tb.TempDir(), "jobdb.sqlite")})
			require.NoError(tb, err)
			return runtimetest.Fixture{Runtime: store, Cleanup: store.Close}
		}},
	}
}
