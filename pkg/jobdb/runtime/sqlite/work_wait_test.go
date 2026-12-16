package sqlite_test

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

func readyWorkHarnesses() []runtimetest.Harness {
	capabilities := runtimetest.Capabilities{Leases: true, LongPoll: true}
	return []runtimetest.Harness{
		{Name: "sqlite", Capabilities: capabilities, New: func(tb testing.TB) runtimetest.Fixture {
			runtime, err := sqlite.NewFromConfig(context.Background(), sqlite.Config{Projects: celltest.UnrestrictedProjects{}, DBPath: filepath.Join(tb.TempDir(), "jobs.db")})
			require.NoError(tb, err)
			return runtimetest.Fixture{Runtime: runtime, Cleanup: func(ctx context.Context) error { return runtime.Close(ctx) }}
		}},
		{Name: "toy", Capabilities: capabilities, New: func(tb testing.TB) runtimetest.Fixture {
			return runtimetest.Fixture{Runtime: toy.New(toy.WithProjects(celltest.UnrestrictedProjects{}))}
		}},
	}
}

func TestLongPollPhaseA(t *testing.T) {
	runtimetest.RunLongPollConformance(t, readyWorkHarnesses()...)
}

func TestLongPollPhaseB(t *testing.T) {
	runtimetest.RunLongPollTimerConformance(t, readyWorkHarnesses()...)
}
