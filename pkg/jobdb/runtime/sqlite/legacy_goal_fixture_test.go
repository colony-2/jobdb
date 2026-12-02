package sqlite

import (
	"context"
	"database/sql"
	"testing"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/internal/goalstate"
	"github.com/stretchr/testify/require"
)

func savedPrimaryID(t testing.TB, runtime *Runtime, key jobdb.JobKey) string {
	t.Helper()
	var id string
	require.NoError(t, runtime.db.QueryRow(`SELECT goal_id FROM jobdb_jobs WHERE tenant_id=? AND job_id=?`, key.TenantId, key.JobId).Scan(&id))
	return id
}

func goalEngine(ctx context.Context, query goalQuery) goalstate.Engine {
	return goalstate.Engine{Store: retainedQueryStore(ctx, query), Now: time.Now().UTC()}
}

func retainedGoalFixture(runtime *Runtime, ctx context.Context, key jobdb.GoalKey) (jobdb.GoalInfo, error) {
	return retainedQueryStore(ctxOrBackground(ctx), runtime.db).Goal(key)
}

func failLegacyGoalFixture(runtime *Runtime, ctx context.Context, req jobdb.FailGoalRequest) (result jobdb.GoalInfo, err error) {
	ctx = ctxOrBackground(ctx)
	err = runtime.withTx(ctx, func(tx *sql.Tx) error {
		var failure error
		result, failure = goalEngine(ctx, tx).FailWithRecord(req)
		return failure
	})
	return result, err
}
