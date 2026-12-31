package sqlite

import (
	"testing"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/stretchr/testify/require"
)

func rawHistory(t *testing.T, r *Runtime, key jobdb.JobKey) [][]byte {
	t.Helper()
	rows, err := r.db.Query(`SELECT body FROM jobdb_chapter_chapters WHERE anthology_id=? AND story_id=? ORDER BY ordinal`, key.TenantId, key.JobId)
	require.NoError(t, err)
	defer rows.Close()
	out := [][]byte{}
	for rows.Next() {
		var b []byte
		require.NoError(t, rows.Scan(&b))
		out = append(out, b)
	}
	require.NoError(t, rows.Err())
	return out
}
func logicalJob(row jobRow) jobRow {
	row.leaseID.Valid = false
	row.leaseID.String = ""
	row.leaseWorkerID.Valid = false
	row.leaseWorkerID.String = ""
	row.leaseExpiresAtNS.Valid = false
	row.leaseExpiresAtNS.Int64 = 0
	row.lastLeaseUpdatedAtNS.Valid = false
	row.lastLeaseUpdatedAtNS.Int64 = 0
	row.updatedAtNS = 0
	row.crashBudgetRemaining = 5
	return row
}
