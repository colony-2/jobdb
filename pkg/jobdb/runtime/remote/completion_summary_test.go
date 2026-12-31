package remote

import (
	"encoding/json"
	"testing"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/stretchr/testify/require"
)

func TestCompletionSummaryWireEncoding(t *testing.T) {
	for _, status := range []string{"", "success", "failed_app", "failed_system", "failed_timeout", "cancelled", "future_category"} {
		t.Run(status, func(t *testing.T) {
			want := jobdb.JobSummary{JobKey: jobdb.JobKey{TenantId: "tenant", JobId: "job"}, JobType: "job", Status: jobdb.JobStatusCompleted, CompletionStatus: status}
			if status != "" && status != "success" {
				want.CompletionDetail = "exact detail\nwith unicode: \u2603"
			}
			wire, err := jobSummaryToAPI(want)
			require.NoError(t, err)
			raw, err := json.Marshal(wire)
			require.NoError(t, err)
			var properties map[string]json.RawMessage
			require.NoError(t, json.Unmarshal(raw, &properties))
			for key, expected := range map[string]string{"completionStatus": want.CompletionStatus, "completionDetail": want.CompletionDetail} {
				if expected == "" {
					require.NotContains(t, properties, key)
					continue
				}
				var actual string
				require.NoError(t, json.Unmarshal(properties[key], &actual))
				require.Equal(t, expected, actual)
			}
		})
	}
}

func TestCompactListWireKeepsRequiredCompatibilityFields(t *testing.T) {
	wire, err := jobSummaryToAPI(jobdb.JobSummary{
		JobKey: jobdb.JobKey{TenantId: "tenant", JobId: "job"}, Status: jobdb.JobStatusReady, JobType: "work",
		BlockingWaitSummary: &jobdb.DependencyWaitSummary{WaitID: "wait"},
	})
	require.NoError(t, err)
	raw, err := json.Marshal(wire)
	require.NoError(t, err)
	var properties map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(raw, &properties))
	require.JSONEq(t, `[]`, string(properties["waitFor"]))
	require.JSONEq(t, `{}`, string(properties["executionState"]))
	require.JSONEq(t, `{"waitId":"wait"}`, string(properties["blockingWaitSummary"]))
	for _, key := range []string{"otherGoalIds", "goalId", "blockingWait", "completionDetail", "clientPayload"} {
		require.NotContains(t, properties, key)
	}
}
