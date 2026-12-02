package workflow

import (
	"encoding/json"
	"errors"
	"testing"

	"github.com/colony-2/jobdb/pkg/jobdb"
)

func TestReplayDependencyFailureEnvelopeAndChapter(t *testing.T) {
	const exact = `{"message":"prerequisite job prior did not succeed","level":"error","attrs":{"_jobdb_dependency_failure":{"code":"job_dependency_failed","jobId":"prior","message":"prerequisite job prior did not succeed"}}}`
	const historical = `{"message":"recorded legacy failure","level":"error","attrs":{"_jobdb_goal_failure":{"code":"goal_failed","goalId":"retired","message":"legacy failure","terminalJobIds":["prior"]}}}`
	for _, test := range []struct {
		name    string
		payload string
		exact   bool
	}{
		{"exact", exact, true},
		{"historical", historical, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			var payload AppErrorPayload
			if err := json.Unmarshal([]byte(test.payload), &payload); err != nil {
				t.Fatal(err)
			}
			data, envelopeErr := envelopeToTaskData(chapterEnvelope{Payload: json.RawMessage(test.payload), PayloadKind: payloadKindAppError}, nil)
			raw, err := data.GetData()
			if err != nil || string(raw) != test.payload {
				t.Fatalf("envelope bytes changed: %s, %v", raw, err)
			}
			_, chapterErr := chapterToTaskData(nil, JobKey{TenantId: "tenant", JobId: "consumer"}, Chapter{
				Ordinal: 1, Body: JobAttemptOutcomeChapter{Outcome: AppErrorOutcome{Error: payload}},
			})
			for _, decoded := range []error{envelopeErr, chapterErr} {
				var dependency *jobdb.DependencyFailedError
				if errors.As(decoded, &dependency) != test.exact {
					t.Fatalf("wrong failure type %T: %v", decoded, decoded)
				}
				if test.exact && (dependency.Failure.JobID != "prior" || !dependency.NonRetryable()) {
					t.Fatalf("incorrect exact dependency failure: %#v", dependency)
				}
				if !jobdb.IsAppError(decoded) {
					t.Fatalf("not a recorded application failure: %T %v", decoded, decoded)
				}
			}
		})
	}
}
