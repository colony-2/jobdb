package jobdb

import (
	"encoding/json"
	"errors"
	"testing"
)

func TestDependencyFailureEnvelope(t *testing.T) {
	const exact = `{"code":"job_dependency_failed","jobId":"prior","message":"prerequisite did not succeed"}`
	const historical = `{"code":"goal_failed","goalId":"retired","message":"old failure","terminalJobIds":["prior"]}`
	for _, test := range []struct {
		name  string
		attrs map[string]interface{}
		want  bool
	}{
		{"exact", map[string]interface{}{dependencyFailureAttr: json.RawMessage(exact)}, true},
		{"historical", map[string]interface{}{"_jobdb_goal_failure": json.RawMessage(historical)}, false},
		{"goal under exact key", map[string]interface{}{dependencyFailureAttr: json.RawMessage(historical)}, false},
		{"goal fields in exact envelope", map[string]interface{}{dependencyFailureAttr: json.RawMessage(`{"code":"job_dependency_failed","jobId":"prior","message":"failure","goalId":"retired"}`)}, false},
		{"missing job", map[string]interface{}{dependencyFailureAttr: json.RawMessage(`{"code":"job_dependency_failed","message":"failure"}`)}, false},
		{"null message", map[string]interface{}{dependencyFailureAttr: json.RawMessage(`{"code":"job_dependency_failed","jobId":"prior","message":null}`)}, false},
		{"mixed markers", map[string]interface{}{dependencyFailureAttr: json.RawMessage(exact), "_jobdb_goal_failure": json.RawMessage(historical)}, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			payload := AppErrorPayload{Attrs: test.attrs}
			err, ok := DependencyFailureFromAppError(payload)
			if ok != test.want {
				t.Fatalf("decoded=%v, want=%v", ok, test.want)
			}
			if !ok {
				return
			}
			var failure *DependencyFailedError
			if !errors.As(err, &failure) || failure.Failure.JobID != "prior" || !failure.NonRetryable() {
				t.Fatalf("wrong exact failure: %#v", err)
			}
			var app AppError
			if !errors.As(err, &app) {
				t.Fatal("exact failure does not preserve the application envelope")
			}
			raw, marshalErr := json.Marshal(app.Payload.Attrs[dependencyFailureAttr])
			if marshalErr != nil || string(raw) != exact {
				t.Fatalf("encoded failure = %s, %v", raw, marshalErr)
			}
		})
	}
}
