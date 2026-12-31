package exactinput

import (
	"strings"
	"testing"
)

func TestEquivalentDescriptorsOnlyNeutralGoalDefaults(t *testing.T) {
	const restart = `{"Kind":"restart","Parent":"lease-parent","Principal":"principal","Input":"input-digest","Output":"output-digest","Job":{"PriorJobKey":{"tenantId":"tenant","jobId":"source"},"LastStepToKeep":2,"Dependencies":[{"target":{"jobId":"target"},"condition":"success"}]}}`
	const submit = `{"Kind":"submit","Parent":"lease-parent","Data":"input-digest","Job":{"TenantId":"tenant","JobType":"work","Dependencies":[{"target":{"jobId":"target"},"condition":"success"}]}}`
	for _, test := range []struct{ name, current, previous string }{
		{"restart", restart, strings.Replace(restart, `"Job":{`, `"Job":{"ShareGoal":false,`, 1)},
		{"submit", submit, strings.Replace(submit, `"Job":{`, `"Job":{"GoalID":"",`, 1)},
		{"exact target", submit, strings.Replace(submit, `"target":{`, `"target":{"goalId":"",`, 1)},
	} {
		t.Run(test.name, func(t *testing.T) {
			if !EquivalentDescriptors(test.previous, test.current) {
				t.Fatal("older neutral encoder defaults changed the receipt match")
			}
		})
	}
	for _, change := range []struct{ old, replacement string }{
		{`"Job":{`, `"Job":{"ShareGoal":true,`},
		{`"Job":{`, `"Job":{"ShareGoal":null,`},
		{`"target":{`, `"target":{"goalId":"retired",`},
		{`"restart"`, `"submit"`},
		{`"source"`, `"other-source"`},
		{`"principal"`, `"other-principal"`},
		{`"lease-parent"`, `"other-parent"`},
		{`"output-digest"`, `"other-output"`},
	} {
		if EquivalentDescriptors(strings.Replace(restart, change.old, change.replacement, 1), restart) {
			t.Errorf("descriptor match ignored %s", change.replacement)
		}
	}
}
