package goalstate

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/runtime/cellstate"
	"github.com/stretchr/testify/require"
)

func descriptor(t *testing.T, job jobdb.SubmitJob) Preparation {
	t.Helper()
	p, err := SubmitPreparation(descriptorLease(job.TenantId, "parent", "lease", "worker"), jobdb.SubmitJobRequest{Job: job}, "parent")
	require.NoError(t, err)
	return p
}

func TestHandoffFromDescriptor(t *testing.T) {
	for _, descriptor := range []string{
		`pending`,
		`{"Kind":"reservation","Job":{"supersede":"old"},"Principal":"owner"}`,
		`{"Kind":"submit","Job":{"JobType":"work"}}`,
	} {
		intent, err := HandoffFromDescriptor(descriptor)
		require.NoError(t, err, "%s", descriptor)
		require.Empty(t, intent, "%s", descriptor)
	}
	for _, kind := range []string{"submit", "restart"} {
		intent, err := HandoffFromDescriptor(`{"Kind":"` + kind + `","Job":{"supersede":"old"},"Principal":"owner"}`)
		require.NoError(t, err)
		require.Equal(t, HandoffIntent{PreviousJobID: "old", Principal: "owner"}, intent)
	}
	_, err := HandoffFromDescriptor(`{"Kind":"submit","Job":{"supersede":123}}`)
	require.Error(t, err)
}

func TestSubmitDescriptorLegacyCompatibility(t *testing.T) {
	job := jobdb.SubmitJob{TenantId: "tenant", JobID: "dest", JobType: "work", Cell: "alias", CellRepo: "example.test/work"}
	p := descriptor(t, job)
	// Recreate the pre-selector descriptor, which serialized the same job without
	// a GoalID field. Omitted selection must compare byte-for-byte with it.
	raw, err := json.Marshal(job)
	require.NoError(t, err)
	var legacy map[string]any
	require.NoError(t, json.Unmarshal(raw, &legacy))
	delete(legacy, "GoalID")
	legacy["JobID"] = ""
	legacy["Cell"] = ""
	legacy["CellRepo"] = ""
	want, err := canonicalJSON(struct {
		Kind, Parent string
		Job          any
		Data         string
	}{"submit", "parent", legacy, ""})
	require.NoError(t, err)
	require.Equal(t, want, p.Descriptor)
	require.Empty(t, p.SelectedGoalID)
}

func TestExactSubmitDescriptorSemanticIdentity(t *testing.T) {
	base := func() jobdb.SubmitJob {
		return jobdb.SubmitJob{TenantId: "tenant", JobID: "dest", Cell: "work", CellRepo: "example.test/work", JobType: "work", Data: jobdb.NewTaskDataOrPanic(map[string]any{"a": 1, "b": 2}, jobdb.NewArtifactFromBytes("input", []byte("original"))), Metadata: json.RawMessage(`{"a":1,"b":2}`)}
	}
	original := descriptor(t, base())
	for name, change := range map[string]func(*jobdb.SubmitJob){
		"type":     func(j *jobdb.SubmitJob) { j.JobType = "other" },
		"tenant":   func(j *jobdb.SubmitJob) { j.TenantId = "other" },
		"metadata": func(j *jobdb.SubmitJob) { j.Metadata = json.RawMessage(`{"a":3}`) },
		"data":     func(j *jobdb.SubmitJob) { j.Data = jobdb.NewTaskDataOrPanic(3) },
		"artifact": func(j *jobdb.SubmitJob) {
			j.Data = jobdb.NewTaskDataOrPanic(map[string]any{"a": 1, "b": 2}, jobdb.NewArtifactFromBytes("input", []byte("changed")))
		},
		"payload": func(j *jobdb.SubmitJob) {
			j.ClientPayloadUpdate = &jobdb.ClientPayloadUpdate{Mode: "reset", Value: json.RawMessage(`{"state":1}`)}
		},
		"policy": func(j *jobdb.SubmitJob) { j.RunPolicy.Retry.MaximumAttempts = 4 },
		"dependency": func(j *jobdb.SubmitJob) {
			j.Dependencies = []jobdb.Dependency{{Target: jobdb.DependencyTarget{JobID: "upstream"}, Condition: jobdb.JobPrereqSuccess}}
		},
		"prerequisite": func(j *jobdb.SubmitJob) {
			j.Prerequisites = []jobdb.JobPrerequisite{{JobID: "prior", Condition: jobdb.JobPrereqComplete}}
		},
		"schema":       func(j *jobdb.SubmitJob) { j.Schema = &jobdb.JobSchemaSelector{Hash: "schema"} },
		"availability": func(j *jobdb.SubmitJob) { v := time.Unix(123, 0); j.AvailableAt = &v },
	} {
		t.Run(name, func(t *testing.T) {
			j := base()
			change(&j)
			p := descriptor(t, j)
			require.NotEqual(t, original.Descriptor, p.Descriptor)
			require.Error(t, PreparationMismatch(original.Descriptor, p.Descriptor))
		})
	}
	equivalent := base()
	equivalent.Metadata = json.RawMessage(`{ "b":2, "a":1 }`)
	equivalent.Data = jobdb.NewTaskDataOrPanic(json.RawMessage(`{ "b":2, "a":1 }`), jobdb.NewArtifactFromBytes("input", []byte("original")))
	require.Equal(t, original.Descriptor, descriptor(t, equivalent).Descriptor)
	request := jobdb.SubmitJobRequest{Job: base(), WorkerID: "different", RequestTime: time.Now()}
	p, err := SubmitPreparation(descriptorLease(request.Job.TenantId, "parent", "lease", "worker"), request, "parent")
	require.NoError(t, err)
	require.Equal(t, original.Descriptor, p.Descriptor)
	p, err = SubmitPreparation(descriptorLease(request.Job.TenantId, "other-parent", "lease", "worker"), request, "other-parent")
	require.NoError(t, err)
	require.NotEqual(t, original.Descriptor, p.Descriptor)
}

func TestPreparationRejectsRetiredInputs(t *testing.T) {
	for _, job := range []jobdb.SubmitJob{{GoalID: "goal"}, {TenantId: "tenant", GoalID: "goal"}, {TenantId: "tenant", JobID: "dest", GoalID: " "}} {
		_, err := SubmitPreparation(context.Background(), jobdb.SubmitJobRequest{Job: job}, "")
		require.ErrorIs(t, err, jobdb.ErrPrimaryGoalSelectionUnsupported)
	}
	_, err := RestartPreparation(context.Background(), jobdb.SubmitRestartJobRequest{Job: jobdb.SubmitRestartJob{ShareGoal: true}}, "")
	require.ErrorIs(t, err, jobdb.ErrJobGoalSemanticsUnsupported)
	_, err = SubmitPreparation(context.Background(), jobdb.SubmitJobRequest{Job: jobdb.SubmitJob{Dependencies: []jobdb.Dependency{{Target: jobdb.DependencyTarget{JobID: "source", GoalID: "goal"}, Condition: jobdb.JobPrereqSuccess}}}}, "")
	require.ErrorIs(t, err, jobdb.ErrInvalidDependency)
}

func descriptorLease(tenant, parent, lease, worker string) context.Context {
	return cellstate.WithLease(context.Background(), cellstate.LeaseProof{JobKey: jobdb.JobKey{TenantId: tenant, JobId: parent}, LeaseID: lease, WorkerID: worker})
}

func TestParentIdentityDescriptorNormalization(t *testing.T) {
	a := descriptorLease("tenant", "A", "first", "worker-1")
	later := descriptorLease("tenant", "A", "second", "worker-2")
	b := descriptorLease("tenant", "B", "third", "worker-3")
	submit := jobdb.SubmitJobRequest{Job: jobdb.SubmitJob{TenantId: "tenant", JobType: "work", Data: jobdb.NewTaskDataOrPanic(1)}}
	restart := jobdb.SubmitRestartJobRequest{Job: jobdb.SubmitRestartJob{PriorJobKey: jobdb.JobKey{TenantId: "tenant", JobId: "source"}, LastStepToKeep: 0}}
	for _, build := range []func(context.Context, string) (Preparation, error){
		func(ctx context.Context, claim string) (Preparation, error) {
			return SubmitPreparation(ctx, submit, claim)
		},
		func(ctx context.Context, claim string) (Preparation, error) {
			return RestartPreparation(ctx, restart, claim)
		},
	} {
		omitted, err := build(a, "")
		require.NoError(t, err)
		explicit, err := build(a, "A")
		require.NoError(t, err)
		retry, err := build(later, "")
		require.NoError(t, err)
		other, err := build(b, "")
		require.NoError(t, err)
		require.Equal(t, omitted.Descriptor, explicit.Descriptor)
		require.Equal(t, omitted.Descriptor, retry.Descriptor)
		require.NotEqual(t, omitted.Descriptor, other.Descriptor)
		require.Equal(t, "A", omitted.ParentJobID)
	}
	old, err := SubmitPreparation(a, submit, "")
	require.NoError(t, err)
	submit.Job.Data = jobdb.NewTaskDataOrPanic(2)
	changed, err := SubmitPreparation(a, submit, "")
	require.NoError(t, err)
	require.NotEqual(t, old.Descriptor, changed.Descriptor)
}
