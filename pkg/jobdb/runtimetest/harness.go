package runtimetest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/celltest"
)

type Capabilities struct {
	Leases         bool
	SchemaRegistry bool
	RuntimeStorage bool
	LongPoll       bool
}

type Harness struct {
	Name         string
	Capabilities Capabilities
	New          func(testing.TB) Fixture
}

type Fixture struct {
	// LeaseEventLeaseValidity supplies read-only authoritative backend validation for
	// RunLeaseEventConformance when Runtime is transport-backed. It must match the
	// job, lease and worker identities and return persisted expiry without mutation
	// or reading events. Other suites ignore it. Native wrappers forwarding
	// ValidateExecutionLeaseByID should omit it; native deadlines must match exactly.
	// Remote consumers must wire this hook to their backend, not their HTTP client.
	LeaseEventLeaseValidity func(context.Context, jobdb.JobKey, string, string) (jobdb.LeaseValidity, error)

	Runtime        jobdb.ConsumerRuntime
	SchemaRegistry jobdb.JobSchemaRegistry
	WorkerTenantID string
	Cleanup        func(context.Context) error
}

type builtFixture struct {
	Name           string
	Runtime        jobdb.ConsumerRuntime
	SchemaRegistry jobdb.JobSchemaRegistry

	WorkerTenantID string

	cleanup func(context.Context) error
}

func (f *builtFixture) Shutdown(t testing.TB) {
	t.Helper()
	if f == nil {
		return
	}
	if f.cleanup != nil {
		ctx, cancel := context.WithTimeout(celltest.Context(context.Background()), 10*time.Second)
		defer cancel()
		if err := f.cleanup(ctx); err != nil {
			t.Fatalf("cleanup %s runtime fixture: %v", f.Name, err)
		}
	}
}

func buildFixture(t testing.TB, harness Harness) *builtFixture {
	t.Helper()
	if strings.TrimSpace(harness.Name) == "" {
		t.Fatal("runtimetest: harness name is required")
	}
	if harness.New == nil {
		t.Fatalf("runtimetest: %s harness constructor is required", harness.Name)
	}
	fixture := harness.New(t)
	if fixture.Runtime == nil {
		t.Fatalf("runtimetest: %s fixture runtime is required", harness.Name)
	}
	schemaRegistry := fixture.SchemaRegistry
	if schemaRegistry == nil {
		schemaRegistry, _ = fixture.Runtime.(jobdb.JobSchemaRegistry)
	}
	workerTenantID := fixture.WorkerTenantID
	if strings.TrimSpace(workerTenantID) == "" {
		workerTenantID = "tenant-worker-" + safeHarnessName(harness.Name)
	}

	return &builtFixture{
		Name:           harness.Name,
		Runtime:        fixture.Runtime,
		SchemaRegistry: schemaRegistry,
		WorkerTenantID: workerTenantID,
		cleanup:        fixture.Cleanup,
	}
}

var unsafeHarnessName = regexp.MustCompile(`[^A-Za-z0-9_-]+`)

func safeHarnessName(name string) string {
	out := unsafeHarnessName.ReplaceAllString(strings.TrimSpace(name), "-")
	out = strings.Trim(out, "-_")
	if out == "" {
		return "runtime"
	}
	return out
}

func WaitForRuntimeStatus(t testing.TB, ctx context.Context, runtime jobdb.JobRunReader, jobKey jobdb.JobKey, want jobdb.JobStatus) {
	t.Helper()
	waitForStatus(t, ctx, func(ctx context.Context) (jobdb.JobStatus, error) {
		job, err := runtime.GetJob(ctx, jobKey)
		return job.Status, err
	}, want)
}

func MustDecodeNumberTaskData(t testing.TB, data jobdb.TaskData) int {
	t.Helper()
	if data == nil {
		t.Fatal("missing task data")
	}
	raw, err := data.GetData()
	if err != nil {
		t.Fatalf("get task data: %v", err)
	}
	return decodeNumber(t, raw)
}

func NumberTaskData(n int) jobdb.TaskData {
	return jobdb.NewTaskDataOrPanic(map[string]int{"n": n})
}

const (
	SequenceJobName = "seq"
	AddOneTaskName  = "add"
	DoubleTaskName  = "double"
	MissingTaskName = "missing"
	FailingJobName  = "failing"
)

func decodeNumber(t testing.TB, raw json.RawMessage) int {
	t.Helper()
	payload := map[string]int{}
	if err := json.Unmarshal(raw, &payload); err != nil {
		t.Fatalf("decode numeric payload: %v", err)
	}
	return payload["n"]
}

func waitForStatus(t testing.TB, ctx context.Context, check func(context.Context) (jobdb.JobStatus, error), want jobdb.JobStatus) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		status, err := check(ctx)
		if err == nil && status == want {
			return
		}
		if err != nil && !errors.Is(err, jobdb.ErrJobNotFound) && !errors.Is(err, context.Canceled) {
			t.Fatalf("check status: %v", err)
		}
		select {
		case <-ctx.Done():
			t.Fatalf("wait for status: %v", ctx.Err())
		case <-time.After(20 * time.Millisecond):
		}
	}
	t.Fatalf("job did not reach status %s", want)
}

func numberFromTaskData(data jobdb.TaskData) (int, error) {
	if data == nil {
		return 0, fmt.Errorf("missing task data")
	}
	raw, err := data.GetData()
	if err != nil {
		return 0, err
	}
	payload := map[string]int{}
	if err := json.Unmarshal(raw, &payload); err != nil {
		return 0, err
	}
	return payload["n"], nil
}
