package remote

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/internal/runtimeapi"
	"github.com/stretchr/testify/require"
)

const diagnosticSecret = "private-lease-token"

type diagnosticTransport func(*http.Request) (*http.Response, error)

func (f diagnosticTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

type diagnosticBody struct {
	err          error
	read, closed bool
}

func (b *diagnosticBody) Read([]byte) (int, error) { b.read = true; return 0, b.err }
func (b *diagnosticBody) Close() error             { b.closed = true; return nil }

type observedDiagnosticBody struct {
	io.ReadCloser
	once    sync.Once
	reading chan struct{}
}

func (b *observedDiagnosticBody) Read(p []byte) (int, error) {
	b.once.Do(func() { close(b.reading) })
	return b.ReadCloser.Read(p)
}

func validDiagnosticSnapshot() runtimeapi.ExecutionLease {
	expiry, worker := time.Now().Add(time.Hour), "worker"
	return runtimeapi.ExecutionLease{Job: runtimeapi.JobHandle{Cell: "test", CellId: "cell-test", CellRepo: "example.test/test", JobKey: runtimeapi.JobKey{TenantId: "tenant", JobId: "job"}}, LeaseId: "lease", LeaseToken: "replacement", WorkerId: &worker, ExpiresAt: &expiry, ClientPayloadRevision: "0"}
}

func TestLeaseRenewalErrorOnlyDisplaysSafeCauses(t *testing.T) {
	unsafe := &jobdb.LeaseRenewalError{Err: errors.New(diagnosticSecret)}
	require.NotContains(t, unsafe.Error(), diagnosticSecret)
	require.NotContains(t, fmt.Sprintf("%#v", unsafe), diagnosticSecret)
	for _, cause := range []error{nil, context.Canceled, jobdb.ErrExecutionLeaseLost} {
		err := &jobdb.LeaseRenewalError{Err: cause}
		require.Equal(t, "execution lease renewal failed", err.Error())
		require.Equal(t, cause, errors.Unwrap(err))
	}
}
