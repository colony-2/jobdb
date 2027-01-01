package remote

import (
	"bytes"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/celltest"
	"github.com/stretchr/testify/require"
)

func TestInterludeReadAuthorityHTTP(t *testing.T) {
	for _, backendKind := range []string{"toy", "sqlite"} {
		for _, scope := range []string{"tenants", "projects"} {
			t.Run(backendKind+"/"+scope, func(t *testing.T) {
				testInterludeReadAuthority(t, consumerBackend(t, backendKind), scope)
			})
		}
		t.Run(backendKind+"/expired-backend-lease", func(t *testing.T) {
			testInterludeBackendLeaseExpiry(t, consumerBackend(t, backendKind))
		})
	}
}

func newTestInterludeHTTP(t *testing.T, backend jobdb.WorkflowRuntime, key jobdb.JobKey, scope, leaseID string) (interludeHTTPFixture, *leaseTokenSigner) {
	t.Helper()
	secret := bytes.Repeat([]byte{0x81}, 32)
	opts := ServerOptions{LeaseTokenSigningKey: secret}
	signer, err := newLeaseTokenSignerWithKey(secret)
	require.NoError(t, err)
	regular, err := NewConsumerServerWithOptions(backend, opts)
	require.NoError(t, err)
	isolated, err := NewDelegationServerWithOptions(backend, opts)
	require.NoError(t, err)
	unsupported, err := NewConsumerServerWithOptions(unsupportedInterludeProvider{backend, backend.(jobdb.ConfigurationAdmin), backend.(jobdb.ProjectExistence), backend.(interludeLeaseValidator)}, opts)
	require.NoError(t, err)
	return newInterludeHTTPFixture(t, key, scope, leaseID, regular, isolated, unsupported), signer
}

func testInterludeReadAuthority(t *testing.T, backend jobdb.WorkflowRuntime, scope string) {
	t.Helper()
	ctx := celltest.Context(t.Context())
	key := submitCommentJob(t, ctx, backend)
	lease, err := backend.GetJobLease(ctx, jobdb.GetJobLeaseRequest{JobKey: key, WorkerID: "worker", Routes: []jobdb.Route{{JobType: "comment-job"}}, LeaseDuration: time.Minute})
	require.NoError(t, err)
	require.NotNil(t, lease)
	fixture, signer := newTestInterludeHTTP(t, backend, key, scope, lease.LeaseID())
	owner, err := signer.mintForLease(lease, time.Minute)
	require.NoError(t, err)
	claims, err := signer.parse(owner)
	require.NoError(t, err)
	legacy := func(permissions jobdb.DelegationPermissions) string {
		t.Helper()
		grant, _, _, err := decodeGrant(claims.Grant, true)
		require.NoError(t, err)
		permissions.ReadComments = true
		step, err := json.Marshal(grantStep{Kind: "restrict", Version: 1, ID: "legacy-comment-grant", Permissions: permissions, CommentInvocation: "f9328c5c-6c98-4c34-b6e3-2896d9c529cc"})
		require.NoError(t, err)
		require.NoError(t, grant.AddFirstPartyCaveat(step))
		credential, err := encodeGrant(grant)
		require.NoError(t, err)
		return credential
	}
	legacyPartial := legacy(jobdb.DelegationPermissions{Read: &jobdb.DelegationChapters{Ordinals: []int64{1}}})
	credentials := interludeHTTPCredentials{
		owner:      owner,
		legacyFull: legacy(jobdb.DelegationPermissions{Read: &jobdb.DelegationChapters{Any: true}}),
		legacyDeny: []string{legacy(jobdb.DelegationPermissions{}), legacyPartial},
	}
	path := fixture.leasePath + "/comments"
	wrongWorker, err := signer.mintWithPrincipal(key, lease.LeaseID(), "wrong-worker", "", time.Now().Add(time.Minute), time.Minute, nil, claims.Cell)
	require.NoError(t, err)
	fixture.get(t, path, "", http.StatusConflict, "execution_lease_lost", wrongWorker)
	expiredToken, err := signer.mintWithPrincipal(key, lease.LeaseID(), claims.WorkerID, "", time.Now().Add(-time.Hour), time.Minute, nil, claims.Cell)
	require.NoError(t, err)
	fixture.get(t, path, "", http.StatusConflict, "execution_lease_lost", expiredToken)
	checkInterludeReadHTTP(t, fixture, credentials, interludeHTTPAppender(t, ctx, backend, key), func() {
		putCommentTestChapter(t, ctx, backend, lease, 1, jobdb.TaskAttemptOutcomeChapter{Outcome: jobdb.ApplicationOutputOutcome{Output: jobdb.ApplicationOutputBytes{Data: []byte(`0`)}}})
		fixture.get(t, strings.Replace(fixture.leasePath, "/v2/", "/v1/", 1)+"/chapters/1", "isolated", http.StatusOK, "", legacyPartial)
	}, func() {
		require.NoError(t, backend.CancelJob(ctx, jobdb.CancelJobRequest{JobKey: key}))
	})
}

func testInterludeBackendLeaseExpiry(t *testing.T, backend jobdb.WorkflowRuntime) {
	t.Helper()
	ctx := celltest.Context(t.Context())
	key := submitCommentJob(t, ctx, backend)
	const worker = "worker"
	lease, err := backend.GetJobLease(ctx, jobdb.GetJobLeaseRequest{JobKey: key, WorkerID: worker, Routes: []jobdb.Route{{JobType: "comment-job"}}, LeaseDuration: 500 * time.Millisecond})
	require.NoError(t, err)
	require.NotNil(t, lease)
	validator := backend.(interludeLeaseValidator)
	validity, err := validator.ValidateExecutionLeaseByID(ctx, key, lease.LeaseID(), worker)
	require.NoError(t, err)
	fixture, signer := newTestInterludeHTTP(t, backend, key, "tenants", lease.LeaseID())
	credential, err := signer.mintWithPrincipal(key, lease.LeaseID(), worker, "", time.Time{}, time.Minute, nil, validity.Cell)
	require.NoError(t, err)
	path := fixture.leasePath + "/comments"
	fixture.get(t, path, "", http.StatusOK, "", credential)
	require.Eventually(t, func() bool {
		return !time.Now().Before(validity.ExpiresAt)
	}, 5*time.Second, 10*time.Millisecond)
	_, err = validator.ValidateExecutionLeaseByID(ctx, key, lease.LeaseID(), worker)
	require.ErrorIs(t, err, jobdb.ErrExecutionLeaseLost)
	require.NoError(t, signer.validate(credential, key, lease.LeaseID(), time.Now()))
	fixture.get(t, path, "", http.StatusConflict, "execution_lease_lost", credential)
}
