package remote

import (
	"bytes"
	"encoding/json"
	"math"
	"testing"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/stretchr/testify/require"
	"gopkg.in/macaroon.v2"
)

// Models a malicious holder: add a correctly chained but potentially invalid
// caveat without using the SDK's subset/deadline validation.
func appendTestRestriction(t *testing.T, token string, p jobdb.DelegationPermissions, d *time.Time) string {
	t.Helper()
	m, _, _, err := decodeGrant(token, true)
	require.NoError(t, err)
	raw, err := json.Marshal(grantStep{Kind: "restrict", Version: 1, ID: "test-step", Permissions: p, NotAfter: d})
	require.NoError(t, err)
	require.NoError(t, m.AddFirstPartyCaveat(raw))
	next, err := encodeGrant(m)
	require.NoError(t, err)
	return next
}

func TestAttenuationIntervalSubsets(t *testing.T) {
	parent := &jobdb.DelegationChapters{Ordinals: []int64{2, 3}, Ranges: []jobdb.DelegationOrdinalRange{{Start: 0, End: 1}, {Start: 4, End: math.MaxInt64}}}
	require.True(t, chaptersSubset(&jobdb.DelegationChapters{Ranges: []jobdb.DelegationOrdinalRange{{Start: 0, End: math.MaxInt64}}}, parent))
	parent.Ordinals = []int64{2}
	require.False(t, chaptersSubset(&jobdb.DelegationChapters{Ranges: []jobdb.DelegationOrdinalRange{{Start: 0, End: math.MaxInt64}}}, parent))
	require.True(t, chaptersSubset(&jobdb.DelegationChapters{Ordinals: []int64{0, 2, math.MaxInt64}}, parent))
}

func TestAttenuationWireVector(t *testing.T) {
	signer := &leaseTokenSigner{key: bytes.Repeat([]byte{7}, 32), audience: "vector-service"}
	root := grantRoot{Version: 1, Purpose: grantPurpose, Audience: signer.audienceID(), KeyID: signer.grantKeyID(), ID: "root-vector", Parent: grantParent{Cell: jobdb.ResolvedCell{Cell: "test", CellID: "cell", CellRepo: "example.test/test"}, TenantID: "tenant", JobID: "job", LeaseID: "lease", WorkerID: "worker"}, Ceiling: grantCeiling}
	raw, err := json.Marshal(root)
	require.NoError(t, err)
	m, err := macaroon.New(signer.grantKey(), raw, "", macaroon.V2)
	require.NoError(t, err)
	deadline := time.Date(2030, 1, 2, 3, 4, 5, 0, time.UTC)
	step := grantStep{Kind: "restrict", Version: 1, ID: "step-vector", Permissions: jobdb.DelegationPermissions{Secrets: []string{"secret"}}, NotAfter: &deadline}
	caveat, err := json.Marshal(step)
	require.NoError(t, err)
	require.NoError(t, m.AddFirstPartyCaveat(caveat))
	token, err := encodeGrant(m)
	require.NoError(t, err)
	const expected = "jdb-m2.AgK8AnsidmVyc2lvbiI6MSwicHVycG9zZSI6ImpvYmRiLmRlbGVnYXRpb24uZ3JhbnQudjIiLCJhdWRpZW5jZSI6InZlY3Rvci1zZXJ2aWNlIiwia2V5SWQiOiI2ZWQ1NzQ5ZjBiYjUxMDQ4IiwiaWQiOiJyb290LXZlY3RvciIsInBhcmVudCI6eyJjZWxsIjp7ImNlbGwiOiJ0ZXN0IiwiY2VsbElkIjoiY2VsbCIsImNlbGxSZXBvIjoiZXhhbXBsZS50ZXN0L3Rlc3QifSwidGVuYW50SWQiOiJ0ZW5hbnQiLCJqb2JJZCI6ImpvYiIsImxlYXNlSWQiOiJsZWFzZSIsIndvcmtlcklkIjoid29ya2VyIn0sImNlaWxpbmciOiJqb2JkYi5yZXNvdXJjZS1hY3Rpb25zLnYyIn0AAoEBeyJraW5kIjoicmVzdHJpY3QiLCJ2ZXJzaW9uIjoxLCJpZCI6InN0ZXAtdmVjdG9yIiwicGVybWlzc2lvbnMiOnsic2VjcmV0cy5yZXNvbHZlIjpbInNlY3JldCJdfSwibm90QWZ0ZXIiOiIyMDMwLTAxLTAyVDAzOjA0OjA1WiJ9AAAGIOcG1Ha_AWGUdTFq4YrdbQVG2kDQ9aenxTRbJPKix1I7"
	require.Equal(t, expected, token)
	c, err := signer.parseDelegation(expected)
	require.NoError(t, err)
	require.Equal(t, &deadline, c.Grant.NotAfter)
}

func FuzzAttenuationParsing(f *testing.F) {
	signer := &leaseTokenSigner{key: bytes.Repeat([]byte{7}, 32)}
	root, err := signer.newGrant(leaseTokenClaims{Cell: jobdb.ResolvedCell{Cell: "test", CellID: "cell", CellRepo: "example.test/test"}, TenantID: "t", JobID: "j", LeaseID: "l", WorkerID: "w"})
	if err != nil {
		f.Fatal(err)
	}
	token, _, err := attenuateGrant(root, jobdb.CreateDelegationRequest{Permissions: delegationPolicy()})
	if err != nil {
		f.Fatal(err)
	}
	f.Add("")
	f.Add(root)
	f.Add(token)
	f.Add("jdb-m1.invalid")
	f.Fuzz(func(t *testing.T, token string) {
		_, _ = decodeOwner(token)
		c, err := signer.parseDelegation(token)
		if err == nil {
			require.NotEmpty(t, c.Grant.ID)
			m, _, _, err := decodeGrant(token, false)
			require.NoError(t, err)
			require.GreaterOrEqual(t, len(m.Caveats()), 1)
			require.LessOrEqual(t, len(m.Caveats()), maxDelegationDepth)
			encoded, err := encodeGrant(m)
			require.NoError(t, err)
			require.Equal(t, token, encoded)
		}
	})
}
