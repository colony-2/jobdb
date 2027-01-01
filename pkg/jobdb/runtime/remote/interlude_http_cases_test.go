package remote

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/celltest"
	runtimecore "github.com/colony-2/jobdb/pkg/jobdb/runtime/core"
	"github.com/stretchr/testify/require"
)

type interludeLeaseValidator interface {
	ValidateExecutionLeaseByID(context.Context, jobdb.JobKey, string, string) (jobdb.LeaseValidity, error)
}

type unsupportedInterludeProvider struct {
	jobdb.ConsumerRuntime
	jobdb.ConfigurationAdmin
	jobdb.ProjectExistence
	interludeLeaseValidator
}

func (unsupportedInterludeProvider) ListInterludes(ctx context.Context, request jobdb.ListInterludesRequest) (jobdb.InterludePage, error) {
	return (runtimecore.ChapterService{}).ListInterludes(ctx, request)
}

type interludeHTTPFixture struct {
	server    *httptest.Server
	key       jobdb.JobKey
	leaseID   string
	jobPath   string
	leasePath string
}

func newInterludeHTTPFixture(t *testing.T, key jobdb.JobKey, scope, leaseID string, regular, isolated, unsupported http.Handler) interludeHTTPFixture {
	t.Helper()
	server := httptest.NewServer(celltest.Handler(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		switch request.Header.Get("X-Test-Ingress") {
		case "isolated":
			isolated.ServeHTTP(writer, request)
		case "unsupported":
			unsupported.ServeHTTP(writer, request)
		case "dropped":
			panic(http.ErrAbortHandler)
		default:
			regular.ServeHTTP(writer, request)
		}
	})))
	t.Cleanup(server.Close)
	jobPath := "/v2/" + scope + "/" + key.TenantId + "/jobs/" + key.JobId
	return interludeHTTPFixture{server: server, key: key, leaseID: leaseID, jobPath: jobPath, leasePath: jobPath + "/leases/" + leaseID}
}

func (fixture interludeHTTPFixture) request(t *testing.T, method, path, ingress, body string, tokens ...string) (*http.Response, error) {
	t.Helper()
	request, err := http.NewRequestWithContext(t.Context(), method, fixture.server.URL+path, strings.NewReader(body))
	require.NoError(t, err)
	request.Header.Set("X-Test-Ingress", ingress)
	if body != "" {
		request.Header.Set("Content-Type", "application/json")
	}
	for _, token := range tokens {
		request.Header.Add("X-JobDB-Lease-Token", token)
	}
	return fixture.server.Client().Do(request)
}

func (fixture interludeHTTPFixture) expect(t *testing.T, method, path, ingress, body string, status int, code string, tokens ...string) []byte {
	t.Helper()
	response, err := fixture.request(t, method, path, ingress, body, tokens...)
	require.NoError(t, err)
	defer response.Body.Close()
	data, err := io.ReadAll(response.Body)
	require.NoError(t, err)
	require.Equal(t, status, response.StatusCode, "%s %s: %s", method, path, data)
	if code != "" {
		var failure struct {
			Code string `json:"code"`
		}
		require.NoError(t, json.Unmarshal(data, &failure))
		require.Equal(t, code, failure.Code)
	}
	return data
}

func (fixture interludeHTTPFixture) get(t *testing.T, path, ingress string, status int, code string, tokens ...string) []byte {
	t.Helper()
	return fixture.expect(t, http.MethodGet, path, ingress, "", status, code, tokens...)
}

type interludeHTTPCredentials struct {
	owner      string
	legacyFull string
	legacyDeny []string
}

func interludeHTTPAppender(t *testing.T, ctx context.Context, backend jobdb.ChapterAppender, key jobdb.JobKey) func(jobdb.InterludeAudience, int64, string) jobdb.Interlude {
	return func(audience jobdb.InterludeAudience, anchor int64, content string) jobdb.Interlude {
		t.Helper()
		upload := jobdb.ArtifactUpload{Name: "note.txt", Size: int64(len(content)), Open: func() (io.ReadCloser, error) { return io.NopCloser(strings.NewReader(content)), nil }}
		result, err := backend.AppendChapter(ctx, jobdb.AppendChapterRequest{Kind: jobdb.ChapterInterlude, Interlude: &jobdb.AppendInterludeRequest{
			JobKey: key, Anchor: &anchor, RetryKey: content, Audience: audience, ArtifactUploads: []jobdb.ArtifactUpload{upload},
		}})
		require.NoError(t, err)
		require.NotNil(t, result.Interlude)
		return *result.Interlude
	}
}

func checkInterludeReadHTTP(t *testing.T, fixture interludeHTTPFixture, credentials interludeHTTPCredentials, appendInterlude func(jobdb.InterludeAudience, int64, string) jobdb.Interlude, putResult, endLease func()) {
	t.Helper()
	path := fixture.leasePath + "/comments"
	owner := credentials.owner
	delegate := func(readPolicy string) string {
		t.Helper()
		path := "/v1/tenants/" + fixture.key.TenantId + "/jobs/" + fixture.key.JobId + "/leases/" + fixture.leaseID + "/delegations"
		var grant struct{ LeaseToken string }
		data := fixture.expect(t, http.MethodPost, path, "", `{"permissions":`+readPolicy+`}`, 200, "", owner)
		require.NoError(t, json.Unmarshal(data, &grant))
		require.NotEmpty(t, grant.LeaseToken)
		return grant.LeaseToken
	}
	full := delegate(`{"chapters.read":{"any":true}}`)
	partial := delegate(`{"chapters.read":{"ordinals":[1]}}`)
	partialRange := delegate(`{"chapters.read":{"ranges":[{"start":0,"end":1}]}}`)
	empty := delegate(`{}`)
	older := appendInterlude(jobdb.InterludeHumanOnly, 0, "before startup anchor")
	putResult()
	human := appendInterlude(jobdb.InterludeHumanOnly, 1, "human-only")
	task := appendInterlude(jobdb.InterludeInformTask, 1, "inform-task")

	fixture.get(t, path, "", 403, "lease_permission_denied")
	fixture.get(t, path, "", 403, "lease_permission_denied", owner, owner)
	denied := append([]string{partial, partialRange, empty}, credentials.legacyDeny...)
	for _, credential := range denied {
		for _, suffix := range []string{"", "/startup", "/startup/comments?through=3", "/" + human.ID, "/" + human.ID + "/artifacts/note.txt"} {
			fixture.get(t, path+suffix, "isolated", 403, "lease_permission_denied", credential)
		}
	}
	fixture.get(t, fixture.jobPath+"/comments", "", 403, "lease_permission_denied", full)
	fixture.get(t, path, "unsupported", 501, "comments_unsupported", owner)
	fixture.get(t, path+"/"+task.ID+"/artifacts/missing.txt", "", 404, "comment_not_found", owner)
	for _, method := range []string{http.MethodPost, http.MethodPatch, http.MethodDelete} {
		fixture.expect(t, method, path+"/invocation", "", "", 404, "", owner)
	}
	response, err := fixture.request(t, http.MethodGet, path, "dropped", "", owner)
	if response != nil {
		response.Body.Close()
	}
	require.Error(t, err)

	var snapshot jobdb.InterludeStartup
	require.NoError(t, json.Unmarshal(fixture.get(t, path+"/startup", "", 200, "", owner), &snapshot))
	require.Equal(t, task.Sequence, snapshot.Through)
	require.NotNil(t, snapshot.LastResultOrdinal)
	require.EqualValues(t, 1, *snapshot.LastResultOrdinal)
	laterHuman := appendInterlude(jobdb.InterludeHumanOnly, 1, "human-only after snapshot")
	later := appendInterlude(jobdb.InterludeInformTask, 1, "after snapshot")
	readers := []string{owner, full}
	if credentials.legacyFull != "" {
		readers = append(readers, credentials.legacyFull)
	}
	for _, credential := range readers {
		ingress := "isolated"
		if credential == owner {
			ingress = ""
		}
		var ownSnapshot jobdb.InterludeStartup
		require.NoError(t, json.Unmarshal(fixture.get(t, path+"/startup", ingress, 200, "", credential), &ownSnapshot))
		require.Equal(t, later.Sequence, ownSnapshot.Through)
		require.Equal(t, snapshot.LastResultOrdinal, ownSnapshot.LastResultOrdinal)
		var page jobdb.InterludePage
		pinned := fmt.Sprintf("%s/startup/comments?through=%d&lastResultOrdinal=1&limit=1", path, snapshot.Through)
		require.NoError(t, json.Unmarshal(fixture.get(t, pinned, ingress, 200, "", credential), &page))
		require.NotNil(t, page.NextAfter)
		require.Equal(t, human.Sequence, *page.NextAfter)
		require.Len(t, page.Comments, 1)
		require.Equal(t, human.ID, page.Comments[0].ID)
		page = jobdb.InterludePage{}
		require.NoError(t, json.Unmarshal(fixture.get(t, fmt.Sprintf("%s&after=%d", pinned, human.Sequence), ingress, 200, "", credential), &page))
		require.Len(t, page.Comments, 1)
		require.Equal(t, task.ID, page.Comments[0].ID)
		require.Nil(t, page.NextAfter)
		require.NoError(t, json.Unmarshal(fixture.get(t, fmt.Sprintf("%s?after=%d&limit=1", path, snapshot.Through), ingress, 200, "", credential), &page))
		require.Len(t, page.Comments, 1)
		require.Equal(t, laterHuman.ID, page.Comments[0].ID)
		require.NotNil(t, page.NextAfter)
		require.Equal(t, laterHuman.Sequence, *page.NextAfter)
		page = jobdb.InterludePage{}
		require.NoError(t, json.Unmarshal(fixture.get(t, fmt.Sprintf("%s?after=%d", path, laterHuman.Sequence), ingress, 200, "", credential), &page))
		require.Len(t, page.Comments, 1)
		require.Equal(t, later.ID, page.Comments[0].ID)
		require.NoError(t, json.Unmarshal(fixture.get(t, fmt.Sprintf("%s?after=%d", path, later.Sequence), ingress, 200, "", credential), &page))
		require.NotNil(t, page.Comments)
		require.Empty(t, page.Comments)
		require.Equal(t, later.Sequence, page.Through)
		for _, sample := range []struct {
			item jobdb.Interlude
			text string
		}{{human, "human-only"}, {task, "inform-task"}, {older, "before startup anchor"}} {
			item := sample.item
			var exact jobdb.Interlude
			require.NoError(t, json.Unmarshal(fixture.get(t, path+"/"+item.ID, ingress, 200, "", credential), &exact))
			require.Equal(t, item.ID, exact.ID)
			require.Equal(t, item.Audience, exact.Audience)
			file := "/" + item.ID + "/artifacts/note.txt"
			require.Equal(t, sample.text, string(fixture.get(t, fixture.jobPath+"/comments"+file, "", 200, "")))
			require.Equal(t, sample.text, string(fixture.get(t, path+file, ingress, 200, "", credential)))
		}
	}
	for _, badPath := range []string{
		strings.Replace(path, "/"+fixture.key.TenantId+"/jobs/", "/wrong-tenant/jobs/", 1),
		strings.Replace(path, "/jobs/"+fixture.key.JobId+"/", "/jobs/wrong-job/", 1),
		fixture.jobPath + "/leases/wrong-lease/comments",
	} {
		fixture.get(t, badPath, "", 409, "execution_lease_lost", owner)
		fixture.get(t, badPath, "isolated", 401, "invalid_delegation_credential", full)
	}
	endLease()
	fixture.get(t, path, "", 409, "execution_lease_lost", owner)
	fixture.get(t, path, "isolated", 409, "execution_lease_lost", full)
	fixture.get(t, fixture.jobPath+"/comments", "", 200, "")
}
