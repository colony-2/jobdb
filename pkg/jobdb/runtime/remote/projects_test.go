package remote

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/celltest"
	"github.com/colony-2/jobdb/pkg/jobdb/projectcatalog"
	"github.com/colony-2/jobdb/pkg/jobdb/runtime/toy"
	"github.com/stretchr/testify/require"
)

func projectTestCatalog(t *testing.T) *projectcatalog.Service {
	t.Helper()
	c := &projectcatalog.Service{Store: &projectcatalog.MemoryStore{}, CanDelete: func(context.Context, string) error { return nil }}
	require.NoError(t, c.Install(projectTestAdmin(context.Background()), projectcatalog.Installation{Manifest: projectcatalog.InstallationDigest([]byte("isolated no external participants"))}))
	return c
}
func projectTestAdmin(ctx context.Context) context.Context {
	return jobdb.WithProjectAdministration(celltest.Context(ctx), func(context.Context) error { return nil })
}
func projectTestServer(t *testing.T, c *projectcatalog.Service) *httptest.Server {
	t.Helper()
	h := NewServer(toy.New(toy.WithProjects(c)))
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h.ServeHTTP(w, r.WithContext(projectTestAdmin(r.Context())))
	}))
	t.Cleanup(s.Close)
	return s
}

type projectTestTransport func(*http.Request) (*http.Response, error)

func (f projectTestTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestProjectUnknownScopePreservesProtectedDenial(t *testing.T) {
	c := projectTestCatalog(t)
	// No cell authority: the retained permission check must win over catalog lookup.
	s := httptest.NewServer(NewServer(toy.New(toy.WithProjects(c))))
	defer s.Close()
	req, e := http.NewRequest(http.MethodPost, s.URL+"/v1/projects/unknown/cells", strings.NewReader(`{"name":"test","repo":"example.test/test"}`))
	require.NoError(t, e)
	req.Header.Set("Content-Type", "application/json")
	res, e := s.Client().Do(req)
	require.NoError(t, e)
	defer res.Body.Close()
	require.Equal(t, http.StatusForbidden, res.StatusCode)
}
