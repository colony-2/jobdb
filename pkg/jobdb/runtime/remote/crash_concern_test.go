package remote

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/celltest"
	"github.com/colony-2/jobdb/pkg/jobdb/runtime/toy"
	"github.com/stretchr/testify/require"
)

func TestClearCrashConcernHTTPValidation(t *testing.T) {
	r := toy.New(toy.WithProjects(celltest.UnrestrictedProjects{}))
	_, err := celltest.Submit(r, celltest.Context(context.Background()), jobdb.SubmitJobRequest{Job: jobdb.SubmitJob{
		TenantId: "tenant", JobID: "job", Cell: "test", CellRepo: "example.test/test", JobType: "job", Data: jobdb.NewTaskDataOrPanic(1),
	}})
	require.NoError(t, err)
	server := httptest.NewServer(celltest.Handler(NewServer(r)))
	defer server.Close()
	url := server.URL + "/v1/tenants/tenant/jobs/job/clear-crash-concern"
	for _, body := range []string{"", `{`, `[]`, `null`, `{"unexpected":true}`, `{"reason":123}`} {
		t.Run(body, func(t *testing.T) {
			resp, err := server.Client().Post(url, "application/json", strings.NewReader(body))
			require.NoError(t, err)
			defer resp.Body.Close()
			require.Equal(t, http.StatusBadRequest, resp.StatusCode)
		})
	}
	resp, err := server.Client().Post(url, "application/json", strings.NewReader(`{}`))
	require.NoError(t, err)
	defer resp.Body.Close()
	require.Equal(t, http.StatusNoContent, resp.StatusCode)
}
