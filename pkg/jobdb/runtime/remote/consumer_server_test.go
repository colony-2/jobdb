package remote

import (
	"context"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/celltest"
	"github.com/colony-2/jobdb/pkg/jobdb/internal/runtimeapi"
	"github.com/colony-2/jobdb/pkg/jobdb/runtime/toy"
	"github.com/go-chi/chi/v5"
	"github.com/stretchr/testify/require"
)

// A consumer decorator must forward the optional ports it actually supports.
// No full runtime or concrete backend is embedded, so attachment cannot leak.
type consumerServerPorts interface {
	jobdb.ConfigurationAdmin
	jobdb.JobSchemaRegistry
	jobdb.JobDeletionRuntime
	leaseOperationRuntime
	leaseRenewalRuntime
	StartOrAppendJobWithLeaseByID(context.Context, jobdb.JobKey, string, string, jobdb.StartOrAppendJobRequest) (jobdb.JobHandle, error)
	RenewExecutionLeaseByID(context.Context, jobdb.JobKey, string, string, time.Duration) (jobdb.RenewableExecutionLease, error)
	ValidateExecutionLeaseByID(context.Context, jobdb.JobKey, string, string) (jobdb.LeaseValidity, error)
	ConfigurationLimits() jobdb.ConfigurationLimits
	SecretResolutionLimits() jobdb.SecretLimits
	ResolveCellWithLeaseByID(context.Context, jobdb.JobKey, string, string, string) (jobdb.ResolvedCell, error)
	LookupCellWithLeaseByID(context.Context, jobdb.JobKey, string, string, string) (jobdb.ResolvedCell, error)
	CreateCellWithLeaseByID(context.Context, jobdb.JobKey, string, string, jobdb.CreateCellRequest) (jobdb.Cell, error)
}
type consumerServerRuntime struct {
	jobdb.ConsumerRuntime
	consumerServerPorts
}

func consumerFixture(t *testing.T, rt jobdb.ConsumerRuntime) consumerServerRuntime {
	t.Helper()
	ports, ok := rt.(consumerServerPorts)
	require.True(t, ok, "backend must supply the forwarded optional capabilities")
	r := consumerServerRuntime{rt, ports}
	_, found := reflect.TypeOf(r).MethodByName("AddGoalCandidate")
	require.False(t, found)
	return r
}
func consumerBackend(t *testing.T, kind string) jobdb.WorkflowRuntime {
	t.Helper()
	if kind == "toy" {
		return toy.New(toy.WithProjects(celltest.UnrestrictedProjects{}))
	}
	return secretsSQLite(t)
}

func TestConsumerServerRegisteredRoutes(t *testing.T) {
	legacy := chi.NewRouter()
	runtimeapi.HandlerFromMux(runtimeapi.NewStrictHandler(&proxyServer{}, nil), legacy)
	consumer := chi.NewRouter()
	runtimeapi.ConsumerHandlerFromMux(runtimeapi.NewConsumerStrictHandler(&proxyServer{}, nil), consumer)
	inventory := func(r chi.Routes) map[string]bool {
		routes := map[string]bool{}
		require.NoError(t, chi.Walk(r, func(method, route string, _ http.Handler, _ ...func(http.Handler) http.Handler) error {
			routes[method+" "+route] = true
			return nil
		}))
		return routes
	}
	oldRoutes, newRoutes := inventory(legacy), inventory(consumer)
	for route := range newRoutes {
		require.NotContains(t, route, "/goals/")
		require.NotContains(t, route, "/primary-goal")
		require.NotContains(t, route, "/job-goals")
	}
	require.True(t, newRoutes["GET /v1/tenants/{tenantId}/jobs/{jobId}/dependency-waits/{waitId}"])
	require.True(t, newRoutes["POST /v1/tenants/{tenantId}/dependency-waits/query"])
	require.Equal(t, oldRoutes, newRoutes)
	for _, typ := range []reflect.Type{reflect.TypeFor[runtimeapi.ConsumerStrictServerInterface](), reflect.TypeFor[runtimeapi.ConsumerServerInterface](), reflect.TypeFor[*proxyServer]()} {
		_, found := typ.MethodByName("AddGoalCandidate")
		require.False(t, found, typ.String())
	}
	require.Equal(t, reflect.TypeFor[runtimeapi.StrictServerInterface]().NumMethod(), reflect.TypeFor[runtimeapi.ConsumerStrictServerInterface]().NumMethod())
}

func TestConsumerServerNoAttachmentAndLegacyCompatibility(t *testing.T) {
	for _, kind := range []string{"toy", "sqlite"} {
		t.Run(kind, func(t *testing.T) {
			backend := consumerBackend(t, kind)
			a, b := goalSubmit(t, backend, "a"), goalSubmit(t, backend, "b")
			ctx := celltest.Context(context.Background())
			before, err := backend.GetJob(ctx, a.JobKey)
			require.NoError(t, err)
			opts := ServerOptions{LeaseTokenSigningKey: []byte(strings.Repeat("k", 32))}
			configured, err := NewConsumerServerWithOptions(consumerFixture(t, backend), opts)
			require.NoError(t, err)
			for _, handler := range []http.Handler{NewConsumerServer(consumerFixture(t, backend)), configured} {
				req := httptest.NewRequest(http.MethodPut, "/v1/tenants/tenant/goals/"+"retired"+"/candidates/"+b.JobKey.JobId, nil)
				recorder := httptest.NewRecorder()
				celltest.Handler(handler).ServeHTTP(recorder, req)
				require.Equal(t, http.StatusNotFound, recorder.Code)
				after, err := backend.GetJob(ctx, a.JobKey)
				require.NoError(t, err)
				require.Equal(t, before, after)
				_, err = backend.GetJob(ctx, b.JobKey)
				require.NoError(t, err)
			}
			// Both original constructors also retire attachment.
			legacy, err := NewServerWithOptions(backend, opts)
			require.NoError(t, err)
			for _, handler := range []http.Handler{NewServer(backend), legacy} {
				for _, scope := range []string{"/v1/tenants/tenant", "/v1/projects/tenant"} {
					for _, route := range []struct{ method, path string }{
						{http.MethodGet, "/goals/" + "retired"}, {http.MethodPost, "/goals/query"},
						{http.MethodPost, "/goals/" + "retired" + "/fail"}, {http.MethodPut, "/jobs/a/primary-goal"},
						{http.MethodPut, "/goals/" + "retired" + "/candidates/" + b.JobKey.JobId},
					} {
						req := httptest.NewRequest(route.method, scope+route.path, strings.NewReader(`{}`))
						recorder := httptest.NewRecorder()
						celltest.Handler(handler).ServeHTTP(recorder, req)
						require.Equal(t, http.StatusNotFound, recorder.Code, "%s %s", route.method, route.path)
					}
				}
				for _, path := range []string{"/v1/capabilities/job-goals", "/v1/capabilities/primary-goal-selection"} {
					recorder := httptest.NewRecorder()
					celltest.Handler(handler).ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, path, nil))
					require.Equal(t, http.StatusNotFound, recorder.Code, path)
				}
			}
			_, err = NewConsumerServerWithOptions(consumerFixture(t, backend), ServerOptions{})
			require.Error(t, err)
			_, err = NewConsumerServerWithOptions(struct{ jobdb.ConsumerRuntime }{backend}, opts)
			require.ErrorContains(t, err, "configuration administration")
		})
	}
}
