package remote

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/celltest"
	sqliteruntime "github.com/colony-2/jobdb/pkg/jobdb/runtime/sqlite"
	"github.com/colony-2/jobdb/pkg/jobdb/runtime/toy"
	"github.com/stretchr/testify/require"
)

type cellSecretAdminTransport struct{ token string }

func (transport cellSecretAdminTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	copy := req.Clone(req.Context())
	copy.Header.Set("Authorization", transport.token)
	return http.DefaultTransport.RoundTrip(copy)
}

type unreadCellSecretBody struct{ t *testing.T }

func (body unreadCellSecretBody) Read([]byte) (int, error) {
	body.t.Fatal("unauthorized body read")
	return 0, io.EOF
}
func (body unreadCellSecretBody) Close() error { return nil }

func TestCellSecretHTTPStockListenerDeniesBeforeBody(t *testing.T) {
	ctx := celltest.Context(context.Background())
	ctx = jobdb.WithProjectAdministration(ctx, func(context.Context) error { return nil })
	backend := secretsSQLite(t)
	for _, handler := range []http.Handler{NewServer(backend), NewDevelopmentServer(backend), NewConsumerServer(backend)} {
		req := httptest.NewRequest(http.MethodPut, "/v1/projects/a/cells/unknown/secret-overrides/name", unreadCellSecretBody{t}).WithContext(ctx)
		req.Header.Set("Authorization", "Bearer fixture-unverified")
		req.Header.Set("X-JobDB-Secret-Admin", "true")
		res := httptest.NewRecorder()
		handler.ServeHTTP(res, req)
		require.Equal(t, 403, res.Code)
		require.Equal(t, "no-store", res.Header().Get("Cache-Control"))
	}
	req := httptest.NewRequest(http.MethodGet, "/v1/projects/a/cells/unknown/secret-overrides", nil)
	caller := jobdb.WithCellSecretAdminCaller(ctx, "user")
	req = req.WithContext(jobdb.WithCellSecretAdministration(caller, "user", "a", jobdb.CellSecretInventory))
	res := httptest.NewRecorder()
	NewConsumerServer(toy.New()).ServeHTTP(res, req)
	require.Equal(t, 501, res.Code)
}

func TestCellSecretHTTPPermitRequiresMatchingVerifiedCaller(t *testing.T) {
	backend := secretsSQLite(t)
	handler := NewConsumerServer(backend)
	const collection = "/v1/projects/a/cells/unknown/secret-overrides"
	for _, identity := range []struct{ name, subject string }{
		{name: "missing"},
		{name: "mismatched", subject: "another-verified-user"},
	} {
		t.Run(identity.name, func(test *testing.T) {
			for _, operation := range []struct {
				method, path string
				permit       jobdb.CellSecretAdminOperation
			}{
				{http.MethodGet, collection, jobdb.CellSecretInventory},
				{http.MethodPut, collection + "/token", jobdb.CellSecretEdit},
				{http.MethodDelete, collection + "/token", jobdb.CellSecretEdit},
			} {
				ctx := jobdb.WithCellSecretAdministration(context.Background(), "verified-user", "a", operation.permit)
				if identity.subject != "" {
					ctx = jobdb.WithCellSecretAdminCaller(ctx, identity.subject)
				}
				request := httptest.NewRequest(operation.method, operation.path, unreadCellSecretBody{test}).WithContext(ctx)
				request.Header.Set("X-Subject", "verified-user")
				response := httptest.NewRecorder()
				handler.ServeHTTP(response, request)
				require.Equal(test, http.StatusForbidden, response.Code, operation.method)
				require.Equal(test, "no-store", response.Header().Get("Cache-Control"))
			}
		})
	}
}

func TestCellSecretHTTPPutStalledBodyDeadline(t *testing.T) {
	for _, limits := range []struct {
		name                         string
		lookupTimeout, parentTimeout time.Duration
	}{
		{name: "route limit", lookupTimeout: 150 * time.Millisecond},
		{name: "earlier parent deadline", lookupTimeout: 30 * time.Second, parentTimeout: 150 * time.Millisecond},
	} {
		t.Run(limits.name, func(test *testing.T) {
			ctx := celltest.Context(context.Background())
			backend, err := sqliteruntime.NewFromConfig(ctx, sqliteruntime.Config{
				DSN: ":memory:", Projects: celltest.UnrestrictedProjects{},
				SecretLimits: jobdb.SecretLimits{LookupTimeout: limits.lookupTimeout},
			})
			require.NoError(test, err)
			test.Cleanup(func() { require.NoError(test, backend.Close(ctx)) })
			cell, err := backend.CreateCell(ctx, jobdb.CreateCellRequest{TenantID: "a", Name: "owning", Repo: "example.test/owning"})
			require.NoError(test, err)
			handler := NewConsumerServer(backend)
			server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
				requestCtx := jobdb.WithCellSecretAdminCaller(request.Context(), "verified-user")
				requestCtx = jobdb.WithCellSecretAdministration(requestCtx, "verified-user", "a", jobdb.CellSecretEdit)
				if limits.parentTimeout != 0 {
					bounded, cancel := context.WithTimeout(requestCtx, limits.parentTimeout)
					defer cancel()
					requestCtx = bounded
				}
				handler.ServeHTTP(writer, request.WithContext(requestCtx))
			}))
			defer server.Close()
			connection, err := net.DialTimeout("tcp", server.Listener.Addr().String(), 5*time.Second)
			require.NoError(test, err)
			defer connection.Close()
			require.NoError(test, connection.SetDeadline(time.Now().Add(5*time.Second)))

			const body = `{"value":"STALLED-BODY-CANARY"}`
			target := "/v1/projects/a/cells/" + cell.ID + "/secret-overrides/token"
			_, err = fmt.Fprintf(connection, "PUT %s HTTP/1.1\r\nHost: %s\r\nContent-Type: application/json\r\nContent-Length: %d\r\n\r\n%s", target, server.Listener.Addr(), len(body)+1, body)
			require.NoError(test, err)
			response, err := http.ReadResponse(bufio.NewReader(connection), nil)
			require.NoError(test, err, "the server should respond without the final body byte")
			defer response.Body.Close()
			raw, err := io.ReadAll(response.Body)
			require.NoError(test, err)
			require.Equal(test, http.StatusRequestTimeout, response.StatusCode)
			require.Equal(test, "no-store", response.Header.Get("Cache-Control"))
			require.NotContains(test, string(raw), "STALLED-BODY-CANARY")
			inventory := jobdb.WithCellSecretAdminCaller(ctx, "verified-user")
			inventory = jobdb.WithCellSecretAdministration(inventory, "verified-user", "a", jobdb.CellSecretInventory)
			items, err := backend.ListCellSecretOverrides(inventory, jobdb.CellKey{TenantID: "a", CellID: cell.ID})
			require.NoError(test, err)
			require.Empty(test, items)
		})
	}
}

func TestCellSecretHTTPPutRequiresReadDeadlineSupport(t *testing.T) {
	backend := secretsSQLite(t)
	ctx := jobdb.WithCellSecretAdminCaller(context.Background(), "verified-user")
	ctx = jobdb.WithCellSecretAdministration(ctx, "verified-user", "a", jobdb.CellSecretEdit)
	request := httptest.NewRequest(http.MethodPut, "/v1/projects/a/cells/unknown/secret-overrides/token", unreadCellSecretBody{t}).WithContext(ctx)
	response := httptest.NewRecorder()
	NewConsumerServer(backend).ServeHTTP(response, request)
	require.Equal(t, http.StatusServiceUnavailable, response.Code)
	require.Equal(t, "no-store", response.Header().Get("Cache-Control"))
}
