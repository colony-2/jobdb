package remote

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/celltest"
	sqliteruntime "github.com/colony-2/jobdb/pkg/jobdb/runtime/sqlite"
	"github.com/colony-2/jobdb/pkg/jobdb/runtime/toy"
	"github.com/stretchr/testify/require"
)

func TestCellSecretHTTPAuthorizationConditionsAndLeaseFreshness(t *testing.T) {
	backend := secretsSQLite(t)
	ctx := celltest.Context(context.Background())
	handler := celltest.Handler(NewConsumerServer(backend))
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		// This fixture supplies the same request-scoped decision as trusted middleware.
		if token := req.Header.Get("Authorization"); token == "Bearer fixture-edit" || token == "Bearer fixture-inventory" || token == "Bearer fixture-both" {
			caller := jobdb.WithCellSecretAdminCaller(req.Context(), "verified-user")
			req = req.WithContext(caller)
			if req.Method == http.MethodGet && token != "Bearer fixture-edit" {
				req = req.WithContext(jobdb.WithCellSecretAdministration(caller, "verified-user", "a", jobdb.CellSecretInventory))
			} else if req.Method != http.MethodGet && token != "Bearer fixture-inventory" {
				req = req.WithContext(jobdb.WithCellSecretAdministration(caller, "verified-user", "a", jobdb.CellSecretEdit))
			}
		}
		handler.ServeHTTP(w, req)
	}))
	defer server.Close()
	client, err := New(server.URL, server.Client())
	require.NoError(t, err)
	lease := secretsRemoteLease(t, client, "a")
	foreign := secretsRemoteLease(t, client, "b")
	key := jobdb.CellKey{TenantID: "a", CellID: lease.Job().CellID}
	name := "token/a%2F❄"
	require.NoError(t, backend.SetDevSecret(ctx, "a", name, "same-project-default"))
	require.NoError(t, backend.SetDevSecret(ctx, "b", name, "other-project-default"))
	collection := "/v1/projects/a/cells/" + key.CellID + "/secret-overrides"
	target := collection + "/" + cellAdminPathSegment(name)
	call := func(method, path, auth, body string, headers http.Header, expected int) string {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, method, server.URL+path, strings.NewReader(body))
		require.NoError(t, err)
		for key, values := range headers {
			req.Header[key] = values
		}
		if auth != "" {
			req.Header.Add("Authorization", auth)
		}
		res, err := server.Client().Do(req)
		require.NoError(t, err)
		defer res.Body.Close()
		raw, err := io.ReadAll(res.Body)
		require.NoError(t, err)
		require.Equal(t, expected, res.StatusCode, string(raw))
		require.Equal(t, "no-store", res.Header.Get("Cache-Control"))
		require.NotContains(t, string(raw), "VALUE-CANARY")
		return string(raw)
	}
	const inventory, edit = "Bearer fixture-inventory", "Bearer fixture-edit"
	call(http.MethodGet, collection, "", "", http.Header{"X-Subject": {"verified-user"}}, 403)
	call(http.MethodGet, collection, "Bearer other-subject", "", nil, 403)
	call(http.MethodGet, collection, edit, "", nil, 403)
	call(http.MethodPut, target, inventory, `{"value":"VALUE-CANARY"}`, nil, 403)
	call(http.MethodGet, strings.Replace(collection, "/a/", "/b/", 1), inventory, "", nil, 403)
	call(http.MethodGet, "/v1/projects/a/cells/"+foreign.Job().CellID+"/secret-overrides", inventory, "", nil, 404)
	call(http.MethodGet, "/v1/projects/a/cells/unknown/secret-overrides", inventory, "", nil, 404)
	owner := lease.(*remoteExecutionLease).LeaseToken()
	delegated, err := client.CreateDelegation(ctx, lease, jobdb.CreateDelegationRequest{})
	require.NoError(t, err)
	for _, token := range []string{owner, delegated.(*remoteExecutionLease).LeaseToken()} {
		call(http.MethodGet, collection, inventory, "", http.Header{"X-Jobdb-Lease-Token": {token}}, 403)
		call(http.MethodGet, collection, inventory, "", http.Header{"Authorization": {"bEaReR " + token}}, 403)
	}
	for _, body := range []string{`{}`, `{"value":null}`, `{"value":5}`, `{"value":"VALUE-CANARY","value":""}`, `{"Value":"VALUE-CANARY"}`, `{"value":"VALUE-CANARY","extra":true}`, `{"value":"VALUE-CANARY"}{}`} {
		call(http.MethodPut, target, edit, body, nil, 400)
	}
	call(http.MethodPut, target, edit, `{"value":"`+strings.Repeat("x", 1<<20)+`"}`, nil, 413)
	for _, headers := range []http.Header{
		{"If-Match": {`W/"abc"`}}, {"If-Match": {`*`}}, {"If-Match": {`"x"`, `"y"`}}, {"If-Match": {`"x", "y"`}}, {"If-Match": {`"x"`}, "If-None-Match": {"*"}}, {"If-None-Match": {`"x"`}},
	} {
		call(http.MethodPut, target, edit, `{"value":"VALUE-CANARY"}`, headers, 400)
	}
	call(http.MethodDelete, target, edit, "", http.Header{"If-None-Match": {"*"}}, 400)
	call(http.MethodGet, target, inventory, "", nil, 405)
	require.JSONEq(t, `{"overrides":[]}`, call(http.MethodGet, collection, inventory, "", nil, 200))
	// Exercise Go preconditions over HTTP without an inventory read before writes.
	httpClient := &http.Client{Transport: cellSecretAdminTransport{token: "Bearer fixture-both"}}
	admin, err := New(server.URL, httpClient)
	require.NoError(t, err)
	req := jobdb.SetCellSecretOverrideRequest{CellKey: key, Name: name, Value: "VALUE-CANARY", IfAbsent: true}
	first, err := admin.SetCellSecretOverride(ctx, req)
	require.NoError(t, err)
	require.Equal(t, name, first.Name)
	require.NotContains(t, call(http.MethodGet, collection, inventory, "", nil, 200), `"value"`)
	_, err = admin.SetCellSecretOverride(ctx, req)
	require.ErrorIs(t, err, jobdb.ErrCellSecretPreconditionFailed)
	req.Value, req.IfAbsent, req.ExpectedRevision = "", false, first.Revision
	second, err := admin.SetCellSecretOverride(ctx, req)
	require.NoError(t, err)
	require.NotEqual(t, first.Revision, second.Revision)
	_, err = admin.SetCellSecretOverride(ctx, req)
	require.ErrorIs(t, err, jobdb.ErrCellSecretPreconditionFailed)
	result, err := lease.ResolveSecrets(ctx, []string{name})
	require.NoError(t, err)
	require.Contains(t, result.Secrets, name)
	require.Empty(t, result.Secrets[name].Value)
	result, err = foreign.ResolveSecrets(ctx, []string{name})
	require.NoError(t, err)
	require.Equal(t, "other-project-default", result.Secrets[name].Value)
	remove := jobdb.RemoveCellSecretOverrideRequest{CellKey: key, Name: name, ExpectedRevision: first.Revision}
	require.ErrorIs(t, admin.RemoveCellSecretOverride(ctx, remove), jobdb.ErrCellSecretPreconditionFailed)
	remove.ExpectedRevision = second.Revision
	require.NoError(t, admin.RemoveCellSecretOverride(ctx, remove))
	result, err = lease.ResolveSecrets(ctx, []string{name})
	require.NoError(t, err)
	require.Equal(t, "same-project-default", result.Secrets[name].Value)
	req.ExpectedRevision = ""
	_, err = admin.SetCellSecretOverride(ctx, req)
	require.NoError(t, err)
	require.ErrorIs(t, admin.RemoveCellSecretOverride(ctx, remove), jobdb.ErrCellSecretPreconditionFailed)
	remove.ExpectedRevision = ""
	require.NoError(t, admin.RemoveCellSecretOverride(ctx, remove))
	require.NoError(t, admin.RemoveCellSecretOverride(ctx, remove))
}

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

func TestCellSecretHTTPClientRejectsRedirectAndValueResponses(t *testing.T) {
	redirected := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { t.Error("unexpected redirect") }))
	defer redirected.Close()
	for _, redirect := range []bool{true, false} {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			require.Equal(t, "Bearer AUTH-CANARY", req.Header.Get("Authorization"))
			if redirect {
				http.Redirect(w, req, redirected.URL, http.StatusTemporaryRedirect)
				return
			}
			w.Header().Set("ETag", `"revision"`)
			_ = json.NewEncoder(w).Encode(map[string]string{"projectId": "a", "cellId": "c", "name": "name", "revision": "revision", "value": "VALUE-CANARY"})
		}))
		client, err := New(server.URL, &http.Client{Transport: cellSecretAdminTransport{"Bearer AUTH-CANARY"}})
		require.NoError(t, err)
		item, err := client.SetCellSecretOverride(context.Background(), jobdb.SetCellSecretOverrideRequest{CellKey: jobdb.CellKey{TenantID: "a", CellID: "c"}, Name: "name", Value: "VALUE-CANARY"})
		require.ErrorIs(t, err, jobdb.ErrSecretResolutionFailed)
		require.Empty(t, item)
		require.NotContains(t, err.Error(), "CANARY")
		server.Close()
	}
}
