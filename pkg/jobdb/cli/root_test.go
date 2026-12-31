package cli

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"github.com/colony-2/jobdb/pkg/jobdb/celltest"
)

func TestRootCommandDefaultsToSQLite(t *testing.T) {
	origServeHTTP := serveHTTPFunc
	defer func() {
		serveHTTPFunc = origServeHTTP
	}()

	called := 0
	var gotListenAddr string
	serveHTTPFunc = func(ctx context.Context, listenAddr string, handler http.Handler, cleanup func(context.Context) error) error {
		called++
		gotListenAddr = listenAddr
		recorder := httptest.NewRecorder()
		handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodPost, "/dev/v1/tenants/tenant/secrets/set", strings.NewReader(`{"name":"token","value":"local-value"}`)))
		if recorder.Code != http.StatusServiceUnavailable {
			t.Fatalf("default SQLite secret administration status = %d: %s", recorder.Code, recorder.Body.String())
		}
		if cleanup != nil {
			if err := cleanup(ctx); err != nil {
				t.Fatalf("cleanup returned error: %v", err)
			}
		}
		return nil
	}

	cmd := NewServerRootCmd("jobdb-server")
	cmd.SetArgs([]string{
		"--listen", "127.0.0.1:9999",
		"--db", filepath.Join(t.TempDir(), "jobdb.db"),
	})
	cmd.SetOut(io.Discard)
	cmd.SetErr(io.Discard)

	if err := cmd.ExecuteContext(context.Background()); err != nil {
		t.Fatalf("ExecuteContext returned error: %v", err)
	}
	if called != 1 {
		t.Fatalf("serveHTTPFunc called %d times, want 1", called)
	}
	if gotListenAddr != "127.0.0.1:9999" {
		t.Fatalf("listen address = %q, want custom root flag value", gotListenAddr)
	}
}

func TestRootCommandOnlyIncludesBaseBackends(t *testing.T) {
	cmd := NewServerRootCmd("jobdb-server")
	for _, name := range []string{"sqlite", "toy", "healthcheck", "project"} {
		if found, _, err := cmd.Find([]string{name}); err != nil || found == cmd || found.Name() != name {
			t.Fatalf("missing base command %q: %v", name, err)
		}
	}
	for _, name := range []string{"direct", "serve", "cell", "jobs", "config", "secrets", "dependency-waits"} {
		for _, child := range cmd.Commands() {
			if child.Name() == name {
				t.Fatalf("base CLI includes %q", name)
			}
		}
	}
}

func TestSQLiteConfigFromFlagsUsesBlobStoreURI(t *testing.T) {
	cfg := sqliteConfigFromFlags("jobdb.db", "", "local.blobs", "s3://jobdb-artifacts?region=us-east-1")

	if cfg.BlobStoreURI != "s3://jobdb-artifacts?region=us-east-1" {
		t.Fatalf("BlobStoreURI = %q, want configured URL", cfg.BlobStoreURI)
	}
	if cfg.BlobDir != "local.blobs" {
		t.Fatalf("BlobDir = %q, want legacy flag preserved", cfg.BlobDir)
	}
}

func TestWithHealthCheck(t *testing.T) {
	called := false
	handler := withHealthCheck(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		called = true
		w.WriteHeader(http.StatusNoContent)
	}))

	req := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, req)
	if recorder.Code != http.StatusOK {
		t.Fatalf("GET /healthz status = %d, want %d", recorder.Code, http.StatusOK)
	}
	if got, want := recorder.Body.String(), "ok\n"; got != want {
		t.Fatalf("GET /healthz body = %q, want %q", got, want)
	}
	if called {
		t.Fatal("GET /healthz reached runtime handler")
	}

	req = httptest.NewRequest(http.MethodGet, "/v1/example", nil)
	recorder = httptest.NewRecorder()
	handler.ServeHTTP(recorder, req)
	if recorder.Code != http.StatusNoContent {
		t.Fatalf("runtime request status = %d, want %d", recorder.Code, http.StatusNoContent)
	}
	if !called {
		t.Fatal("runtime request did not reach runtime handler")
	}
}

func TestLeaseEventCLIDefault(t *testing.T) {
	original := serveHTTPFunc
	defer func() { serveHTTPFunc = original }()
	for _, backend := range []string{"", "sqlite", "toy"} {
		t.Run(backend, func(t *testing.T) {
			serveHTTPFunc = func(ctx context.Context, _ string, handler http.Handler, cleanup func(context.Context) error) error {
				if cleanup != nil {
					defer cleanup(ctx)
				}
				req := httptest.NewRequest("POST", "/v1/tenants/tenant/lease-events/query", strings.NewReader(`{}`))
				req = req.WithContext(celltest.Context(req.Context()))
				w := httptest.NewRecorder()
				handler.ServeHTTP(w, req)
				if w.Code != http.StatusOK {
					t.Fatalf("event query status %d: %s", w.Code, w.Body.String())
				}
				return nil
			}
			args := []string{}
			if backend != "" {
				args = append(args, backend)
			}
			args = append(args, "--db", filepath.Join(t.TempDir(), "jobdb.db"))
			cmd := NewServerRootCmd("jobdb-server")
			cmd.SetArgs(args)
			if e := cmd.ExecuteContext(context.Background()); e != nil {
				t.Fatal(e)
			}
		})
	}
}
