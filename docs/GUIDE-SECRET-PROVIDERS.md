# Implementing and running secret providers

Implement `jobdb.SecretProvider` to resolve secrets in process, or serve the same
implementation from a separate executable using `secretplugin.Serve`. A provider
collection calls every member and selects the first returned entry for each name.
The built-in SQLite secrets store and external plugins can be used together.

See the [complete, compilable development provider](../examples/secret-provider/main.go)
and the [implementation design](PROPOSAL-Secret-Provider-Plugins.md).

## Provider contract

```go
type SecretProvider interface {
    ResolveSecrets(context.Context, SecretResolveRequest) (SecretResolveResult, error)
}

type SecretResolveRequest struct {
    TenantID    string
    JobID       string
    Principal   *string
    AppMetadata json.RawMessage
    Names       []string
    Lease       SecretLeaseContext
}

type SecretLeaseContext struct {
    Cell               jobdb.ResolvedCell
    LeaseID            string
    WorkerID           string
    LeaseExpiresAt     time.Time
    AuthorizedNotAfter time.Time
}
```

The broker supplies verified tenant, job, principal, and lease identity. Job
application metadata comes from the stored job and can contain submitter-provided
data; it cannot extend lease authority. The provider never receives a lease token.

In protocol v1, `lease.cell` carries the verified job's stored owning-cell ID
(`cell_id`) and name (`name`). The existing `repo` field still carries the
job's stored repository unchanged. These are ownership fields from the job
snapshot, not caller hints, app metadata, or a fresh registry lookup. Registry
renames and repository edits do not change them for an existing job. There is
no protocol or handshake bump: older v1 plugins can ignore the additive cell
field, and older hosts may omit it. Do not assume that a request without a
cell ID supplies cell-specific authority.

Return only requested names you authorize. Omit denied or unknown names, return
an empty map if none apply, and preserve empty strings as valid values. Backend
failures are errors, not omissions: return `jobdb.ErrSecretsUnavailable` for
transient failures. Any error discards the entire response. Raw error messages
are removed by the SDK; log neither credentials nor backend response bodies.

Calls can be concurrent. Honor the supplied context throughout backend work,
return an owned snapshot, and do not mutate results after returning. The SDK
passes deadlines/cancellation over gRPC and limits concurrent backend calls.

## Mint credentials bounded by the lease

`LeaseExpiresAt` describes the current backend lease. `AuthorizedNotAfter`
also accounts for the presenting capability's expiry and is the upper bound
for credential issuance. After renewal, an older handle/token can still have an
earlier `AuthorizedNotAfter`. Use the renewed handle for renewed authority.

A dynamic provider should:

1. Authorize the requested name for the tenant, job, principal, and intended use.
2. Reject issuance if the verified lease identity or authority deadline is absent.
3. Ask the issuer for an expiry no later than `AuthorizedNotAfter`, allowing for
   clock precision, skew, and any expiration leeway used by the credential verifier.
4. Check the actual expiry returned by the issuer, then return:

```go
jobdb.SecretValue{
    Value: credential,
    ExpiresAt: &actualExpiry,
    LeaseBound: true,
}
```

**The credential itself must enforce that expiry.** Changing `ExpiresAt` in the
response cannot shorten a signed token or revoke an external password. The
broker rejects incorrect metadata, but cannot inspect arbitrary credential
formats. The [example](../examples/secret-provider/main.go) signs a JWT whose
`exp` equals the returned expiry, and its test checks that verification fails
after the presenting capability's deadline.

`ctx.Deadline()` limits how long resolution may take; it is not the lifetime of
the credential. A provider cache must retain authorization and lifetime checks
for the current request. Do not reuse a token across tenants or lease attempts
merely because the secret name matches. Expiry does not provide immediate
revocation of credentials already delivered when a job is canceled early.

Static values can retain `LeaseBound: false`, with optional `ExpiresAt`. This is
how SQLite development passwords coexist with short-lived external tokens.
All contributions, including lower-priority values, are validated. The broker
rechecks the live lease after provider work, so a revoked lease cannot receive
a late successful response.

## Turn a Go provider into a plugin

The executable initializes its own backend and calls:

```go
import secretplugin "github.com/colony-2/jobdb/pkg/jobdb/secrets/plugin"

func main() {
    provider := initializeProvider() // Your implementation of jobdb.SecretProvider.
    secretplugin.Serve(provider)
}
```

The SDK implements protobuf conversion, safe error encoding, gRPC admission,
and the HashiCorp handshake. Initialize before `Serve`, and write startup
diagnostics to stderr: stdout is reserved for the handshake until `Serve` takes
over. The JobDB CLI forwards provider stdout/stderr to its server log, tagged
with the provider ID and stream. Providers should not print credentials.
Provider-specific configuration belongs in files or explicitly passed environment
variables. Do not pass credentials as command-line arguments.

The transport uses local subprocesses, gRPC, automatic mutual TLS, and application
protocol version 1. The [protobuf contract](../proto/jobdb/secrets/plugin/v1/provider.proto)
is separate from job history. A plugin is trusted executable code, not a sandbox.
For non-Go implementations, the protobuf service alone is insufficient: they
must also implement the go-plugin handshake and control/health protocol.

Cell context is available through `req.Lease.Cell`: `CellID` is the stable cell
ID, `Cell` is its name, and `CellRepo` is its repository locator. These values
come from the job's stored cell context through the broker, not from application
metadata. Use the tenant ID and cell ID together for cell-specific authorization;
the name and repository are job context, not a fresh lookup of mutable cell
properties.

The cell message is an additive extension to protocol version 1. Existing plugin
binaries continue to work and ignore the new field. Rebuild with the updated SDK
to receive it; the `SecretProvider` method signature is unchanged. Older hosts
omit cell context, which decodes to an empty `ResolvedCell`. Providers that require
cell-specific authorization should deny requests without a cell ID.

## Development: local SQLite plus the example plugin

Build the example from the JobDB repository:

```sh
mkdir -p bin .dev-secrets
go build -o "$PWD/bin/jobdb-example-secret-provider" ./examples/secret-provider
openssl rand 32 > .dev-secrets/signing.key
chmod 600 .dev-secrets/signing.key
```

Create `.dev-secrets/issuer.json`:

```json
{
  "tenant": "dev",
  "audience": "my-development-service",
  "signing_key_file": "signing.key"
}
```

This example authorizes `dev_token` for live jobs in the configured tenant and
issues an HS256 JWT. The consuming development service must verify its signature,
issuer, audience, expiry, and appropriate job/tenant identity. Adapt the policy
and issuer for your production backend.

Create `.dev-secrets/providers.json`, replacing `/absolute/path/to/jobdb` with
your checkout path:

```json
{
  "version": 1,
  "max_parallel": 4,
  "development_admin_provider": "local",
  "log_selections": true,
  "providers": [
    {
      "id": "local",
      "type": "sqlite",
      "path": "../jobdb.db.secrets.db"
    },
    {
      "id": "issuer",
      "type": "plugin",
      "command": "/absolute/path/to/jobdb/bin/jobdb-example-secret-provider",
      "args": ["--config", "/absolute/path/to/jobdb/.dev-secrets/issuer.json"]
    }
  ]
}
```

Run the server and manage local values using the normal commands:

```sh
jobdb sqlite --db ./jobdb.db --secret-providers-file .dev-secrets/providers.json
# In another terminal:
jobdb secrets set database_password --tenant dev --value-file ./password.txt
```

Jobs can resolve `database_password` and `dev_token` in one request. Setting a
local `dev_token` overrides the plugin's entry because `local` comes first.
Removing it exposes the external entry on the next fresh/uncached resolution.
The CLI's `set/remove` operations target only `local`; writes never reach plugins.

Configuration rules:

- `version` must be 1. Member IDs must be unique, 1–128 characters, start with an
  ASCII letter or digit, and otherwise contain letters, digits, `_`, `-`, or `.`.
- `sqlite.path` is relative to the provider file's directory; `:memory:` is supported.
  Pointing at the normal `.secrets.db` path reuses existing development secrets.
- `plugin.command` must be absolute. `args` are passed directly, without a shell;
  argument paths are not rewritten, so use absolute configuration paths.
- Optional `pass_env` lists host environment names to pass. Other host variables
  are not inherited; plugin protocol variables cannot be overridden this way.
- Optional `sha256` pins the expected executable digest as 64 hex characters.
- `development_admin_provider`, when supplied, must name a SQLite member.
  Without it, configured SQLite runtimes retain disabled admin responses (503),
  and toy has no admin routes (404). Without a provider file, existing defaults
  and SQLite development administration are unchanged.
- `log_selections` emits job, tenant, secret name, and selected provider ID only.
  It defaults to false. Provider selection does not imply a later broker check
  accepted the result; these are selection diagnostics, not delivery receipts.

An explicit provider file selects exactly its members. There is no automatic
SQLite fallback, and a failed plugin is never treated as an empty response.

### Startup and provider diagnostics

The CLI reports each provider as it starts and becomes ready, including its ID,
type, priority (1 wins first), and whether it handles development administration.
The collection summary reports `development_admin_provider=none` when set/remove
is disabled. Without a provider file, SQLite reports its automatic development
provider; toy reports that no providers are configured.

Plugin stdout and stderr appear as `secret provider output` log entries with
`provider`, `stream`, and `output` fields. Startup stderr is included even if the
plugin fails to start. Startup failures also include the transport diagnostic
in the server log. These diagnostics are always enabled by the CLI, independently
of `log_selections`, and continue after automatic plugin restarts. Output may be
split into chunks; partial lines are emitted immediately once received.

These are operator logs, not job history or secret-resolution responses. Returned
errors remain sanitized, and JobDB does not log secret response values or plugin
arguments/environment. A plugin's own diagnostic text is forwarded as written.

## SQLite cell secret overrides

A fresh authorized lease read checks the job's immutable project and owning-cell
IDs for an explicit override. A present empty value wins. Removing an override
reveals the same project's default on the next fresh read, with no restart or
cache invalidation. If neither exists, the selected SQLite provider omits the
name and the rest of the provider collection can supply it as before. Reads
without a cell ID check defaults only. These changes do not alter workflow
attempt caching, lease checks, or the collection's failure behavior.

The built-in SQLite sidecar supports overrides without a config change. If using
a provider file, set `"cell_secret_admin_provider": "local"` only when `local`
is the **first** configured member and is of type `sqlite`. This enables override
reads and binds administration to that same store without reordering providers.
Invalid opt-ins fail startup. Without the setting, configured collections stay
defaults-only; toy cannot opt in. `development_admin_provider` is independent
and continues to govern only the legacy project-default development routes.
The override table is added without rewriting existing defaults. The sidecar is
plaintext: protect the file, its directory, and backups as you would any secret
store.

### Authorization and clients

Neither the bundled SQLite server nor its development listener grants access by
itself. After authenticating the caller, trusted middleware or embedding code
records the verified subject with `jobdb.WithCellSecretAdminCaller`. Separately,
it uses `jobdb.WithCellSecretAdministration` to record a positive decision for
that subject, the exact project ID, and the `inventory` or `edit` operation.
JobDB requires both context entries and matches the subject exactly before
checking project and cell state. On denial or evaluator failure, do not attach
a decision. Never populate either entry from a client assertion, job lease,
or cell registry or configuration permission. Retired cells can be managed by
their retained IDs; an override never transfers to a different ID. Publishing
or upgrading JobDB does not configure this deployment authorization.

```sh
jobdb secrets list --project PROJECT_ID --cell-id CELL_ID --url https://jobdb.example
jobdb secrets set TOKEN --project PROJECT_ID --cell-id CELL_ID --url https://jobdb.example --value-file ./token --if-absent
jobdb secrets remove TOKEN --project PROJECT_ID --cell-id CELL_ID --url https://jobdb.example --if-match REVISION
```

The CLI forwards `JOBDB_BEARER_TOKEN` to the configured endpoint. A deployment
must verify the credential; the CLI cannot grant authority. Use a UTF-8 value
file or `--value-file -` for stdin, including zero bytes. Set accepts either
`--if-absent` or `--if-match`, and remove accepts `--if-match`; omitting them is
unconditional. Without `--cell-id`, the legacy development CLI and routes are
unchanged.

The [HTTP contract](../openapi/jobdb-runtime.yaml) lists metadata under
`GET /v1/projects/{projectId}/cells/{cellId}/secret-overrides`. `PUT` and `DELETE`
address a name as one encoded path segment. Use `If-None-Match: *` to create only
if absent, or a single strong `If-Match` (quote the opaque revision) to replace or
remove only that revision. A stale precondition returns `412` without changing
the row. The successful `PUT` returns the committed metadata and strong `ETag`.
Inventory includes only explicit names, scope and revisions; there is no API to
read stored values for administration. The HTTP routes always return `no-store`.
The protected `PUT` bounds body reads by the request deadline and returns
`408` if it expires. Middleware that wraps the HTTP response writer must expose
`SetReadDeadline` or `Unwrap`; otherwise the protected write is rejected with
`503` before JobDB reads the body.

Go clients can use the optional `jobdb.CellSecretAdmin` on an embedded SQLite
runtime or `remote.Runtime`. `IfAbsent` and `ExpectedRevision` are optional;
pass raw, unquoted revisions. A stale precondition is
`jobdb.ErrCellSecretPreconditionFailed`. Go embedders of a configured collection
can use `sqlite.NewCellSecretBinding` with `Config.CellSecretBinding` or
`WithCellSecretBinding` instead of injecting a plain `SecretProvider`.

## Embed a collection in another host

Use `secretplugin.Start(ctx, ProcessConfig{Command: absolutePath, Args: args})`
to obtain a `*secretplugin.Process` implementing `SecretProvider`. The context
bounds startup only. Keep the process handle and close it on every exit path.
Set `ProcessConfig.Logger` to a `*slog.Logger` to receive subprocess output and
startup diagnostics in an embedded host; nil keeps those diagnostics disabled.
Use a logger with provider ID attributes to distinguish multiple plugins.

```go
collection, err := secretproviders.New([]secretproviders.Member{
    {ID: "local", Provider: localSQLiteStore},
    {ID: "external", Provider: pluginProcess},
}, secretproviders.Options{MaxParallel: 4})
if err != nil { return err }

runtime, err := sqlite.NewFromConfig(ctx, sqlite.Config{
    DBPath: "jobs.db", SecretProvider: collection,
})
```

The same collection works with `toy.WithSecretProvider` and
`runtimecore.Config.SecretProvider`. Runtimes and collections do not close
injected providers. Drain requests, close your runtime, then close the stores
and plugin handles you opened. `Process.Close()` is idempotent, cancels active
calls, and prevents restart.

All members are called, even if an earlier provider supplies every name. Results
are merged by configured order, not completion order; an empty value counts as
present. An omission grants nothing but cannot veto another provider's grant.
Any error or invalid response discards all values, including errors from shadowed
providers. Successful lookup therefore requires all members to be available.

Each selected entry carries `SecretValue.ProviderID`, assigned by the collection.
Value, version, expiry, lease binding, and source stay together. Existing workflow
caches preserve the source with the value; `ResolveSecretsFresh` refreshes both.
See [lease-bound secrets and fresh reads](GUIDE-LEASE-BOUND-SECRETS.md).
There are no new secret chapters and offline replay still rejects secret reads.

## Limits and failure handling

Defaults are a 10-second lookup timeout, 64 KiB name-list request limit, 1 MiB
JSON result limit, 8 MiB protobuf message limit (including metadata), 10-second
process startup timeout, and 32 concurrent calls per process. Collection
parallelism defaults to 4 and also limits active member calls across its requests.
Queueing consumes the caller's deadline. Both SDK sides independently enforce
their limits; increase both `ProcessConfig` and `ServeOptions` when needed.

A crashed child makes active calls fail with a safe error. Later lookups restart
it through a serialized path with backoff from 250 ms to 30 seconds on repeated
startup failures. The SDK does not retry the failed resolution: providers may
issue credentials or write audits. Configuration is fixed for the process
handle's lifetime; hot reload and reattachment are not supported.

## Development checks

Run provider, CLI, example, and integration coverage:

```sh
go test ./pkg/jobdb/secrets/... ./pkg/jobdb/cli ./examples/secret-provider
go test -race ./pkg/jobdb/secrets/... ./pkg/jobdb/cli ./examples/secret-provider
go test -tags=integration ./...
```

The subprocess suite covers actual handshakes, deadline propagation, crashes,
restart, safe failures, mixed-provider lookup over SQLite/toy and HTTP/embedded
transports, old capabilities after renewal, and workflow cache refreshes. The
CLI suite checks local administration and cleanup on startup/listener failure.

To regenerate the plugin wire code with the tested tool versions:

```sh
# buf.gen.yaml invokes pinned Go and gRPC code generators through go run.
go run github.com/bufbuild/buf/cmd/buf@v1.66.0 generate --path proto/jobdb/secrets/plugin/v1
go generate ./pkg/jobdb/internal/runtimeapi
```
