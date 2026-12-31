# JobDB purpose

JobDB provides the runtime contracts and storage-backed execution services for durable jobs and tasks. It supports both embedded execution and a
standalone HTTP server, allowing workflow code to use the same runtime interface
across local and remote deployments.

## Responsibilities and interfaces

- [pkg/jobdb](pkg/jobdb/README.md) owns the backend-independent Go runtime API
  and data model: job submission and lifecycle, work leases, durable run history,
  artifacts, schedules, goals and dependencies, tenant configuration, and
  lease-scoped secret access. Its `WorkflowRuntime` and `ExecutionLease`
  interfaces connect workers, clients, and runtime implementations.
- [runtime/sqlite](pkg/jobdb/runtime/sqlite) provides durable embedded storage;
  [runtime/toy](pkg/jobdb/runtime/toy) provides in-memory execution for tests and
  experiments. [runtime/remote](pkg/jobdb/runtime/remote) implements the HTTP
  server adapter using the [runtime REST contract](openapi/jobdb-runtime.yaml).
- [runtime/core](pkg/jobdb/runtime/core) supplies shared runtime semantics and
  public backend ports for scheduler, chapter/artifact, schema, and configuration
  persistence. Backend implementations own durable state and atomic lease
  mutations behind these ports.
- [cmd/jobdb-server](cmd/jobdb-server) and [pkg/jobdb/cli](pkg/jobdb/cli) provide the standalone
  SQLite or toy runtime server, health checks, and local maintenance commands.
  [Blob storage](pkg/jobdb/blobstore) supports artifact persistence, with optional
  Go CDK provider registration for executable/server consumers.
- The repository maintains the public contracts and compatibility guidance in
  [docs/API-SURFACE.md](docs/API-SURFACE.md), runtime conformance support in
  [pkg/jobdb/runtimetest](pkg/jobdb/runtimetest), and tests for runtime and wire
  behavior.

The separate `jobdb-client` repository owns the Go worker SDK, outbound HTTP
client, and combined `jobdb` command. It imports the JobDB runtime contract;
JobDB does not depend on Client.

## Ownership boundaries

Runtime core and the public API do not choose a storage implementation.
SQLite and toy own their storage and depend on public backend-neutral ports;
the server CLI composes the selected provider. Other providers own their
installer, schema, locking, and artifact representation outside JobDB.

Consumers such as c2j compose these interfaces into their own workflows. JobDB
owns execution infrastructure and semantics; application-specific job behavior,
cell catalogs, routing policy, and build/review orchestration belong to those
consumers. Backend and deployment owners provide their storage, credentials, and
operational configuration.

Supported public interfaces are identified in the API surface reference;
internal implementation packages and generated storage encodings are not public
extension contracts. See the [README](README.md) for server operation and the
package references above for runtime and worker usage.
