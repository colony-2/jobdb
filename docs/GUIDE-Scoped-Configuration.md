# Scoped configuration

## Cell overrides

Cell configuration is for ordinary, non-secret JSON data. It is keyed by the
immutable tenant/project ID and cell ID, not by name or alias. It is not a source
of permissions or delegation. The owning execution can see the effective data;
do not put credentials or other secrets here.

`GetTenantConfiguration` remains tenant-only. The existing
`ExecutionLease.GetConfiguration` and its owning-lease HTTP route return the
merged view when the runtime has a local-layer store. Existing clients use the same API, with no opt-in or
additional grant for a live owning lease. The caller cannot choose a cell: JobDB
uses the retained job's immutable owning cell ID, including on a task route or after a rename.
Delegations do not have this capability. A job without a retained cell ID has
only the tenant layer.

The cell value wins when its key is present, even for `false`, `0`, `""`, `[]`,
`{}`, or `null`. Removing the local override reveals the **current** tenant
value or leaves the key absent. Without overrides, the tenant revision is
returned. With overrides, the revision and HTTP ETag represent both layers;
the effective revision is not a local write condition. JobDB reads are fresh,
uncached, and bounded by the lease and the runtime's configuration limits.
JobDB reads both layers without holding scheduler locks or a scheduler
transaction, then rechecks the exact owning lease before returning
the merged snapshot. A lease lost during storage I/O receives no values.

Use `CellConfigurationAdmin` for the local snapshot, set, and remove. HTTP
offers the corresponding `/v1/projects/{projectId}/cells/{cellId}/configuration`
routes (including `/set` and `/remove`), with equivalent `/v1/tenants` paths.
The owning-lease read keeps `/jobs/{jobId}/leases/{leaseId}/configuration` on
both route families and uses the same request and response format. Use one
strong `If-Match` made from the current local snapshot ETag on each write. A
missing condition returns 428 and a stale condition returns 412. To store JSON
null, send an explicit `"value": null`; omission is rejected.

### Listing with the CLI

```sh
jobdb config list --project demo
jobdb config list --project demo --cell build
jobdb config list --project demo --cell build --cell-only
```

Use the immutable project ID (`--tenant/-t` is an alias). These commands print
a JSON object of keys and typed values to stdout, not a revision or ETag. The
first lists tenant defaults, the second returns the effective configuration,
and the third lists only explicit cell values. An empty view prints `{}`.
`--cell-only` requires `--cell`. Keep credentials in secrets, not configuration.

Named reads resolve case-sensitive names and retained aliases in the selected
project, including retired cells. The CLI makes one read of
`/v1/projects/{projectId}/cells/by-name/{cellName}/configuration` (add
`?view=local` for explicit settings); the equivalent `/v1/tenants` route is also
available. SQLite and toy capture one backend read view and use the owning
lease's merge rule, not its credentials. A missing cell, denied request, or
unsupported server yields an error and no output, with no fallback or partial
values. Tenant listing uses the deployment's existing tenant read controls.

### Deployment authorization

Trusted deployment middleware, or trusted direct embedding code, installs
`WithTenantConfigurationPolicy` after verifying the caller and the existing
tenant-config action on the exact immutable tenant/project. It maps read to
cell snapshot read, set to cell set, and remove to cell remove within that same
tenant. Set and remove still pass project write admission. `cells.update`,
project catalog administration, a bearer token by itself, lease claims, a type
string, and request fields do not confer these actions. There is no standalone
cell-config grant or tenant-admin role. Both named views use the same verified
tenant configuration read policy as the local read by ID and do not require
`cells.list`. The shipped server installs no policy binding; without verified
deployment policy, named reads and cell administration are denied.

## Wiring an external runtime adapter

Keep `runtimecore.Config.Configurations` set to the tenant store. To supply
local overrides, also set `Config.CellConfigurations` to an implementation of
`runtimecore.CellConfigurationReader`. Its `ReadCellConfiguration(ctx, key)`
method reads **only** the local snapshot for the supplied `jobdb.CellKey`.
Do not use cell names or guess the tenant from the lease or route. Core passes
the validated job's tenant and retained cell ID, authorizes both job and task
leases, and owns the merge and effective revision.

Honor the provided context and return a caller-owned map and JSON values.
Return a successful snapshot with nil or empty `Values` for no overrides. A
nonempty snapshot must contain valid JSON values and a revision accepted by
`configuration.ValidateRevision` that changes when the layer changes. Report
backend failures as errors, not empty snapshots. Core sanitizes those errors;
it does not return tenant data on a failed local read.

Both reads share the earliest caller deadline, configuration read timeout,
and issued and validated lease expiries. Core enforces the existing limits on
the merged snapshot and rejects results returned after lease loss or deadline.
The two stores are read independently; this is not a cross-store transaction.
Leaving the optional field unset preserves tenant-only behavior. Use keyed
`runtimecore.Config` literals; unkeyed literals need updating for the new field.

## Non-goals

This feature does not add job-scoped settings, secrets, permission-affecting
configuration, or a new chapter API. Applications own the meaning and policy of
their chapter application data; JobDB continues to store it opaquely under the
existing chapter contract. Cell settings are separate and are never inferred
from chapter data.

SQLite adds the cell configuration table when opening a pre-feature current
format database. Toy configuration remains in memory. PostgreSQL support and
live deployment policy are separate adoption steps.
