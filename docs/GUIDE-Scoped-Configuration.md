# Scoped configuration

## Cell overrides

Cell configuration is for ordinary, non-secret JSON data. It is keyed by the
immutable tenant/project ID and cell ID, not by name or alias. It is not a source
of permissions or delegation. The owning execution can see the effective data;
do not put credentials or other secrets here.

`GetTenantConfiguration` remains tenant-only. The existing
`ExecutionLease.GetConfiguration` and its owning-lease HTTP route return the
merged view by default. Existing clients use the same API, with no opt-in or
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
JobDB reads the configured tenant store without holding scheduler locks or a
scheduler transaction, then rechecks the exact owning lease before returning
the merged snapshot. A lease lost during storage I/O receives no values.

Use `CellConfigurationAdmin` for the local snapshot, set, and remove. HTTP
offers the corresponding `/v1/projects/{projectId}/cells/{cellId}/configuration`
routes (including `/set` and `/remove`), with equivalent `/v1/tenants` paths.
The owning-lease read keeps `/jobs/{jobId}/leases/{leaseId}/configuration` on
both route families and uses the same request and response format. Use one
strong `If-Match` made from the current local snapshot ETag on each write. A
missing condition returns 428 and a stale condition returns 412. To store JSON
null, send an explicit `"value": null`; omission is rejected.

### Deployment authorization

Trusted deployment middleware, or trusted direct embedding code, installs
`WithTenantConfigurationPolicy` after verifying the caller and the existing
tenant-config action on the exact immutable tenant/project. It maps read to
cell snapshot read, set to cell set, and remove to cell remove within that same
tenant. Set and remove still pass project write admission. `cells.update`,
project catalog administration, a bearer token by itself, lease claims, a type
string, and request fields do not confer these actions. There is no standalone
cell-config grant or tenant-admin role. The shipped server installs no policy
binding; without verified deployment policy, cell administration is denied.

## Non-goals

This feature does not add job-scoped settings, secrets, permission-affecting
configuration, or a new chapter API. Applications own the meaning and policy of
their chapter application data; JobDB continues to store it opaquely under the
existing chapter contract. Cell settings are separate and are never inferred
from chapter data.

SQLite adds the cell configuration table when opening a pre-feature current
format database. Toy configuration remains in memory. PostgreSQL support and
live deployment policy are separate adoption steps.
