# Reading job interludes

Interludes and their attachments are part of the job. A credential already
authorized to read the whole job can read both `human-only` and `inform-task`
entries. Audience describes automatic delivery: a workflow listener delivers
`inform-task` entries, but explicit reads return either audience. Startup
windows and cursors control which entries appear in a page, not permissions.

Ordinary history readers use the existing job routes and access policy. On the
lease-scoped routes, send the current `X-JobDB-Lease-Token` for the exact live
job attempt. An owner credential or delegation with unrestricted
`chapters.read` (`{"any":true}`) qualifies. An ordinal or range grant is not
whole-job authority. Legacy `comments.read` does not authorize anything; other
permissions in an existing grant retain their meaning. This gives no authority
to write, read another job, or download numbered chapter artifacts through an
ordinary artifact route.

## HTTP

Use `J = /v2/tenants/{tenantId}/jobs/{jobId}` or
`/v2/projects/{projectId}/jobs/{jobId}` with the canonical project ID, and
`L = J/leases/{leaseId}`. Escape each path segment.

| GET route | Result |
| --- | --- |
| `J/chapters` | Mixed numbered/interlude history as before |
| `J/comments`, `L/comments` | Page with `comments`, `through`, and optional `nextAfter`; accepts `after`, `through`, and `limit` |
| `L/comments/startup` | Snapshot with `through` and optional `lastResultOrdinal` |
| `L/comments/startup/comments` | Pinned page for startup; pass snapshot `through` and `lastResultOrdinal` if present, plus `after` and `limit` when needed |
| `J/comments/{id}`, `L/comments/{id}` | Exact interlude and its attachment descriptors |
| `J/comments/{id}/artifacts/{name}`, `L/comments/{id}/artifacts/{name}` | Attachment bytes |

There is no registration, refresh, revoke, or invocation header. Normal
lease and delegation deadlines still apply, and the provider validates the live
lease in its chapter view. The server does not turn denial, lease loss, missing
data, unsupported provider behavior, or transport errors into an empty page.
For writes and older numbered routes, see
[Migrate to one chapter append API](MIGRATION-CHAPTER-APPEND.md).

## Upgrading

Upgrade the Server and Client together for task delivery. The old Client
expects registration, and the old Server requires it. The updated listener
must advance past entries it does not deliver and use the current owner or
unrestricted delegated read credential without registering anything. Stopping
the listener cancels local delivery; it does not revoke job-read authority.

Providers keep their existing chapter-view interface and live-lease check. No
invocation store is needed. SQLite leaves existing invocation tables and rows
untouched and does not create the table for new installations.
