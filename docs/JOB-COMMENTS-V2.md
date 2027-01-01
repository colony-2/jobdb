# Active job comments (V2)

> Historical pre-cutover contract. For current read permissions and routes, see
> [Reading job interludes](GUIDE-INTERLUDE-READS.md). For current writes and Go names, see
> [Migrate to one chapter append API](MIGRATION-CHAPTER-APPEND.md).
Support is optional. In Go, test whether the runtime implements
[`jobdb.CommentsV2`](../pkg/jobdb/comments.go), and handle
`ErrCommentsUnsupported`. SQLite, toy, and HTTP exposed the capability; runtime
core required a provider guard. The historical JobDB PostgreSQL chapter store
has since been removed; see [Provider-owned storage](MIGRATION-PROVIDER-STORAGE.md).
V1 chapter, artifact and write
operations remain numbered-only. Replay and restart prefixes do not contain
interludes or their files.

## Go: post and inspect

Call `PostCommentV2` with the canonical `JobKey`, the last **numbered** ordinal
you saw (`Anchor`, including 0), an opaque `Payload`, and a fresh `RetryKey`.
Omit `Audience` to save a human-only note; choose `CommentInformTask` to expose
it to the live task projection as well. The audience is immutable. Use the
optional `ArtifactUploads` for fresh files, not references into other history.
Uploads supply exact byte sizes; the runtime computes digests. The receipt has
the stable `ID`, `Sequence`, anchor, recorded time, audience, and file manifest.

Posting needs ordinary job write authority, not a worker lease. The job can be
queued or waiting. A visible job without chapter zero returns
`ErrCommentNotReady`. A stale anchor or terminal status rejects a new write
atomically with no file references or retry key consumed. Refresh the anchor
and have the author decide whether to repost. A response lost after commit is
safe to retry with the same key, anchor, payload bytes, audience and name/size/
digest manifest, regardless of file order. The authorized exact retry returns
the same receipt even after completion. Different input with the same writer's
committed key returns `ErrCommentRetryConflict`.

`ListMixedChaptersV2` merges numbered chapters (position `0`) with interludes
(position = positive sequence), sorted by `(ordinal, position)`. Continue with
the returned `Snapshot` and `Next`, keeping the same start ordinal. A separate
`ListCommentsV2` view seeks by `After` (exclusive). Reuse `Through` (inclusive)
across pages; omit it for a fresh frontier. Neither identifiers nor offsets are
numbered ordinals or a promise of gapless filtered history. For exact reads use
`GetCommentV2`; for an attachment use `OpenCommentArtifactV2` with the canonical
job, comment ID and file name. Authorized history readers can still read both
audiences and download their files after completion. Files do not have a
separate read grant, and raw storage keys are never exposed.

The history routes follow the normal deployment authorization boundary. Hosts
can install `WithJobReadAuthorizer` for exact-job reads and
`WithCommentWriteAuthorizer` for exact-job posts. The latter returns the stable
authenticated writer identity used for retry isolation; use it on a
multi-principal ingress. Neither policy comes from a request body. Retry
receipts also honor the installed history policy. A trusted embedded runtime or
single-authority ingress can rely on its existing admission boundary instead.

## Go worker SDK: startup and live

An opted-in local task calls `TaskContext.StartCommentsV2(ctx)` as its first
action in `Run`. Skip it to avoid startup or live delivery. The returned batch
is ordered by sequence and bounded by one snapshot: `LastResultOrdinal` (`C`)
and `Through` (`H`). Only task-directed comments after the latest qualifying
task result and through `H` are included. A comment at anchor `C` sorts after
the numbered result itself, so its anchor **is** eligible. Without a result the
window starts at zero. Ordinary task outcome chapters and workflow execution
`result` records for a task-attempt identity both qualify, including setup,
recorded retryable failure, and parallel results in commit order. An attempt
interrupted without a result does not advance `C`. `join_result`, whole-job and
scope results, other job outcomes and control records do not
qualify. A replacement invocation can see the same window again; there is no
delivery ledger or callback replay.

After presenting the batch and its end, optionally call `Listen` on the
subscription. It seeks strictly after the original `H`, including when the
listener starts after startup paging. One callback runs at a time; returning
an error stops the listener. Invocation cancellation stops further dispatch.
An in-flight callback must cooperate with cancellation; the task does not wait
for it to finish. A comment post never waits for a listener. Durable history,
not callback delivery, is the record of a successful post.

Manual task lookup, page reads and downloads use the `TaskContext` methods and
remain available for older task-directed comments during the invocation. They
do not depend on startup registration. A stopped, replay, or manually created
context cannot use those methods. On the wire the task projection requires a
valid signed token for the exact job and live lease **and** an active comment
invocation binding. The remote SDK opens it on first comment use or delegation
and renews it from the worker. If that binding expires during an outage, the
still-running task can recover after the owner connection returns: the SDK
retires the old binding and registers a fresh one with the same live lease.
Retry manual calls after recovery. An already running best-effort listener
keeps its cursor after the original startup frontier; it does not rerun startup.

Other Go clients can call `OpenCommentInvocationV2(ctx, task, currentToken)`
and use the returned context and close function. The context follows replacement
bindings. For renewable leases, supply a concurrency-safe function that returns
the current owner token for the same lease; pass `nil` to use the token in `task`.
Close stops recovery and waits for shared revocation of a known binding. If
revocation fails, close waits out any remaining authority and returns the error;
the SDK does not publish a successful task result. If the initial registration
may have committed but its receipt was lost, `OpenCommentInvocationV2` waits out
its send deadline plus clock skew before returning the error, even on
cancellation. Close does the same for an unacknowledged replacement. Task return
cannot overtake either wait, and a delayed registration with that timestamp
cannot grant authority after the wait.

A delegated token requires `DelegationPermissions.ReadComments` (`comments.read`)
and retains the binding it was issued with, even through further restriction.
After replacement, issue a new delegation if comment access is still needed.
Closing the binding removes only comment authority; it does not change other
delegated permissions or authorized history reads.
Use the restricted delegation server for isolated workers; never give them
independent history credentials to implement this feature.

## HTTP

Use `J = /v2/tenants/{tenantId}/jobs/{jobId}` (equivalently
`/v2/projects/{projectId}/jobs/{jobId}` with the canonical project ID) and
`T = J/leases/{leaseId}`. Escape each segment, including names containing `/`.
All task routes take `X-JobDB-Lease-Token`; history routes reject lease
credentials rather than using them as history authority. All responses are
`Cache-Control: no-store`.

| Method and path | Request or query | Successful response |
| --- | --- | --- |
| `POST J/comments` or `POST J/chapters` | Post JSON below | `200`, committed comment and manifest |
| `GET J/chapters` | `startOrdinal`, `limit`; next page: `throughOrdinal`, `throughSequence`, `afterOrdinal`, `afterPosition` | `200`, mixed page with `snapshot`, `items`, optional `next` |
| `GET J/comments`, `GET T/comments` | `after`, `through`, `limit` | `200`, `comments`, `through`, optional `nextAfter` |
| `POST T/comments/invocation` | current owner lease token and `X-JobDB-Comment-Invocation-Sent-At-Ns` (decimal Unix nanoseconds when sent) | `200`, new `X-JobDB-Comment-Invocation` response header, no stream |
| `PATCH T/comments/invocation` | current owner lease token, `X-JobDB-Comment-Invocation`, `X-JobDB-Comment-Invocation-Sent-At-Ns` (decimal Unix nanoseconds when sent) | `200`, fresh renewal applied to the active binding |
| `DELETE T/comments/invocation` | same owner lease identity and `X-JobDB-Comment-Invocation` | `200`, binding invalidated |
| `GET T/comments/startup` | none | `200`, `through` and optional `lastResultOrdinal` |
| `GET T/comments/startup/comments` | startup `through` and optional `lastResultOrdinal`; page `after`, `limit` | `200`, task-directed page from the pinned startup window |
| `GET J/comments/{id}`, `GET T/comments/{id}` | none | `200`, exact comment and manifest |
| `GET J/comments/{id}/artifacts/{name}`, `GET T/comments/{id}/artifacts/{name}` | none | `200`, `application/octet-stream` |

Page `limit` is at most 100 (omission or zero means 100). A mixed item has
`kind`, `ordinal`, and `position`; `kind: "numbered"` has a V1 `chapter`
record, while `kind: "interlude"` has an `interlude` comment record. A comment
record has `id`, `sequence`, `anchor`, `recordedAt`, `audience`,
`payloadBase64`, and optional `artifacts` (name, digest, byte size). The
task's startup cursor is a filter, not a credential. The backend rechecks
authority on every page and exact read or download.

Owner task reads send the binding in `X-JobDB-Comment-Invocation`. Delegated
reads take the binding only from the authenticated restriction, not a header.
Owner and isolated routes may reach different server processes with the same
authoritative backend, signing key and audience. Every replica checks the
binding there without a local authorization cache. Registration, renewal and
revocation may reach different owner replicas; no process affinity or streaming
response is required. `DELETE` confirms shared revocation for all later reads.

The SDK sends a fresh authenticated `PATCH` about once per second. Neither an
open connection nor ordinary lease renewal or delegated reads extend comment
authority. Both registration and renewal expire at most five seconds after
the worker's send timestamp and at most five seconds after server receipt.
A stale, delayed or replayed request cannot earn a new five-second window
from receipt or commit.
Use synchronized UTC clocks across workers, ingresses, and providers, with at
most one second of skew between them. The server rejects send times more than
one second ahead and requests whose send deadline has already passed. On an
ambiguous response, the client allows for this skew when waiting out possible
authority. Proxies must not retry invocation registration requests. If the
worker disappears or cleanup cannot
reach storage, later reads are denied after the last stored deadline even if
the parent lease and proxy connections stay live. Late renewals cannot revive
an expired or revoked binding. These controls do not apply to retained history
or existing numbered operations.

```json
{"anchor":0,"retryKey":"note-1","payloadBase64":"Y2hlY2sgcm93IDQ=","audience":"inform-task","attachments":[{"name":"sample.csv","dataBase64":"aWQKNAo="}]}
```

The `anchor` field is required, including for `0`. Omit `audience` or set
`human-only` for history only; any other value except `inform-task` is invalid.
An empty payload or an empty attachment is allowed. Payload bytes are subject
to the runtime's per-chapter application limit (default 256 KiB); each post
accepts up to 32 attachments with 32 MiB total verified file bytes. The HTTP
JSON envelope is capped at 64 MiB. `POST J/chapters` in this version accepts
only comments; continue to use the existing V1 lease route to write numbered
chapters. Unlike the baseline design illustration, this contract uses a
dedicated stable-ID read/download resource and does not introduce a second
numbered-write transport.

Errors return JSON `code`: `400 invalid_comment`, `403 comment_forbidden` or
`lease_permission_denied`, `404 job_not_found` or `comment_not_found`,
`409 comment_not_ready`, `comment_stale_anchor`, `comment_job_terminal`,
`comment_retry_conflict`, or `execution_lease_lost`, and
`501 comments_unsupported` on a server with no configured capability. An
untyped legacy/router HTTP error is not a successful or empty result. In
particular, a task cannot tell a human-only stable ID or file from a missing one.

## Provider contract

Providers serving HTTP task comments implement `runtimecore.CommentInvocationStore`
against shared authoritative storage. Registration and refresh fence the exact
live lease, take an absolute expiry (not a TTL from storage commit), and reject
an expiry that has already passed. Refresh may extend only an existing,
unexpired binding and must not shorten a later expiry when updates arrive out
of order. Revoke and refresh are atomic with respect to each other. Validation
uses the stored expiry; revocation is idempotent and visible to all replicas
before success is returned. Without this port the
server rejects invocation access rather than trusting the parent lease alone.
SQLite lazily creates a separate invocation table on first registration; toy
keeps bindings on its shared in-memory backend. Native PostgreSQL invocation
storage and qualification remain downstream.

Configure `runtimecore.Config.Comments` with a `CommentGuard`. Every
`WithCommentView` callback operates on one view of the canonical scheduler job,
numbered story, and comments. Reject invisible/unpublished jobs and validate
the exact task lease identity, worker, expiry, and current job status in that
view. Task queries must return only explicitly `inform-task` records. An
unknown or absent audience is never task-visible. Snapshot `C` and `H` in one
committed read view; do not use clocks, lease release, or a second transaction.

Writes serialize against **both** numbered publication and terminal changes,
including changes that do not append a chapter. Receipt lookup runs first
inside that guard, and new writes check the live tail and status. Assign a
monotonically increasing per-job sequence and commit the receipt, comment,
manifest and file references together. A callback error must roll back the
entire operation; results must not alias mutable provider data. Read the latest
qualifying numbered record in descending commit order using
`runtimecore.IsCommentTaskResult`. All snapshot bounds apply to immutable
committed records; do not copy interludes when forking a numbered prefix.

SQLite uses the database's existing writer reservation and a single WAL
snapshot; toy uses the engine and job locks. The reusable PostgreSQL store
offers `CommentViewInTx`: use the same `*sql.Tx` as native scheduler fencing,
take the scheduler fence first for writes, and use repeatable-read or stronger
snapshot isolation for multi-query reads. The store locks the numbered story
row for comment writes; numbered publication continues using its existing
transaction. The caller owns the transaction, job and task policy, and native
installation grants. The SQL migrations add companion tables without rewriting
numbered or legacy data. SQLite creates them in the first accepted comment
transaction, so opening and reading a legacy database requires no comment schema
changes. Attachments use comment-owned transactional rows;
validation and hashing happen before the publication guard. Unlike numbered
artifacts, these bounded uploads don't write to the shared blob bucket, so a
stale post or rollback leaves no orphan bytes or shared paths to reclaim.
