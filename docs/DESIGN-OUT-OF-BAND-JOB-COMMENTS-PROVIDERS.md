# Out-of-band job comments: Provider design

[Design](DESIGN-OUT-OF-BAND-JOB-COMMENTS.md) · [REST API](DESIGN-OUT-OF-BAND-JOB-COMMENTS-REST.md) · [Tests](DESIGN-OUT-OF-BAND-JOB-COMMENTS.md#validation)

## Before and after: Go contracts

**Before (JobDB `39ae373`).** `pkg/jobdb/runtime.go` exposes
`ConsumerRuntime` (also `WorkflowRuntime`); `pkg/jobdb/chapter.go`
defines its typed numbered bodies. The provider interface is in
`pkg/jobdb/runtime/core/chapter_log.go`:

```go
// ConsumerRuntime
PutChapter(ctx context.Context, req PutChapterRequest) error
ListChapters(ctx context.Context, req ListChaptersRequest) ([]Chapter, error)
GetChapter(ctx context.Context, ref ChapterRef) (Chapter, error)

// runtimecore.ChapterLog
Append(ctx context.Context, key ChapterLogKey, chapter EncodedChapter) error
List(ctx context.Context, key ChapterLogKey, rng ChapterRange) ([]EncodedChapter, error)
Get(ctx context.Context, key ChapterLogKey, ordinal int64) (EncodedChapter, error)
Count(ctx context.Context, key ChapterLogKey) (int64, error)
```

`AppendChapter` is already the name in the lower-level
`story.Story.AppendChapter(ctx context.Context, chapter Chapter) error`
and `storage.RowStore.AppendChapter(ctx context.Context, rec ChapterRecord, now time.Time) (StoryRecord, error)`
(`pkg/jobdb/internal/chapterstore/{story/story.go,storage/backend.go}`).
It is **not** the existing `ConsumerRuntime` method name. Core writes
via `PutChapter` → `ChapterLog.Append`; shared-store writes flow through
`SaveChapter` → `RowStore.AppendChapter`.

**After (proposed public Go revision).** Use one method per operation.
Return a page from `ListChapters` so equal ordinals cannot lose entries.
Use a versioned facade type; old signatures remain on the legacy Go
type, not a second set of per-kind operations on the new type.

```go
type ChapterAppenderV2 interface {
    AppendChapter(ctx context.Context, req AppendChapterRequest) (AppendChapterResult, error)
}

type ChapterReaderV2 interface {
    ListChapters(ctx context.Context, req ListChaptersPageRequest) (ChapterPage, error)
}

type AppendChapterRequest struct {
    JobKey    JobKey
    Kind      ChapterKind
    Numbered  *NumberedChapterWrite
    Interlude *InterludeChapterWrite
}

type NumberedChapterWrite struct {
    Chapter         Chapter
    ArtifactUploads []ArtifactUpload
}

type InterludeChapterWrite struct {
    TargetOrdinal  *int64
    IdempotencyKey string
    Payload        []byte
}

type AppendChapterResult struct {
    Receipt *InterludeReceipt
    Created bool
}

type ChapterPage struct {
    Items          []ChapterEntry
    ThroughOrdinal *int64
    NextCursor     string
}

type ChapterEntry struct {
    Kind      ChapterKind
    Ordinal   int64
    Position  int64
    Numbered  *Chapter
    Interlude *InterludeChapter
}

type InterludeChapter struct {
    ID         string
    Payload    []byte
    RecordedAt time.Time
}
```

Empty `Kind` uses the numbered arm; explicit `interlude` requires the
interlude arm. Reject unknown kinds or mismatched arms before dispatch.
Require non-nil `Interlude.TargetOrdinal`, pointing to a nonnegative
ordinal; a pointer to 0 is valid and distinct from omission. `Created`
distinguishes a fresh interlude from a retry receipt; a numbered
success needs no interlude receipt. Keep the existing `Chapter` type
inside the numbered arm, unchanged for v1 struct literals and body
switches. Page requests carry job, inclusive ordinal range, page size,
and opaque continuation. Output always identifies item kind. Between
versioned facades, preserve `GetChapter(ChapterRef)` as numbered-only.

An authenticated runtime exposes v2 through a distinct facade or
constructor; a lease-bound facade offers the same append signature for
that owner ID and job, rejecting a foreign `JobKey`. Numbered append
always requires owner authority; external append allows interludes only.
The task adapter exposes `AppendChapter(ctx context.Context, req jobdb.InterludeChapterWrite) (jobdb.AppendChapterResult, error)`
on its live bound context (interlude only), with no caller-supplied job
or credentials. No new mandatory `ExecutionLease` method. Runtime,
remote, guarded and test namespace decorators deliberately forward the
versioned capability; replay never forwards writes. Don't infer from
the legacy interface that a backend can serve a complete mixed view.

**After (proposed provider interface).** Extend the chapter-log
responsibility as a versioned, unified pair, not optional public
interlude-only commit/list ports:

```go
type ChapterLogV2 interface {
    AppendChapter(ctx context.Context, key ChapterLogKey, req AppendChapterRecordRequest) (AppendChapterRecordResult, error)
    ListChapters(ctx context.Context, key ChapterLogKey, req ListChapterRecordsRequest) (ChapterRecordPage, error)
}
```

`AppendChapterRecordRequest` carries kind, one of `EncodedChapter` or
target/key/opaque bytes, and a verified authority (external namespace or
fenced `LeaseIdentity`, not an application claim). The result includes
the receipt and created/retried result for an interlude; the numbered arm
returns the existing append success/error. The provider's mixed list
accepts range, page size, and structured snapshot bounds/last position
on continuation, returns ordered tagged records and bounds/next
position. Core/adapter seals those positions into opaque cursors; it
doesn't choose a tail or emulate an atomic write. `Get`, `Count`,
`Create`, `ClonePrefix` and artifact lookup stay on the existing
numbered `ChapterLog`. Keep `story.Story`/`RowStore` numbered primitives
unchanged; provider-private helpers can store child rows within the same
unified operation, not exposed as new public methods.

Wire the mixed provider in core composition beside the legacy
`Config.Chapters ChapterLog`. Existing v1 ordinary writes and execution
readers need no migration. The numbered branch of v2 delegates to the
same lease checks, `Count`, encoding and base `Append` as v1; it does
not call a mixed reader or access child tables. A provider can support
read and authority modes independently; unsupported mixed operations
must fail explicitly instead of advertising a numbered-only view as
complete. No duplicate dispatch in the ordinary path.

## Readers that assume a numbered stream

| Reader at inspected baseline | Current assumption | Migration |
| --- | --- | --- |
| JobDB `pkg/workflow/execution_history.go` (`runExecution`) | Initializes execution ordinal from `len(chapters)` and consumes the slice by index and body. | Keep numbered list before counting, checking sequence or invoking a callback. Replay inspection may include a separate mixed timeline pinned to its base prefix. |
| JobDB `pkg/workflow/catch_history.go` (`catchPrefixRuntime.ListChapters`) | Sorts on ordinal and demands `ch.Ordinal == i`. | Keep numbered. Do not feed mixed records into catch reconstruction. |
| JobDB `pkg/jobdb/job_run_runtime.go` (`GetJobRun`) | Sorts by ordinal, populates `chapterByOrdinal[ordinal]`, then decodes each execution body. | Project numbered before all existing calculations. Add an opt-in mixed timeline for story/context to the inspection result. |
| JobDB `pkg/jobdb/runtime/core/execution_protocol.go` (restart-prefix selection) and legacy ordinal/artifact reads | Scans execution bodies and cuts by numbered ordinal; ordinal is the base chapter key. | Keep numbered/legacy views and no child inheritance by default. |
| C2J `ecded07`, `pkg/jobinspect/changestest/inventory.go` and `pkg/jobinspect/workspace_diff_observation.go` | Inventory pages by ordinal windows; workspace diff freezes ordinary chapters. | Keep numbered for those consumers. Do not adapt the range loop into mixed pagination; use composite cursors for inspection. |
| C2J `ecded07`, `pkg/jobinspect/service.go` and `pkg/story/internal/service/service.go` | Use `GetJobRun` to assemble existing inspection/story views. | Adopt its opt-in mixed timeline for display and authorized fresh context; don't replace execution summaries or input references. Context and rendering adoption is future consumer work. |

## Common storage shape

Add child rows keyed by logical job and stable interlude ID; store the
owner ordinal, positive per-job committed position, opaque bytes,
timestamp and receipt identity. Use a unique `(job, authority, key)`
and `(job, position)` plus `(job, ordinal, position)` traversal index.
Under one guard authorize, return an exact receipt if any, otherwise
compare the exact requested ordinal and atomically allocate/insert.
The SDK fences admission, not publication: a new write admitted before
forced task stop may commit only if the owner lease still holds and its
original target is still current. A stopped task cannot start a write or
retry. An admitted exact retry can return a saved receipt without a new
row or a current-target comparison.
Never advance numbered count or store artifacts in the child. Child
ownership is against the visible job's logical base history; verify
linked restart prefixes instead of copying interludes into a clone or
using a physical parent story's receipt scope. Gate purge/delete and
visibility; no per-interlude delete in the initial contract.

For `ListChapters`, pin the numbered frontier and committed child
watermark together in a consistent read transaction. Expose numbered
records as `(ordinal,0)` and child records as `(ordinal,position)`;
merge by that key, filtering by both bounds and seeking strictly after
the cursor. Join or merge only the needed bounded ranges, including
linked numbered records and only that job's children. Don't query or
merge child rows in the legacy numbered adapter.

## SQLite

`pkg/jobdb/runtime/sqlite/config.go` composes history and scheduler over
one `*sql.DB` with a one-connection pool. Numbered `PutChapter`,
completion and grouped append retain their current primitives
(`runtime.go`, `task_completion.go`, `append.go`). Add child schema via
the existing migration path. The interlude branch reserves the native
writer before reading job and story state, reads `loadJobRowTx`, checks
the lease with `validateLeaseRow` if required, checks saved receipt and
compares the committed tail before insertion. Borrow the transaction
using the existing pattern in
`pkg/jobdb/internal/chapterstore/sqlite/store.go` (`beginWrite`,
`InTransaction`); no nested pooled connection. Recheck durable project
eligibility; verify restart/retirement paths where project admission
has its own boundary. The list can merge from one read snapshot.

Bound interlude pool acquisition; use a fail-fast writer attempt and
restore connection-local busy settings (see `runtime/sqlite/work_wait.go`
for the setting/restoration precedent, not its retry loop). Keep the
existing ordinary path/settings. The earlier scratch WAL probe observed
`SQLITE_BUSY` in either acquisition order even across separate tables;
no JobDB latency measurement. SQLite serializes writers across jobs in
one database and a shared pool can also queue. Normal contention is
acceptable. Test two-connection races and the real pool configuration,
measure tail latency, and verify the numbered path accepts the next
ordinal and rejects invalid ordinals under the same rules as before.

## Shared Postgres store and pgjobdb

JobDB's `pkg/jobdb/chapterstore/postgres/store.go` `Append` calls
`SaveChapter`. `pkg/jobdb/internal/chapterstore/postgres/store.go`
`AppendChapter` locks the story row `FOR UPDATE` and commits the numbered
tail. Keep that path. At pgjobdb `7edfeaf`,
`pkg/pgjobdb/runtime/runtime.go` composes core, native scheduler and
chapter wrapper over one database. The wrapper in
`runtime/internal/chapterlog/store.go` overrides initial `Create`, not
ordinary `Append`. `ValidateLease` calls `validate_native_lease` in
`pkg/pgjobdb/pgjobdb.sql`, which reads live state without fencing it.

Add the shared child schema and private transaction-borrowing write/read
helpers. Implement/wire the unified provider adapter in pgjobdb. The
interlude branch uses one transaction covering published/visible job
identity, the active owner row for a leased write, and the story row
guard already used by numbered appends. Candidate order: project
admission as required, `job_facts`, active `jobs`, story. Match
`delete_native_jobs`' identity-before-active order and audit completion,
reclaim, publish/retire and other paths before finalizing it. Use a fresh
lock-protected read of the story tail (`FOR UPDATE NOWAIT` candidate),
not an unlocked earlier snapshot. Under the same guard resolve receipt
or target and insert child only. Do not add a lock or read to numbered
save. Use a consistent read snapshot for mixed views. Do not borrow the
initial-creation bridge or open a nested pool connection; independent
scheduler/chapter DBs do not support this single transaction.

`NOWAIT` can let a numbered save that already holds the story lock win.
It cannot prevent a later numbered save from waiting when the interlude
holds it first. This pgjobdb risk is source-based, not measured. Ordinary
native wait is acceptable; verify that it does not change numbered
ordinal validation or require a new policy on that path. Audit install
and serving roles, RLS/project guards and inventory for the new
table (`installer/fence.go`, `internal/projectstorage/{storage.go,shared-contract.sql}`
and `projects/projects.go` in pgjobdb). Avoid widening job table writes;
if needed review a narrow native lock/write operation. Qualify with real
roles, direct and served paths, narrow and wider pools, both race
orders, same/different jobs and project/lease invalidation. Existing
`runtime/integration/selected_history_concurrency_test.go` and
`task_completion_recovery_test.go` are starting points, not validation.
JobDB owns shared contracts/storage; pgjobdb owns native fencing,
installer and deployment adoption. If needed, await that owner's normal
review and landing, then rerun the joint matrix.

## Other adapters

Toy can dispatch both kinds under its existing `engine.mu` base
publication boundary (`runtime/toy/internal/toyimpl/runtime.go`), with
the same record-lock ordering, in-memory child rows and no restart
durability. It still needs contention qualification. Remote versions the
same two operations, never computes current target or order, and does
not fall back to legacy mutation on loss or unsupported. See [REST API](DESIGN-OUT-OF-BAND-JOB-COMMENTS-REST.md).
