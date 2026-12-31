# Out-of-band job comments

[Current provider handoff](MIGRATION-PROVIDER-STORAGE.md) · [REST contract](DESIGN-OUT-OF-BAND-JOB-COMMENTS-REST.md) · [Validation](#validation)

## Problem

People editing or following a job need to leave a note without stopping
execution or taking the worker's lease. A running job or task should be
able to post from its existing scope. The job story and newly assembled,
authorized job and task context should show those notes without changing
replay, task inputs, or an already-running task's context snapshot.

## Approach

Add a typed `InterludeChapter` to the chapter model. `AppendChapter`
accepts a numbered or interlude kind (omitted means numbered), and
`ListChapters` returns both kinds in the same ordered view. Keep opaque
application bytes in an interlude body. Do not add independent interlude
append or list APIs, or a new lease or delivery mechanism.

```text
Chapter 12
  Interlude · Check the example.
  Interlude · Sample data confirmed.
Chapter 13
```

The writer explicitly names chapter 12. If 13 publishes first, a new
post to 12 fails and the client can keep the draft. If the post already
succeeded, an authorized exact retry can still recover its receipt.
Interludes are not historical edits, task-targeted messages, or push
notifications, and are not atomic with unrelated job metadata edits.

### Requester decisions

- Ordinary database contention is acceptable: “normal database contention
  is fine. the key is that the insertion of a interlude chapter does not
  change the current success and failing chapter appends (e.g. next monotonic
  ordinal is success, otherwise is fail).” The numbered path keeps its
  existing ordinal, lease, and error rules; provider qualification checks
  those outcomes under contention, not a guarantee of zero native wait.
- For a write already in flight when a task is forcibly stopped, “either
  pattern is fine (block or allow).” Use the simpler allow policy: an
  admitted write may finish if the owner lease remains valid and the
  original target is still current. No new write or retry may start from
  a stopped task. Recovery of a saved receipt is a separate case.

### Write and authority

- Numbered append uses the existing lease-authorized ordinary path and
  validates the next base ordinal. No interlude queries, checks, application
  waits for interlude processing, retry loop, or added explicit lock on
  that path; ordinary native database contention is allowed. `GetChapter(job, N)`, numbered counts, artifact lookup and
  restart prefix copying retain their numbered meaning.
- An interlude request includes the existing base ordinal it targets,
  a retry key and bounded bytes. Require explicit ordinal even when it
  is `0`; reject interlude/numbered envelope mismatches. The anchor isn't
  the caller's task step or a payload field.
- External calls require authorization for the exact job/project and
  don't acquire or alter an execution lease. Lease owners use their
  existing current authority; reject invalid, wrong-scope or restricted
  credentials without external fallback or implicit delegation. Fence
  writes against invalidation. No raw lease ID as authority.
- A task gets the same append operation via an engine-bound adapter;
  it supplies its own job and owner lease and checks invocation admission.
  By-value copies retain the live binding. Neither original nor copies
  can begin a write once admission closes. Manual and replay contexts
  cannot post. No caller-selected scope ID. Track admitted calls through
  normal completion handoff without holding a broad mutex over I/O.

### Commit, race and retry

Under the provider's publication guard recheck authorization and job
visibility; for a lease also fence the live owner. Look up the receipt by
canonical job, authenticated authority namespace, and key. An authorized
exact match on target and bytes returns the original receipt before any
current-tail comparison; a different target or bytes conflicts. The
provider checks job visibility and owner-lease validity, not task
invocation liveness: the job lease can outlive the invocation. The SDK
rejects new task calls, including retries, once invocation admission closes.
An exact retry admitted while live may return its saved receipt after
closure if the call completes; there is no second invocation gate at
delivery. Cancellation can still prevent delivery. Returning a saved
receipt creates no row and does not require the saved target to still be
current. This is not permission to insert a new row after the target
advances. Retrying an uncertain result uses the same authority, key,
target and bytes, never a different route or a retargeted payload.

For a new key, the named ordinal must equal the latest committed readable
**numbered** ordinal. Return `chapter_not_ready` if no base is committed,
`chapter_not_current` if the ordinal differs (including ahead), and no
child or key reservation on either failure. Hidden, unpublished or
non-execution records aren't valid anchors. If base `N+1` publishes first,
a new interlude to `N` is stale. If the interlude to `N` commits first,
it stays under `N` and `N+1` still saves normally. A staged or rolled-back
chapter is not current; native lock contention is transient, not proof of
a stale ordinal. The user can refresh and deliberately submit a new post.

Save the opaque bytes, owner ordinal, durable ID, and per-job increasing
positive interlude order and receipt atomically; serialize allocation
through the commit guard, not a preallocated clock or sequence. Interludes
don't advance the numbered tail. Separate native transactions share an
existing writer/story guard for correctness. Fast-fail interlude on an
existing conflict and keep its lock window short, but once it owns the
guard a numbered save can still incur native delay. Qualify the provider
with races under its real lock and pool settings; preserve the numbered
path's existing success and failure rules.

After forced scope end, an already-admitted new write can finish under
ordinary cancellation and authorization rules **only if the owner lease
remains valid and the original target is still current**. This choice
needs no new provider-level invocation fence. It does not guarantee
completion or delivery to the stopped task. No external retry after
scope loss. Outcome publication and scope/lease close are distinct events.

### Listing, pagination and consumers

The mixed list orders by `(ordinal, position)`: numbered has position 0;
interludes have positive order values and their own stable IDs. An ordinal
range includes both kinds by default, including all interludes under the
range's inclusive end. The first page pins the authorized numbered
frontier and committed interlude watermark in one snapshot. The cursor
binds those bounds, canonical job, range, projection and read authority,
and resumes **strictly after the last composite position**. E.g. a page
ending at `(12,7)` resumes at `(12,8)` if present before `(13,0)`; do not
advance to ordinal 13 until all pinned entries under 12 are exhausted.
New base or child appends don't enter an open view. Recheck authorization
on each page; expired/invalid views fail rather than silently reopen.
Keep snapshots bounded by job and range; no long write lock across pages.

Split the stream before any base-only calculation. Numbered inputs still
drive deterministic execution, reconstruction, restart and artifacts.
Inspection replay exposes both kinds alongside that run, bounded to the
same pinned base prefix; never invoke execution callbacks or change
inputs, hashes or completion checks for an interlude. `GetJobRun` keeps
its numbered summaries and adds an opt-in ordered timeline for story and
fresh job/task context. When asked for both, derive the numbered summary
and mixed timeline from one pinned history view, not two moving tails.
Treat display bytes as untrusted data. A mixed read not supported or
denied is not an empty view; forming context never implicitly delivers
to an already-running task. The original source-backed consumer inventory is in
`docs/DESIGN-OUT-OF-BAND-JOB-COMMENTS-PROVIDERS.md` at JobDB revision
`73dd9f0e3f0a7c58711be487becb775cbc82ffbc`.

## Affected interfaces

New versioned Go and REST chapter surfaces expose the same two operations.
The legacy Go `PutChapter` and numbered `ListChapters` remain available via
the existing interface/adapter; legacy REST routes never emit interludes.
Go cannot overload `ListChapters` with a different result on one receiver;
use distinct versioned facade/adapter types over the same backend, not a
per-kind public surface. C2J chooses presentation and application access.
Consumer adoption, including any explicit authorized refresh for running
tasks, is separate work. Confirm retained-job access with the application
and provider owners before enabling it.

## Tradeoffs

| Choice | Alternative | Reason |
| --- | --- | --- |
| Versioned unified list and append | Extend v1 responses and add an append flag in place | An old reader can index by ordinal and lose/overwrite entries. The known old append handler ignored a query flag. Versioning contains both hazards. |
| Child rows behind a mixed provider list | Interleave both kinds in the base table | Child rows preserve numbered keying, count, artifact references and clone rules without requiring separate public operations. |
| Native guard reserved only as needed by the write | Compare a snapshot and independently insert | The latter can commit under a stale target. Normal native contention is acceptable; it does not change the ordinal rules. |

## Validation

### Future feature checks

- Unified append — Same V2 operation for omitted and explicit numbered
  kind with live owner, and interlude with external or live owner. Reject
  mismatched bodies/unknown kind and numbered without owner. Insert
  several children, then verify the same next ordinal succeeds and
  duplicate or skipped ordinals still fail. Inject a
  child write error and stall remote interlude processing outside its
  transaction; numbered save never calls or waits for that code. Preserve
  state, artifacts and waiting/completion behavior. P0, provider and
  transport integration; `pkg/jobdb/runtime/core/runtime_put_chapter.go`,
  `pkg/jobdb/runtime/remote/append_test.go`, SQLite waiting completion.
- Current target and retry — Barrier both outcomes of a race against
  numbered `N+1` (stale vs. saved at `N`), including completion. Cover
  uncommitted/rolled-back base, no base, ordinal 0, ahead target, and
  competing children. Lose a commit reply, advance base and retry exact
  request; verify one row and matching ID/position/time. Changed bytes or
  target with saved key conflicts; no receipt disclosure after revocation;
  aliases canonicalize. P0, native and HTTP integration; `pkg/jobdb/runtimetest`,
  `pkg/jobdb/runtime/remote/submission_response_loss_test.go`.
- Composite pagination — Page through `(12,0)`, at least two children
  at 12 and `(13,0)` with size 1 or 2, including a cursor splitting
  children at the same ordinal. Concurrent appends don't enter a pinned
  view; a fresh view sees them. Check inclusive end, a replay prefix,
  exhausted/expired/wrong-job/range/authority cursors and denied versus
  empty. Bind cursor across tenant/project aliases only within the same
  canonical identity and policy. P0, integration. See the historical provider
  design at the revision above for the original chapter store tests, and
  `pkg/workflow/replay_frontier_test.go` for replay coverage.
- Numbered consumers — Feed mixed and legacy views from one history.
  Check `len`-based ordinal, catch prefix validation, `GetJobRun` ordinal
  map, lookup/clone/artifacts, and identical execution callbacks, inputs
  and outcomes. Inspection shows the mixed order within its prefix;
  story and fresh context can render opaque data, an open task cannot
  see it without explicit refresh. P0, workflow and C2J integration;
  `pkg/jobdb/job_run_runtime_test.go`, `pkg/workflow/replay_readonly_test.go`,
  C2J `pkg/jobinspect` and story service.
- Authority and task end — During a live lease post externally without
  taking or resetting it. Fence lease loss, job cancellation, deletion and
  retirement. Admit an exact retry from a live task and hold its saved
  receipt at the response boundary. Close the invocation while the owner
  lease stays valid; release the response on a call that remains waiting.
  Verify it can receive the same receipt without creating a row. Separately,
  attempt a fresh write and an exact retry after close, using both original
  and copied contexts: the SDK rejects them before dispatch. A live task
  copy shares authority; manual/replay contexts cannot append. Exercise
  normal completion handoff. Separately, hold an admitted new write
  before publication, forcibly close its invocation without invalidating
  the owner lease, and release it while its target remains current. It
  may finish and create one row. Repeat with lease loss and with an
  advanced base tail; neither may insert. Never retry as an external
  writer. P0, provider,
  workflow and remote integration; `pkg/jobdb/runtime/remote/lease_authority_test.go`,
  `pkg/workflow/execution_task.go`.
- Mixed versions — Both scopes, v2 GET and external/leased POST on
  unmodified server, new handler with unsupported mode, and capable
  provider. Assert v2 client never requests legacy append/list as a silent
  downgrade. Confirm v1 readers of a job with children receive only
  numbered shapes, and numbered default append retains lease checks.
  Verify request/permission/job errors vs. typed `501`, transient `503`,
  and untyped legacy/proxy responses. P0, integration;
  `pkg/jobdb/runtime/remote/consumer_server_test.go` and protected
  project/tenant route fixtures. Include version-preserving ingress/proxy.
- Native contention — SQLite barrier both writer orders with multiple
  connections and the actual small pool. Verify fail-fast on a busy
  writer, no stale result from busy, and restore busy settings. For
  PostgreSQL exercise actual story and job lock order, both winner
  orders, lock conflict, same/different jobs and retirement with serving
  roles. Measure normal save latency and errors with races and load.
  P0, SQLite and pgjobdb integration. The historical provider design at the
  revision above lists the original native fixtures. Normal native contention is
  allowed; compare numbered success and rejection against the existing
  next-ordinal, authority
  and transaction rules in both writer orders.

### Future rollout gate

Enable only after the explicit target, authorization, mixed-version,
numbered isolation and native contention checks pass on the real provider
and service roles. Test additive migrations, retained access, and mixed
consumer versions. No production discovery writes. If needed, await
pgjobdb's own adoption and qualify shared/native behavior together.

### Baseline observations (not feature conformance)

- Source checked: JobDB `39ae373`, C2J `ecded07`, pgjobdb `7edfeaf`.
  The companion design cites specific callers and store primitives.
- `TestPlanningProbeChapterV2OnLegacy` ran via a temporary overlay on
  `pkg/jobdb/runtime/remote`. With `newDelegationFixture` on a loopback
  toy server, real jobs and live owner leases, all six tenant/project
  v2 requests returned router `404`; base chapter 0 was unchanged and
  v1 numbered lookup returned `200`. Two existing route/claim tests
  also passed: `TestConsumerServerRegisteredRoutes` and
  `TestAddChapterWithLeasePassesValidatedClaimsToRuntime`.
- Earlier, legacy `add_chapter?type=interlude` on the same commit accepted
  an otherwise valid numbered body with live authority in both scopes:
  `204` and numbered count increased. This is the downgrade hazard, not
  validation of the new write behavior.
- Earlier scratch SQLite 3.46.1 WAL test: two connections, disjoint base
  and child tables, zero busy timeout, and `BEGIN IMMEDIATE`. The second
  writer returned `SQLITE_BUSY` in either direction. Both mutations were
  rolled back. That observation is not JobDB latency data. No comparable
  pgjobdb provider experiment was run; its lock risk is source-based.
- Focused existing regressions passed in `pkg/jobdb`, `pkg/workflow`,
  `pkg/jobdb/runtime/core`, and `pkg/jobdb/runtime/sqlite`: run summaries,
  replay, chapter-port reads, and waiting-task completion claim.
