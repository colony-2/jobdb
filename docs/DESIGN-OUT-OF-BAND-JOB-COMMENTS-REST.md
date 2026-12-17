# Out-of-band job comments: REST contract

[Design](DESIGN-OUT-OF-BAND-JOB-COMMENTS.md) · [Providers](DESIGN-OUT-OF-BAND-JOB-COMMENTS-PROVIDERS.md) · [Tests](DESIGN-OUT-OF-BAND-JOB-COMMENTS.md#validation)

## Operations and authority

Version the chapter surface, not the job lifecycle. One handler contract
for `AppendChapter` branches on chapter kind, and `ListChapters` returns
both kinds. Bind the same operations to tenant and project routes; don't
introduce an interlude-only resource path.

| Method | Tenant path | Project path | Authority |
| --- | --- | --- | --- |
| GET | `/v2/tenants/{tenantId}/jobs/{jobId}/chapters` | `/v2/projects/{projectId}/jobs/{jobId}/chapters` | Authorized mixed view of the job's chapters |
| POST | `/v2/tenants/{tenantId}/jobs/{jobId}/chapters` | `/v2/projects/{projectId}/jobs/{jobId}/chapters` | External job write; explicitly interlude only, no lease acquired |
| POST | `/v2/tenants/{tenantId}/jobs/{jobId}/leases/{leaseId}/chapters` | `/v2/projects/{projectId}/jobs/{jobId}/leases/{leaseId}/chapters` | Live owner via `X-JobDB-Lease-Token`; numbered or interlude |

Task calls use the same leased POST via their SDK binding and supply a
target ordinal, not a task, job, or lease selector. The SDK rejects new
writes and retries after invocation admission closes. An admitted write
may finish after forced stop if the owner lease remains valid and its
original target is still current. Returning a saved receipt to an admitted
retry is not a new write. No implicit delegation, external fallback or
task refresh authority. Tenant/project
aliases share the canonical job and retry namespace. The v1 ordinal
lookup and artifact routes remain numbered-only; an interlude is
addressed in this view by its stable ID or composite position, never
resolved by `GET .../chapters/{ordinal}`. No new exact interlude lookup.

## AppendChapter

With kind omitted, the leased operation uses the numbered write shape
and publishes the next ordinal under existing rules. The chapter-level
kind is distinct from the existing numbered `body.kind` discriminator.

```http
POST /v2/projects/p1/jobs/j7/leases/l4/chapters
X-JobDB-Lease-Token: <live-owner-token>
Content-Type: application/json

{"chapter":{"ordinal":13,"createdAt":"2026-12-17T06:42:00Z","taskType":"task","body":{"kind":"taskAttemptOutcome","outcome":{"kind":"success","output":{"ok":true}}},"artifacts":[]}}
```

Numbered success is `204`. An omitted kind on the external route also
decodes as numbered, but is rejected there for lack of owner authority;
never interpret it as an interlude. Unknown kinds and mismatched fields
fail. While chapter 12 is still current, an authorized external writer
can send the request below. The example omits deployment-specific
external authentication headers.

```http
POST /v2/projects/p1/jobs/j7/chapters
Content-Type: application/json

{"chapter":{"kind":"interlude","ordinal":12,"payloadBase64":"eyJzYXdDaGFwdGVyIjoxMn0="},"idempotencyKey":"note-9d8f"}
```

The same interlude body works on the leased append route with owner
credentials. `chapter.ordinal` is required, non-null, and a nonnegative
integer, including zero. It is the target, not an invitation to allocate
another ordinal. Limit and base64-decode bytes exactly. The example payload
contains `{"sawChapter":12}`; the server never consults it for placement,
authority or review state. Interlude has no numbered body or artifacts.

```http
HTTP/1.1 201 Created
Content-Type: application/json
Cache-Control: no-store

{"kind":"interlude","ordinal":12,"position":7,"id":"i9","recordedAt":"2026-12-17T06:41:00Z"}
```

An authorized exact retry returns `200` with the original receipt, even
if chapter 13 is now current. Retry the same key, ordinal, bytes, and
authority after an uncertain response. A new request to 12 when 13 is
current fails without storing a child or reserving the key:

```http
HTTP/1.1 409 Conflict
Content-Type: application/json
Cache-Control: no-store

{"code":"chapter_not_current","message":"The target is not the current numbered chapter."}
```

Preserve the draft, refresh via an authorized read, and choose a new key
for a deliberate post to a new target. Don't retarget on automatic retry.
Don't leak the current ordinal or a prior receipt when access is denied.

## ListChapters

```http
GET /v2/projects/p1/jobs/j7/chapters?startOrdinal=12&endOrdinal=13&pageSize=2

HTTP/1.1 200 OK
Content-Type: application/json
Cache-Control: no-store

{"throughOrdinal":13,"items":[{"kind":"numbered","ordinal":12,"position":0,"chapter":{"ordinal":12,"createdAt":"2026-12-17T06:40:00Z","taskType":"task","body":{"kind":"taskAttemptOutcome","outcome":{"kind":"success","output":{"ok":true}}},"artifacts":[]}},{"kind":"interlude","ordinal":12,"position":7,"id":"i9","recordedAt":"2026-12-17T06:41:00Z","payloadBase64":"eyJzYXdDaGFwdGVyIjoxMn0="}],"nextCursor":"opaque-1"}
```

Resume with the same range. The cursor advances past `(12,7)`, not just
past ordinal 12. This example exhausts the pinned view:

```http
GET /v2/projects/p1/jobs/j7/chapters?startOrdinal=12&endOrdinal=13&pageSize=2&cursor=opaque-1

HTTP/1.1 200 OK
Content-Type: application/json
Cache-Control: no-store

{"throughOrdinal":13,"items":[{"kind":"interlude","ordinal":12,"position":8,"id":"i10","recordedAt":"2026-12-17T06:41:30Z","payloadBase64":"eyJvayI6dHJ1ZX0="},{"kind":"numbered","ordinal":13,"position":0,"chapter":{"ordinal":13,"createdAt":"2026-12-17T06:42:00Z","taskType":"task","body":{"kind":"taskAttemptOutcome","outcome":{"kind":"success","output":{"ok":true}}},"artifacts":[]}}]}
```

`pageSize` caps total entries; omit `nextCursor` at exhaustion. Bound
the inclusive ordinal range to the pinned base
frontier (`throughOrdinal` null for no base) and pin the committed
interlude watermark in the opaque snapshot cursor. Recheck read access
on continuation. Always emit kind, even for numbered records. A
well-formed authorized empty response is distinct from unsupported,
denied or unavailable. Don't put bytes in logs or interpret them.

| Status | Proposed meaning |
| --- | --- |
| `400` | `invalid_request` (kind, shape, ordinal, key, payload, range) or `invalid_cursor` |
| `401` / `403` | Authentication or authority failure; apply existing protected lease checks |
| `404` | Typed `job_not_found` on recognized route for absent/concealed job |
| `409` | `chapter_not_current` for a new stale/ahead target, `chapter_not_ready` without a committed base, `chapter_history_unavailable` without an execution log, `idempotency_conflict` for changed target/bytes on a saved key, or existing numbered/lease conflict |
| `410` | `expired_cursor`; reopen the view explicitly |
| `413` | `payload_too_large` |
| `501` | Typed `chapter_api_unsupported` for a recognized authorized operation not supported by the provider (qualify numbered and interlude writes and mixed list independently) |
| `503` | `temporarily_unavailable`, including native try-lock failure; not proof of stale state |

## Compatibility and evidence

Do not negotiate by sending an extra field/query to a v1 route. Do not
retry a v2 request on a v1 route or redirect/rewrite `/v2` to `/v1`.
Keep legacy append and list paths on the numbered adapter, not on a
mixed dispatch whose extra JSON fields might be ignored. Verify v2
tenant/project route mapping, base URL handling, and deployment proxies;
qualify support on an authorized test job rather than using a bare route
error to detect capability. New readers reject unknown kinds or invalid
v2 envelopes rather than treating them as numbered or empty. A distinct
typed unsupported response is not an untyped legacy/proxy failure.

At `39ae373`, the prior unmodified-server control sent a valid ordinary
body and live lease with `?type=interlude` to legacy `/add_chapter`; both
scopes returned `204` and added a numbered chapter. The JSON body flag
was rejected on that build (`400`), not a cross-version guarantee.
This revision's loopback probe sent v2 mixed GET, external POST, and
owner POST in both scopes: all six received router `404`, leaving
chapter 0 unchanged. V1 `GET .../chapters/0` controls returned `200`.
This is evidence about that unmodified server, not v2 implementation
validation or proof about intermediaries. Source seams: `openapi/jobdb-runtime.yaml`,
`pkg/jobdb/runtime/remote/{server.go,runtime.go,project_wire.go}`.
