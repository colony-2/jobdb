# Migrate to one chapter append API

Numbered Go callers can keep using `PutChapter` and its existing request. The
numbered lease HTTP route still accepts the same body and returns `204`; `kind`
may be omitted or set to `numbered`. An omitted kind never means interlude.

Comment writers must change in the same release. `PostCommentV2`, `CommentsV2`
and the old comment-specific Go methods are removed. The former job-level
`POST /v2/tenants/{tenant}/jobs/{job}/comments` (also under `projects`) cannot
write and does not redirect. Replace the write with:

```go
anchor := int64(0) // the current numbered tail, explicitly set even for zero
result, err := runtime.AppendChapter(ctx, jobdb.AppendChapterRequest{
    Kind: jobdb.ChapterInterlude,
    Interlude: &jobdb.AppendInterludeRequest{
        JobKey: key, Anchor: &anchor, RetryKey: "note-1",
        Payload: []byte("check row 4"),
        Audience: jobdb.InterludeInformTask,
    },
})
// On success, result.Interlude contains the stored receipt.
```

For HTTP use exact-job write authority (not a task lease or invocation token):

```http
POST /v1/tenants/{tenant}/jobs/{job}/add_chapter
Content-Type: application/json

{"kind":"interlude","anchor":0,"retryKey":"note-1","payloadBase64":"Y2hlY2sgcm93IDQ=","audience":"inform-task"}
```

The `/v1/projects/{project}/jobs/{job}/add_chapter` form has the same contract.
Send exactly one JSON object, optionally followed by whitespace. A second
object or other trailing content is rejected before anything is written.
Add `attachments: [{"name":"report.txt","dataBase64":"…"}]` if needed. Both
variants return `200` with the retained interlude and its attachment descriptors.
Use the same writer, canonical job, retry key, anchor and content after an
uncertain response. A current authorized exact retry returns the original
receipt after the tail advances or the job becomes terminal. Different content
under the same key conflicts. A fresh request must explicitly target the current
numbered tail, and cannot write before chapter zero or after termination.

`audience` is the only visibility setting. The default `human-only` is for
history readers; `inform-task` also allows authorized live-task readers.
Invocation registration, renewal, revocation and listener dispatch are
separate mechanisms, not stored fields. Writing an interlude does not wake a
task, acknowledge delivery, consume a numbered ordinal or add replay input.

Existing HTTP reads, attachment downloads, mixed reads and invocation
operations retain their wire formats (including `/comments` on those routes).
For Go reads use `InterludeReader`, `ListInterludes`, `GetInterlude`,
`OpenInterludeArtifact`, `InterludeStartup`, and `ListStartupInterludes`.
`ConsumerRuntime` and `WorkflowRuntime` require `InterludeReader` alongside
`ChapterAppender`, so embedding the runtime forwards both automatically.
`ListMixedChaptersV2` remains a pinned mixed projection. Replay and restart
continue to read only numbered history. Client owns migration of task
subscriptions and remote calls; obsolete Client APIs are not JobDB adapters.

## Backend implementers

Set `runtimecore.Config.Chapters` to one `ChapterProvider`; there is no separate
`Config.Comments`. Implement `AppendChapter` and `WithChapterView` alongside
`ChapterLog`. The standalone `ChapterLog` still serves numbered storage, but is
not a complete runtime provider. `ChapterService` supplies shared tagged
request dispatch and interlude semantics; `ChapterLeaseWorker` checks trusted
transport claims. Use the authoritative live scheduler state and chapter log
under the same lock or transaction when committing. The provider must roll back
an unsuccessful callback including the receipt and attachment visibility;
blob bytes staged outside the transaction are not readable until published.
Core enforces its configured `MaxChapterApplicationPayloadBytes` on interlude
payload bytes before calling the provider. Attachment bytes do not count toward
that limit and remain subject to their separate upload limits. Providers using
`ChapterService` can set its `PayloadLimit` to the same value when raising the
ceiling above the default.
`EncodeChapter`, `DecodeChapter`, and `InterludeFile.Reader` are public seams.
The external module fixture under `scripts/testdata/chapter-provider` exercises
both variants without importing JobDB internals. No schema or stored data
migration is required for existing toy/SQLite behavior. PostgreSQL runtime
implementation and qualification belong to pgjobdb. In the standalone
PostgreSQL chapter store, use `ChapterViewInTx` instead of `CommentViewInTx`;
its transaction requirements and behavior are unchanged.

## Cutover order

1. Verify that the JobDB contract is landed and normally resolvable at an
   immutable module revision. A candidate or a local `replace` does not count.
2. Qualify Client/SDK and native pgjobdb against the landed contract. Check
   pre-change numbered wire callers, migrate comment writers, and check
   the actual Server/Client, pgjobdb and Root consumer paths before release.
3. Keep the existing release hold until Root clears it. This change is not
   merge, publication, deployment or release approval.
