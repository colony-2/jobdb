# Provider-owned storage

JobDB keeps shared execution semantics and public storage ports. Providers own
installation, migrations, transactions, storage records, and artifact layout.
SQLite and toy keep the same runtime import paths. The server remains the
composition point; runtime core does not select a provider.

## Breaking Go changes

- `pkg/jobdb/chapterstore/postgres` and `pkg/jobdb/schemastore/postgres` were
  removed. Implement `runtimecore.ChapterProvider` and `runtimecore.SchemaStore`
  in the provider that owns the storage.
- `configuration.NewSQLStore`, `configuration.SQLStore`,
  `configuration.SQLDialect`, and the `configuration.SQLite` and
  `configuration.Postgres` constants were removed. Supply a
  `configuration.Store` to the runtime. The SQLite runtime creates its own
  store; callers should not install its tables themselves.
- `projectcatalog.NewSQLStore`, `projectcatalog.SQLStore`,
  `projectcatalog.Dialect`, and the `projectcatalog.SQLite` and
  `projectcatalog.Postgres` constants were removed. Use `projectcatalog.Service`
  with a provider-owned `projectcatalog.Store`.
- The SQLite secret store moved from `pkg/jobdb/secrets/sqlite` to
  `pkg/jobdb/runtime/sqlite/secretstore`; its database format is unchanged.

The original implementations and tests are available in JobDB history at
`73dd9f0e3f0a7c58711be487becb775cbc82ffbc`, module version
`v0.0.99-0.20261231063734-73dd9f0e3f0a`. A consumer importing one of the removed
packages can keep its historical pin until its storage implementation is ready.
The provider must verify its own installer, retained data and locking; the
external example supplies no guarantees about a concrete database.

## Compose and verify a provider

Use `runtimecore.NewRuntime` with `Scheduler`, `ChapterProvider`, `SchemaStore`,
and `configuration.Store`. Keep `EncodedChapter.Payload` opaque and use
`EncodeChapter` and `DecodeChapter`. Use `ChapterService` for tagged append
semantics and perform publication and guarded views under the same storage
boundary as live authorization, lease validation and terminal state changes.
A view must hold consistent numbered and interlude bounds, and a failed write
must expose neither its receipt nor its attachments. The [chapter append
migration](MIGRATION-CHAPTER-APPEND.md#backend-implementers) explains the
lifecycle, authorization and retry behavior.

To verify the example against a published immutable revision instead of the
checkout, run `bash scripts/verify-chapter-provider.sh <version>`. The runner
uses a scratch module with `GOWORK=off`, no replacement, prints the resolved
revision and checksums, runs `go mod verify`, and tests with `-mod=readonly`.
With no argument it runs against the current checkout and does not qualify a
published pin.
