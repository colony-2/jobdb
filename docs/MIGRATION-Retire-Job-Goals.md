# Retire JobDB goals in SQLite

SQLite format 17 serves exact-job operations and adds retry-safe job creation.
It does not purge historical goal rows or failure bytes. Earlier JobDB binaries
cannot serve format 17. The supported format-16 retired-goal layout can use the
same offline workflow; it keeps its existing exact preparations and restart
sources. Other layouts claiming format 16 are rejected without conversion.

1. Run the read-only preflight: `jobdb sqlite check-retire-goals --db /path/to/jobs.db`.
   Resolve reported goal-dependent waits and unfinished preparations or handoffs
   on the old runtime. Do not cancel or retarget them as part of conversion.
2. Stop all writers and their supervisors. Take a consistent, separate SQLite
   backup of the stopped source and preserve associated artifact storage. Run
   preflight again. Do not use a copy of the SQLite main file alone when there
   may be committed transactions in its WAL.
3. Run `jobdb sqlite retire-goals --db /path/to/jobs.db --backup /path/to/backup.db --writers-stopped`.
   This rechecks the file and preflight and compares the backup contents under
   the exclusive retirement lock. It does not make the backup or stop writers.
4. Verify the report's `committedFormat` is 17, retained job and chapter reads, and
   pending exact waits before restarting writers. To roll back, stop writers and
   restore the consistent backup and any associated storage; do not change the
   format marker to force an old runtime to open the converted database.

Formats 11–14 pass through the pinned format-15 converter before retirement.
Formats 15 and 16 upgrade to format 17 without an intermediate commit.
For formats 11–12, that first stage reports removed secondary associations and
their future completion effects and can add `MIGRATED_GOAL_FAILURE` jobs. The
retirement stage does not repeat those changes. If interrupted after format 15
commits, retain the original backup for rollback. To resume, take a fresh,
consistent backup of the now-format-15 source and run retirement against that
matching backup. A stale backup is not sufficient.

## Consumer pairing

Use the exact job key for direct job reads, replay and dependency waits. An
explicitly supersession-following recipe wait is separate from an exact read.
An ordinary retry needs its explicit destination ID; for an independent restart,
use its original destination ID or restart request ID. Do not strip retired
goal options and resubmit as ordinary work. Dependency history omits legacy goal
details, and job detail exposes an immediate restart source only when both jobs
are readable. Lease parentage and supersession are not restart provenance.

The c2j compatibility boundary is `394626726edafcf8205cca6ab6ff11934c9e8cfc`.
Updating a fixture at that boundary is not production adoption. Before pairing
c2j with the retired server, Root must require a c2j build and rejection and
exact-wait checks against the published JobDB pin, and confirm that production
c2j has adopted the exact-job contract. JobDB does not perform that adoption.

## PostgreSQL provider handoff

The provider must reject obsolete selectors and filters before preparation,
receipt lookup or publication, even on retries. Exact dependency reads must
authorize and redact before counting visible page slots. Preserve saved failure
bytes and frozen exact producers without decoding old goal failures as exact
dependency failures. Publish the immediate restart source in the same transaction
as the destination; project it only in detail after authorizing both endpoints.
Shared runtime passes that key in `CreateJobRequest.RestartSource`; adapters
return it in `StoredJob.RestartSource` and must not return hidden sources from
the exact `Scheduler.GetJob` lookup used for projection.
Use the committed restart evidence, not lease parentage or supersession, for any
backfill. Keep direct reads and waits on the named job.

Use the shared consumer checks in `pkg/jobdb/runtime/remote/consumer_retirement_test.go`
and `pkg/jobdb/runtime/remote/exact_wait_permission_test.go` as provider conformance
fixtures. The captured retry transcript in `pkg/jobdb/runtime/remote/testdata/`
tests compatible old encodings; the format-15 committed chain in
`pkg/jobdb/runtime/sqlite/testdata/retirement-format-15-restarts.sql` tests immediate
source identity with a distinct lease parent. `TestRetireGoalsPinnedScopedRestart`
commits a scoped restart with the pinned old runtime, resolves its fork from the
retained source history rather than the raw request ordinal, and retries the
original request after conversion. PostgreSQL needs its own migration, locking
and restore fixtures; the SQLite conversion is not a PostgreSQL procedure.
