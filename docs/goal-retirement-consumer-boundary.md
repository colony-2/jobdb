# Goal retirement: consumer pairing gate

The JobDB consumer boundary for this change is c2j revision
`394626726edafcf8205cca6ab6ff11934c9e8cfc`. A passing JobDB fixture is not a
c2j production build. Updating `internal/consumerfixture` alone is insufficient:
the c2j recipe dependency and execution wait paths also need to consume exact
responses. Existing permissions code may still use the rejection-only errors.

Before pairing c2j with the retired server, Root must require a production c2j
build against the verified published JobDB pin and run rejection and exact-wait
checks against that pin. In particular, verify no destination disclosure on
obsolete retries, authorized and denied dependency reads and paging, and the
difference between direct wait on the named job and an explicitly authorized
supersession-following recipe wait. Do not substitute a local Go module
replacement for the published-pin check. JobDB does not perform c2j adoption or
production cutover.

The pgjobdb handoff needs the final exact scheduler and read contracts, typed
error and wire fixtures, compatible receipt cases, historical data projection,
and immediate restart-source validation and visibility fixtures. SQLite's
conversion and restore tests are not PostgreSQL implementation or data
migration evidence.
