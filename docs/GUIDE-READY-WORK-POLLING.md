# Ready-work polling

Use `PollWork` to acquire work. If `LongPollUntil` is omitted or not in the
future, JobDB checks once without waiting. A future deadline waits for at least
one acquisition, as limited by the original request. With no acquisition it
returns empty at expiry or at the server's 30-second cap, whichever comes first.
Cancellation stops the wait. If expiry or cancellation interrupts an attempt to
fill the batch, already committed leases are still returned. A caller that
disconnects before reading the response relies on ordinary lease expiry and
recovery.

Use `ListJobs` with `AvailableRoutes` and `LongPollUntil` to wait for a matching
first page without reserving work. Do not supply a page token with a deadline.
Both tenant and project HTTP queries reject this combination, or a deadline
without nonempty `availableRoutes`, with HTTP 400. The ordinary filters and page
size still apply. Results can change before acquisition; listing never grants a
lease. For the next page, keep the filters and use the returned token without a
deadline. A remote client that receives HTTP 400 tries listing once without the new
field. A successful fallback disables the field for that client instance;
recreate the client to renegotiate after an upgrade. The result from a legacy
server can be immediate, so call sites that retry should pace those retries.

The worker uses a long wait when it has a single poll group. With several groups
it sweeps immediately and rotates short waits so one group cannot hold up the
others or reserve more local execution slots than are free. Immediate empty
responses are paced, including when an older server ignores the deadline.

## Phase A provider contract

- `runtimecore.Scheduler` is unchanged. Providers which do not implement
  `runtimecore.WorkHintSource` still get bounded acquisition and listing via
  fallback polling. That alone does not qualify as Phase A prompt wakeup support.
- Implement `SubscribeWorkHints(ctx)` to promptly register an advisory stream for
  the caller. Each subscription receives its own notifications; don't hand
  concurrent subscribers a single competing-consumer channel. Release resources
  when the context ends. A closed stream or failed subscription leaves polling
  active for the rest of the request.
- Emit `runtimecore.WorkHint{TenantID, Route, NotBefore}` only after a successful
  commit and without waiting for subscribers. `NotBefore` can be zero. At a
  minimum for Phase A, notify matching routes on submission and when dependency
  settlement releases a job on a dependent's route. Hints may be coalesced or
  dropped. They only cause a recheck: filters, ordering and atomic acquisition
  remain the scheduler's responsibility. Phase A requires only same-instance
  hints, not a cross-instance relay.
- `NextEligibleAt(ctx, tenantID, routes, now)` can return `ok=false`. Delayed
  availability, expired dependency waits, and due alternate routes must still
  work on a safety recheck while the request is open. The normal safety interval
  is five seconds; providers with no stream use a 250-millisecond fallback.
  For Phase B, implement the read-only eligibility query so a wait starting
  **after** those writes can arm a timer from durable state. It may return a
  conservative transition time: only the subsequent acquisition decides if a
  job is ready.

## Run the gates from pgjobdb

After JobDB lands, pin the **merged** commit from JobDB's merge receipt, not a
candidate or the pre-change baseline:

```sh
go get github.com/colony-2/jobdb@<landed-revision>
go list -m github.com/colony-2/jobdb
```

In pgjobdb's native provider test package, run the gate against the normal
core-composed provider (not an HTTP client). Adapt the fixture constructor to
use an isolated database, the standard cell setup, and cleanup:

```go
func TestReadyWorkPhaseA(t *testing.T) {
    runtimetest.RunLongPollConformance(t, runtimetest.Harness{
        Name: "pgjobdb",
        Capabilities: runtimetest.Capabilities{Leases: true, LongPoll: true},
        New: newIsolatedNativeFixture, // func(testing.TB) runtimetest.Fixture
    })
}
```

Run `go test -count=1 -v ./path/to/provider -run '^TestReadyWorkPhaseA$'` (with the
provider's usual database fixture setup and build tags, if any). A capability
left false skips the harness and is not a passing gate. The gate synchronizes
with the native/core wait loop and tests same-instance submit and dependency
wakeups independently of safety polling. The optional
`runtimetest.RunLongPollTimerConformance` gate establishes delayed work before
subscribing and disables both hint processing and safety rechecks during the
prompt-wakeup window. Neither Phase B nor a relay is needed to pin JobDB or pass
Phase A.
