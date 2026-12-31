# Pinned retirement retry capture

`retirement-response-loss.sql` and `retirement-response-loss.json` are the store
and request transcript from a detached run of `retirement_capture.go.txt` against
JobDB `96420cb21738e6702dca0b9d8afb622733a23a4e`. The transport stores the outgoing
request and the successful server response, closes the response, and returns an
error to the pinned SDK. The capture checks that the old runtime can read the
committed destination before advancing. The test converts a consistent backup
copy of this input and retries the original HTTP envelopes against the current
server without reconstructing them from new SDK types.

To reproduce the capture, copy `retirement_capture.go.txt` as `retirement_capture.go` into a clean checkout
of the pin (use the fixture source file as the Go build argument). Run the
resulting binary with a new database path and save stdout as the JSON transcript.
After it exits, dump that database with `sqlite3`; include `PRAGMA user_version=15`
before the dump, since `.dump` does not record the format marker. This fixture
stores its artifact inline, so no auxiliary blob files are needed.
