# RestoreClock

RestoreClock proves that several dependent local data components can be restored to one consistent point. It registers a dependency graph, ingests snapshot and log evidence, chooses the latest common recoverable cut, replays the selected bytes into a fresh directory, reads the result independently, and verifies cross-component invariants and measured time-to-usable.

The repository uses only the Go standard library and local files. `go test ./...` runs the native unit and integration suite. `go run ./cmd/restoreclock -listen 127.0.0.1:8080 -data ./var` starts the HTTP service. The service exposes `/v1/registry`, `/v1/evidence`, `/v1/plans`, `/v1/runs`, `/v1/runs/{id}`, and `/v1/runs/{id}/verify`.

Evidence payloads are newline-delimited JSON records. A snapshot contains full state at its timestamp; each following segment contains mutations with strictly increasing sequence numbers and timestamps. The demo adapters recognize `accounts`, `ledger`, and `catalog` records, but the coverage planner is component-neutral.

Restore directories are immutable per plan identity. Progress and component output use temp-file plus rename publication, so a reader never treats a half-written component as ready. Fault injection is an explicit interface used by tests; normal construction uses a no-op injector.


## Attempt timing

A run records an append-only ledger of `attempts`: each entry is one contiguous
span in which a process actually executed the restore. Attempt markers come from
the host's monotonic clock (`CLOCK_MONOTONIC`, tagged with the boot epoch), so
within an epoch they never decrease across a restart; wall-clock `started_at`/
`ended_at` are kept for audit only and are never used for arithmetic. A run's
measured time (`run_nanos`, reported as the frozen `usable_nanos`) is the sum of
the closed RUNNING spans, so the period during which an operator replaces
evidence between attempts adds nothing to it. An attempt whose owning process
died is closed at the last marker that process had committed and flagged
`abandoned`; a restarted clock that reads below the committed floor is refused
rather than allowed to write a negative or replayed interval. One attempt lock
(`attempt.lock`, owner PID plus process start marker) admits a single active
attempt per run, and `usable_at`/`usable_nanos` are frozen once verification
passes and returned unchanged by every later query.
