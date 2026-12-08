# RestoreClock

RestoreClock proves that several dependent local data components can be restored to one consistent point. It registers a dependency graph, ingests snapshot and log evidence, chooses the latest common recoverable cut, replays the selected bytes into a fresh directory, reads the result independently, and verifies cross-component invariants and measured time-to-usable.

The repository uses only the Go standard library and local files. `go test ./...` runs the native unit and integration suite. `go run ./cmd/restoreclock -listen 127.0.0.1:8080 -data ./var` starts the HTTP service. The service exposes `/v1/registry`, `/v1/evidence`, `/v1/plans`, `/v1/runs`, `/v1/runs/{id}`, `/v1/runs/{id}/read`, and `/v1/runs/{id}/verify`.

Readback has two modes, both bound to the run's plan id. `GET /v1/runs/{id}/read` (or `?mode=strict`, the default) is strict: any component byte or sequence beyond the selected evidence bound fails the whole read, and this is the only view that may be verified or marked READY. `?mode=forensic` is for incident analysis: it returns only state at or before the plan cut, and lists each component's excluded post-cut sequences, row count and digest under `excluded`; deletes at or before the cut apply in sequence order, deletes after the cut never affect returned state. A forensic view is rejected by verification and can never produce READY.

Evidence payloads are newline-delimited JSON records. A snapshot contains full state at its timestamp; each following segment contains mutations with strictly increasing sequence numbers and timestamps. The demo adapters recognize `accounts`, `ledger`, and `catalog` records, but the coverage planner is component-neutral.

Restore directories are immutable per plan identity. Progress and component output use temp-file plus rename publication, so a reader never treats a half-written component as ready. Fault injection is an explicit interface used by tests; normal construction uses a no-op injector.

