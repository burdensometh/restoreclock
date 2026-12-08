# RestoreClock

RestoreClock proves that several dependent local data components can be restored to one consistent point. It registers a dependency graph, ingests snapshot and log evidence, chooses the latest common recoverable cut, replays the selected bytes into a fresh directory, reads the result independently, and verifies cross-component invariants and measured time-to-usable.

The repository uses only the Go standard library and local files. `go test ./...` runs the native unit and integration suite. `go run ./cmd/restoreclock -listen 127.0.0.1:8080 -data ./var` starts the HTTP service. The service exposes `/v1/registry`, `/v1/evidence`, `/v1/plans`, `/v1/runs`, `/v1/runs/{id}`, and `/v1/runs/{id}/verify`.

Evidence payloads are newline-delimited JSON records. A snapshot contains full state at its timestamp; each following segment contains mutations with strictly increasing sequence numbers and timestamps. The demo adapters recognize `accounts`, `ledger`, and `catalog` records, but the coverage planner is component-neutral.

A collection that touches several components is published as one evidence batch (`POST /v1/evidence/batches` with an `Idempotency-Key`). The store validates every member digest and registry generation, writes each revision, then atomically swaps a single head pointer; readers resolve all components through that one head, so a planner never sees a mixed set. Retrying the same key with the same content returns the original batch without advancing revisions, and reusing a key for different content conflicts. Plans record both the batch identity and a digest of the exact evidence revisions they were built from, so a failed batch leaves the previous plan and its revisions fully usable.


Restore directories are immutable per plan identity. Progress and component output use temp-file plus rename publication, so a reader never treats a half-written component as ready. Fault injection is an explicit interface used by tests; normal construction uses a no-op injector.

