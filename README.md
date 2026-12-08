# RestoreClock

RestoreClock proves that several dependent local data components can be restored to one consistent point. It registers a dependency graph, ingests snapshot and log evidence, chooses the latest common recoverable cut, replays the selected bytes into a fresh directory, reads the result independently, and verifies cross-component invariants and measured time-to-usable.

The repository uses only the Go standard library and local files. `go test ./...` runs the native unit and integration suite. `go run ./cmd/restoreclock -listen 127.0.0.1:8080 -data ./var` starts the HTTP service. The service exposes `/v1/registry`, `/v1/evidence`, `/v1/closures`, `/v1/plans`, `/v1/runs`, `/v1/runs/{id}`, and `/v1/runs/{id}/verify`.

Evidence payloads are newline-delimited JSON records. A snapshot contains full state at its timestamp; each following segment contains mutations with strictly increasing sequence numbers and timestamps. The demo adapters recognize `accounts`, `ledger`, and `catalog` records, but the coverage planner is component-neutral.

Restore directories are immutable per plan identity. Progress and component output use temp-file plus rename publication, so a reader never treats a half-written component as ready. Fault injection is an explicit interface used by tests; normal construction uses a no-op injector.

## Scoped recovery closures

A night drill often needs one business closure (for example `billing`) without dragging unrelated components into the plan. Scoped recovery is a two-step, freeze-first workflow:

1. `POST /v1/closures` with `{"components": ["billing"]}` freezes the recovery closure. The builder adds every transitive upstream dependency and, whenever a member touches a transaction barrier, pulls in the barrier's whole member set so an atomic transaction is never split. The response is content-addressed and persisted; identical requests return the same frozen identity.
2. `POST /v1/plans` with `{"scope_id": "<closure id>"}` builds the common-cut plan using only closure members and only barriers fully contained in the closure. The plan records the closure identity and the frozen member set.

The frozen closure is the only authority downstream stages may use. The restore engine materializes exactly its members, the independent reader reads no other component, and the verifier checks order, coverage, references and barriers against the same frozen set. A plan whose freeze would split a barrier across the boundary is refused.

Unknown component ids are hard request errors. A **retired** component can never enter a new closure: requesting one returns an `exclusions` entry with the reason, and an all-retired request fails with `empty_scope`. Retired components stay readable through the runs that materialized them before retirement; the run and readback APIs do not remove historical output.

A bare `POST /v1/plans` with no body still produces the legacy whole-registry plan, so existing callers are unchanged.


