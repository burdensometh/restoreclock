# RestoreClock

RestoreClock proves that several dependent local data components can be restored to one consistent point. It registers a dependency graph, ingests snapshot and log evidence, chooses the latest common recoverable cut, replays the selected bytes into a fresh directory, reads the result independently, and verifies cross-component invariants and measured time-to-usable.

The repository uses only the Go standard library and local files. `go test ./...` runs the native unit and integration suite. `go run ./cmd/restoreclock -listen 127.0.0.1:8080 -data ./var` starts the HTTP service. The service exposes `/v1/registry`, `/v1/evidence`, `/v1/plans`, `/v1/runs`, `/v1/runs/{id}`, `/v1/runs/{id}/verify`, `/v1/runs/{id}/resume`, `POST /v1/runs/{id}/extend`, and `GET /v1/runs/{id}/changes?base={baseRunID}`.

Evidence payloads are newline-delimited JSON records. A snapshot contains full state at its timestamp; each following segment contains mutations with strictly increasing sequence numbers and timestamps. The demo adapters recognize `accounts`, `ledger`, and `catalog` records, but the coverage planner is component-neutral.

Restore directories are immutable per plan identity. Progress and component output use temp-file plus rename publication, so a reader never treats a half-written component as ready. Fault injection is an explicit interface used by tests; normal construction uses a no-op injector.

## Incremental extension to a later cut

A drill may complete against an early, safe cut while on-call needs the same run advanced to a later cut. `POST /v1/runs/{id}/extend` (Idempotency-Key required) takes a **verified** run as the input to a new run and each component consumes only the continuous log segments after the base cut; the original snapshot and every base-era segment are reused rather than replayed.

Extension safety is enforced by a read-only preflight that runs before any run directory is created. The extension is rejected and the old result is preserved when:

- the base run is not `VERIFIED`, or its on-disk component output no longer matches the committed digest;
- the registry source changed between plans — generation or identity, where identity covers topology and barrier membership;
- the component snapshot, or any segment selected by the base plan, changed identity or digest, so the plans do not share one history;
- the first new segment does not begin at the base `last_seq + 1`, i.e. a log is missing and the chain is not continuous;
- a tail payload is missing or its digest no longer matches the plan.

Rejected extensions return HTTP 409 and never publish a byte. An extension run writes its own run directory and journal entry (`base_run_id` links it to the input run), so the verified base stays untouched. Retries use the same resume machinery as ordinary runs: committed components are skipped via their progress checkpoint, and tail replay enforces an exact `base+1, base+2, …` sequence, so a retry can neither duplicate nor skip a record. An extension's component output is byte-identical to a full replay from the original snapshot through the new cut; the integration suite asserts this against an independent full-replay oracle.

`GET /v1/runs/{id}/changes?base={baseRunID}` reads both published directories independently and returns the semantic change set between the cuts plus per-component sequence high-water marks.

