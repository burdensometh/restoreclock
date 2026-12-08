# RestoreClock

RestoreClock proves that several dependent local data components can be restored to one consistent point. It registers a dependency graph, ingests snapshot and log evidence, chooses the latest common recoverable cut, replays the selected bytes into a fresh directory, reads the result independently, and verifies cross-component invariants and measured time-to-usable.

The repository uses only the Go standard library and local files. `go test ./...` runs the native unit and integration suite. `go run ./cmd/restoreclock -listen 127.0.0.1:8080 -data ./var` starts the HTTP service. The service exposes `/v1/registry`, `/v1/evidence`, `/v1/plans`, `/v1/runs`, `/v1/runs/{id}`, `/v1/runs/{id}/resume`, and `/v1/runs/{id}/verify` (POST runs a verification attempt; GET returns the verification contract).

Evidence payloads are newline-delimited JSON records. A snapshot contains full state at its timestamp; each following segment contains mutations with strictly increasing sequence numbers and timestamps. The demo adapters recognize `accounts`, `ledger`, and `catalog` records, but the coverage planner is component-neutral.

Restore directories are immutable per plan identity. Progress and component output use temp-file plus rename publication, so a reader never treats a half-written component as ready. Fault injection is an explicit interface used by tests; normal construction uses a no-op injector.

## Verification state contract

A completed restore starts at `RESTORED` with `verification.state = "UNVERIFIED"`. Every verification evaluation produces an immutable, content-addressed report (`<data>/reports/<run>/<report-id>.json`) and one append-only attempt record in `<data>/reports/<run>/attempts.json` (`att-000001`, …). The run journal (`<data>/runs/<run>/run.json`) carries the projected latest conclusion in `verification`:

- `UNVERIFIED` — no attempt has been recorded yet; `ready` is false and the run status stays `RESTORED`.
- `FAILED` — the latest conclusion proved an inconsistency; `ready` is false and the run status is `RESTORED`, never `READY`.
- `PASSED` — the latest conclusion passed; the run status advances to `READY` and `verification.ready` is true.

Each attempt is independent and append-only: a later passing re-verification adds a new attempt and report and never modifies or deletes earlier reports. Repeating `POST /v1/runs/{id}/verify` against the same readback view reuses the conclusion already recorded for that view fingerprint (the same report ID is returned and no duplicate attempt is appended). `GET /v1/runs/{id}/verify` returns the projected contract, the full attempt history, and the latest report; `GET /v1/runs/{id}` returns the run with its `verification` block.

Recovery is deterministic. Publication order is report file → attempt ledger → run projection. On read, verify, contract fetch, or process startup (`Orchestrator.RecoverAll`), the store reconciles the report directory with the ledger: orphaned reports are backfilled as attempts in a stable order, and the latest attempt is projected onto the run journal. A process interrupted between report persistence and state advancement therefore converges to the same contract on restart without re-running verification.

