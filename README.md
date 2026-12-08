# RestoreClock

RestoreClock proves that several dependent local data components can be restored to one consistent point. It registers a dependency graph, ingests snapshot and log evidence, chooses the latest common recoverable cut, replays the selected bytes into a fresh directory, reads the result independently, and verifies cross-component invariants and measured time-to-usable.

The repository uses only the Go standard library and local files. `go test ./...` runs the native unit and integration suite. `go run ./cmd/restoreclock -listen 127.0.0.1:8080 -data ./var` starts the HTTP service. The service exposes `/v1/registry`, `/v1/evidence`, `/v1/plans`, `/v1/runs`, `/v1/runs/{id}`, and `/v1/runs/{id}/verify`.

Evidence payloads are newline-delimited JSON records. A snapshot contains full state at its timestamp; each following segment contains mutations with strictly increasing sequence numbers and timestamps. The demo adapters recognize `accounts`, `ledger`, and `catalog` records, but the coverage planner is component-neutral.

Restore directories are immutable per plan identity. Progress and component output use temp-file plus rename publication, so a reader never treats a half-written component as ready. Fault injection is an explicit interface used by tests; normal construction uses a no-op injector.

## Migrating v1 state to v2

A v1 registry and v1 evidence records decode, but they cannot produce v2 planning material: the registry carries no barrier membership, and each evidence record declares only a final sequence and timestamp without the real segment boundaries behind them. `go run ./cmd/restoreclock-migrate -data ./var -mapping migration.json` performs the migration. The mapping is explicit operator input: it names the barrier membership and, per component, the original snapshot and segment entries to re-scan (relative paths resolve against the mapping file).

The migration re-scans sequence and time boundaries from those original entries instead of trusting declared totals, writes the new evidence revisions first, and switches the registry generation last. Every step is idempotent, so an interrupted run resumes from durable state — re-running the command is the resume procedure. Existing plans and runs keep their v1 identities and stay readable and resumable; the migration only adds revisions and a new generation. Coverage the v1 records declared but the original entries cannot substantiate is dropped from the new revisions and reported in the migration output rather than carried forward as verified, and the planner refuses to build new plans from unmigrated legacy evidence (`legacy_evidence` reason).

