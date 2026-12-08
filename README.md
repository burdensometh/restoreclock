# RestoreClock

RestoreClock proves that several dependent local data components can be restored to one consistent point. It registers a dependency graph, ingests snapshot and log evidence, chooses the latest common recoverable cut, replays the selected bytes into a fresh directory, reads the result independently, and verifies cross-component invariants and measured time-to-usable.

The repository uses only the Go standard library and local files. `go test ./...` runs the native unit and integration suite. `go run ./cmd/restoreclock -listen 127.0.0.1:8080 -data ./var` starts the HTTP service. The service exposes `/v1/registry`, `/v1/evidence`, `/v1/plans`, `/v1/runs`, `/v1/runs/{id}`, and `/v1/runs/{id}/verify`.

Evidence payloads are newline-delimited JSON records. A snapshot contains full state at its timestamp; each following segment contains mutations with strictly increasing sequence numbers and timestamps. The demo adapters recognize `accounts`, `ledger`, and `catalog` records, but the coverage planner is component-neutral.

Restore directories are immutable per plan identity. Progress and component output use temp-file plus rename publication, so a reader never treats a half-written component as ready. Fault injection is an explicit interface used by tests; normal construction uses a no-op injector.

## Append-only revision ledger

Evidence revisions used to live as scattered `<component>/000…NN.json` files whose `latest` was derived by taking the largest numeric file name. Revocation was a copied flag-bearing revision, and replacement/batch provenance had no verifiable lineage. The evidence store is now an append-only revision ledger:

- Every ledger record (`evidence.Entry`) binds its predecessor digest (`prev_digest`), an operation (`replace` or `revoke`), a reason, optional batch/source/actor/request provenance, and a self-sealing `record_digest` over its canonical JSON content. Records are stored as `<root>/evidence/<safe-component>/ledger/000…NN.json`, published with temp-file plus atomic rename.
- The derived index `<root>/evidence/<safe-component>/latest.json` is a pointer `{record_kind, seq, digest, evidence_revision}` that is only published after the referenced record is durably committed and only names a record that passes full-chain verification.
- Writes keep the baseline optimistic concurrency rule: `Put(expected, evidence)` / `Append(AppendRequest{ExpectedRevision, …})` require the caller's current revision and `evidence.Revision == current+1`; conflicts return `evidence.ErrRevisionConflict`. Replacement appends re-check every referenced payload digest (`evidence.ErrDigestMismatch`); a failed append never adds a record or moves the pointer. `Revoke(component, expected, reason)` appends an `revoke` record whose embedded evidence carries `revoked`/`revoke_reason`.
- **In-place compatibility:** the old numbered raw `ComponentEvidence` files remain exactly where the baseline wrote them and are never rewritten or moved. The scanner reads them as the legacy prefix of the unified chain (ordered by file number, validated with the same structural rules); the first new ledger record anchors its `prev_digest` to the last legacy file's content SHA-256. A store created by the new code therefore reads directories produced by the frozen baseline without migration.
- **Rebuild without identity change:** `Store.RebuildIndex(components...)` (and `POST /v1/evidence/rebuild`) rescans the unified chain and rewrites only `latest.json` pointers to the verified chain tail. It never touches record or legacy files, so the decoded evidence — and hence `ComponentEvidence.Identity()` and the planner's canonical plan ID — are unchanged. `Store.Inspect(ids)` is read-only and returns per-component `ComponentReport` with nodes, pointer status, and the first breakpoint.
- **Fault isolation:** each component's chain is scanned independently. A corrupt record, bad self digest, broken predecessor link, sequence gap, or invalid evidence stops that component's verification at its **first breakpoint**, returned as `*evidence.ChainBreakError` (sentinel `evidence.ErrChainBreak`) with position, kind, sequence, path, code, expected/actual digests, and detail. `Store.Latest` fails closed for the isolated component while `Latest`/`LatestAllChecked` keep serving every healthy component; `LatestAllChecked` returns `(healthy, broken, error)` and the orchestrator feeds breakpoints into `planner.BuildWithIssues`, producing a `422 no_common_cut` with an `evidence_chain_broken` reason naming the first break instead of failing the whole plan.

HTTP lineage surface (all JSON):

- `GET /v1/evidence` — ledger report for the registry's active components.
- `POST /v1/evidence` — append a `replace` record; accepts optional `reason` and `batch_id` (the `Idempotency-Key` is used as batch id when omitted); idempotent replay reuses the receipt and appends nothing.
- `GET /v1/evidence/{component}` and `GET /v1/evidence/{component}/ledger` — unified node lineage, pointer status, and first breakpoint.
- `POST /v1/evidence/{component}/revoke` — append a linked revocation with `{expected, reason}`.
- `POST /v1/evidence/rebuild` — rebuild latest pointers for all components (or `{"components":[...]}`).
