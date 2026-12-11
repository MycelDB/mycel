# Phase 2 exit review: MVCC, canonical data and dependencies

Status: Approved

Reviewed: 2026-12-01

Authority: [`docs/design/semantic-refactoring.md`](../../../design/semantic-refactoring.md), Technical Design Baseline 2.0

## Decision

Phase 2 is implementation-complete and approved to exit. The public common contracts, generated bindings, daemon, Go SDK, Rust SDK, Console and Mycel Lab fixtures are aligned. Existing graph and search behavior remains operational, and Phase 2 does not register `DerivedDataService`, replacement retrieval RPCs, replacement vector storage, embedding catalogs or full lexical replacement.

No destructive Compose or k3d qualification was run. Those scenarios remain separately approval-bound.

## Implemented evidence

- Public domain revisions, exclusive read contexts, opaque security evidence, compatibility discovery, common operation models and structured errors are defined in `mycel-api` and generated into the daemon and both SDKs.
- Public data revisions are domain transaction revisions; retained Raft indexes are diagnostics only.
- Stable entity-type, field and declared edge-field UUID identities survive explicit renames and reject ambiguous bindings. Existing schemas receive deterministic persisted bootstrap identities.
- Canonical graph values and field-level data revisions support independent-write merge, overlapping-write conflict and create-then-update transactions.
- Append-only MVCC histories survive checkpoint reopen and graph Raft snapshot restore. Checkpoint format 3 and graph snapshot format 7 preserve retention watermarks; older supported formats remain readable.
- Read-only snapshots have a fixed two-minute lease. Exact historical reads validate the persistent retention watermark and return structured `SNAPSHOT_EXPIRED`/`NEW_IDENTITY` failures when required versions are unavailable.
- MVCC reclamation retains the configured fifteen-minute historical window, at least 10,000 recent revisions by default, and every older revision pinned by a live read-only transaction. Reclamation keeps one pre-watermark entity anchor and rebuilds retained historical indexes.
- Principal, auth-session, space and domain security state uses persisted monotonic nonzero revisions. Reads acquire/evaluate/re-read the complete tuple, and revision witnesses validate it again before commit.
- Semantic authorization mutations carry a deterministic target revision in the authoritative WAL/Raft command. Replay applies the same target instead of incrementing twice; rejected commands do not advance it.
- Current graph security invalidation and permanent erasure are authoritative change-batch mutations. They override every pinned data snapshot, invalidate dependent representations, survive restart/checkpoint/snapshot, participate in the read security barrier, and prevent erased identity reuse.
- Generic dependencies are recorded with authoritative graph transactions, rebuilt from committed change batches, enforce bounded fan-out and cycle rejection, invalidate transitively and reject stale source publication.
- Transaction-aware lexical and semantic execution rejects every read-write transaction, including an empty overlay, before query engine, index, provider, budget or mutation effects. Explain remains side-effect-free. Replacement vector/profile RPCs are not registered in Phase 2.
- Go and Rust SDKs expose string-safe revisions, read-context builders, compatibility, structured errors, opaque security evidence and opaque resumable operation cursors. Console compatibility negotiation, branded opaque values and structured Tauri error fields are aligned. Mycel Lab carries a non-destructive Phase 2 contract fixture.

## Recovery and compatibility findings

- Existing string-keyed graph records remain readable; new canonical identity-keyed extensions are append-only.
- Missing or corrupt committed MVCC/history proof fails closed with `ErrInvalidRecord`.
- Security-erasure tombstones are outside ordinary MVCC reclamation and cannot be cleared.
- Snapshot restore validates first, reconstructs into staging and atomically publishes one complete graph, transaction, journal, dependency, idempotency, history, retention and security watermark.
- Authenticated compatibility discovery returns contract `myceldb-semantic-refactoring-2.0` without topology, credential, provider-body, raw-vector or inventory disclosure.

## Validation

The final non-destructive validation set passed:

```text
make -C mycel-api format
make -C mycel-api test
MYCEL_API_ROOT=../mycel-api ./mycel/scripts/generate-proto.sh
MYCEL_API_ROOT=../mycel-api ./mycel-go-sdk/scripts/generate-proto.sh
MYCEL_API_ROOT=../mycel-api make -C mycel-rust-sdk generate

cd mycel && GOWORK=off make test
cd mycel-go-sdk && GOWORK=off go test ./...
cd mycel-rust-sdk && cargo test -p mycel-sdk --lib   # 31 tests
cd mycel-console && npx tsc --noEmit
cd mycel-console/src-tauri && cargo check
cd mycel-lab && GOWORK=off make test

git diff --check   # all six repositories
```

The previously observed broad semantic Raft failures were election-test instability. Multi-node semantic tests now use a less aggressive election timeout and pass repeated focused runs plus the final serial Mycel test target.

## Exit conditions

- [x] Public contracts and generated bindings are synchronized in repository order.
- [x] Stable schema identities and canonical values are persisted without breaking existing reads.
- [x] MVCC histories, data revisions, retention watermarks and security overlays survive recovery and snapshot restore.
- [x] Security evidence is monotonic, opaque, current and replay-stable.
- [x] Dependency publication and invalidation are authoritative and atomic with graph commits.
- [x] Transaction-local retrieval fails before side effects on every transaction-aware Phase 2 path.
- [x] SDK, Console and Lab Phase 2 contracts are aligned.
- [x] Final non-destructive validation is green.
- [x] No destructive qualification was performed without approval.
