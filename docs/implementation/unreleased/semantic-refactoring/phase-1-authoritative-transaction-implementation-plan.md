# Phase 1 authoritative transaction implementation plan

Status: Complete (implementation and repository validation, 2026-12-01)  
Authority: [`docs/design/semantic-refactoring.md`](../../../design/semantic-refactoring.md), Technical Design Baseline 2.0, and ADR-SR-001/002

## Scope and invariants

Phase 1 introduces the authoritative transaction, domain revision, commit-log and logical-journal foundation for graph consistency domains. Existing graph APIs and observable graph behavior remain unchanged. This tranche does not introduce replacement vector storage, retrieval APIs, stable schema identities or full MVCC.

The implementation must preserve these invariants:

- successful non-replay graph commands allocate exactly one domain-local revision;
- rejected commands allocate none;
- replay of the same command/transaction identity returns the original revision;
- prepared graph and journal records are invisible until one checksummed commit record is durable;
- a durable commit whose referenced family record is missing or corrupt keeps the store unready;
- the visible watermark advances only after commit-log sync and publication of every referenced record;
- `ChangeBatch` is a journal-family record referenced by the same commit record, never an independently authoritative post-commit append;
- legacy Raft indexes are never imported as domain revisions;
- provider or other external calls are absent from deterministic apply and publication-critical sections.

## Implementation slices

### 1. Graph storage transaction format

Packages:

- `internal/graph/storage/segment.go`
- `internal/graph/storage/store.go`
- `internal/graph/storage/txn.go`
- `internal/graph/storage/checkpoint.go`

Changes:

- advance the graph-store manifest to a backward-readable format containing a journal record family;
- add versioned prepared-record envelopes with transaction ID, command ID, family, ordinal, logical length and SHA-256 checksum;
- add versioned transaction commit records with explicit revision, previous revision, prepared-record references, `ChangeBatch` reference and transaction checksum;
- persist one journal-family `ChangeBatch` record for every new transaction;
- expose committed transaction snapshots, logical batches and the visible watermark for service/snapshot adapters;
- retain readers for legacy graph records and legacy commit metadata.

### 2. Commit protocol, recovery and fault boundaries

Packages:

- `internal/graph/storage/txn.go`
- `internal/graph/storage/store.go`
- `internal/runtime/faultinject`

Commit order:

1. validate expected revision, revision fences, idempotency and command replay against committed state;
2. allocate the next domain revision;
3. append hidden prepared records for graph and journal families;
4. sync every participating family in deterministic order;
5. append and sync one authoritative commit record;
6. publish referenced records and advance the visible watermark.

Recovery scans the complete transaction log, validates revision continuity and transaction checksums, verifies every referenced prepared record and reconstructs committed command/revision and `ChangeBatch` indexes. Unreferenced prepared records remain invisible. Instance-scoped fault points are activated at family append/sync, commit append/sync, visible-watermark publication and committed-transaction recovery.

### 3. Single graph execution path and deterministic command envelope

Packages:

- `internal/graph/service/wal.go`
- `internal/graph/service/raft.go`
- `internal/graph/service/module.go`
- `internal/clustering/consensus`

Changes:

- version graph commit commands while accepting the legacy command schema;
- carry deterministic command/transaction identity and a leader-supplied commit timestamp in the command payload or enclosing Raft command;
- route Raft, direct and local-WAL graph commits through the same `applyGraphCommitRecord` storage path;
- compute the graph `ChangeBatch` before storage commit and attach it to the storage transaction;
- remove the independently authoritative post-apply graph-journal append from graph commit apply;
- preserve existing idempotency receipts and public graph commit results.

### 4. Committed transaction journal adapters

Packages:

- `internal/graph/journal`
- `internal/graph/service/module.go`
- `internal/projection`

Changes:

- expose revision-ordered iteration over committed transaction entries;
- translate authoritative graph `ChangeBatch` records into the existing compact journal entry contract used by lexical, semantic, automation and notification consumers;
- merge legacy standalone journal entries only as migration compatibility evidence, with authoritative transaction records winning on `(space, domain, revision)`;
- retain current consumer checkpoint and compaction APIs; Phase 1 does not compact authoritative transaction history.

### 5. Snapshot and restore

Packages:

- `internal/graph/service/raft_snapshot.go`
- `internal/clustering/consensus`

Changes:

- advance the graph partition snapshot format while accepting the previous version;
- include committed transaction identities/batches, visible watermark, graph state, journal boundary, idempotency state, consumer checkpoints and applied-command identities;
- restore a self-consistent transaction log through the snapshot watermark before publishing the restored store;
- keep Raft compaction dependent on successful creation/installation of this complete snapshot boundary.

## Test plan

### Storage unit and persistence tests

- prepared records are hidden without a commit record;
- commit records contain valid family references, `ChangeBatch` reference and transaction checksum;
- expected-revision and revision-fence rejection do not advance the visible watermark;
- same command identity replays at the original revision without duplicate graph/journal records;
- family append/sync and commit-append failure leave no visible partial state after reopen;
- commit-sync/watermark failure recovers the complete durable transaction or remains unavailable, never partial;
- missing/corrupt referenced graph or `ChangeBatch` records make `Open` fail;
- checkpoints plus transaction-tail replay reconstruct command and journal metadata.

### Graph service and Raft tests

- direct, WAL and Raft commits use the same apply path and produce the same journal entry;
- duplicate Raft apply and duplicate apply after snapshot restore preserve the original revision;
- snapshot restore preserves graph state, visible watermark, committed transaction batches, idempotency records, applied commands and journal cursors;
- existing graph-journal consumers continue to read ordered entries through compatibility adapters;
- three-node failover tests continue to prove acknowledged graph commits survive leader loss.

### Validation commands

Run focused packages first, followed by repository validation:

```sh
GOWORK=off go test ./internal/graph/storage ./internal/graph/journal ./internal/graph/service ./internal/clustering/consensus ./internal/projection
GOWORK=off go test ./internal/daemon/app ./internal/graph/notification
make test
git diff --check
```

Destructive Compose/k3d scenarios are not run without separate explicit approval.

## Implementation evidence

- Graph-store manifest/checkpoint version 2 adds the journal family while retaining version 1 readers.
- `KPREP1` prepared records and checksummed commit records bind graph records, one authoritative `ChangeBatch`, command/transaction identity, revision continuity and idempotency metadata.
- Direct, local-WAL and Raft graph commits converge on `applyGraphCommitRecordCommand`; an executable equivalence test compares their graph state, revision, transaction snapshots and journal output.
- Recovery validates every committed reference, ignores uncommitted prepared payloads, reconstructs replay indexes and fails closed on committed corruption.
- Snapshot version 5 captures complete transaction/journal/idempotency/applied-command/cursor watermarks, validates the full snapshot before replacement and builds each restored domain in a staging store before publication.
- Three-node failover coverage verifies acknowledged graph state and its authoritative `ChangeBatch` remain at one domain revision after leader loss and replay.
- Consensus coverage verifies a failed state-machine snapshot cannot compact the Raft log.
- No public protobuf, generated SDK or Console change is required by this internal foundation phase.

The reviewed evidence is recorded in
[`phase-1-exit-review.md`](phase-1-exit-review.md).

## Migration behavior

Existing graph-store transaction order is a provable local graph transaction sequence and remains readable as legacy committed history. New commits use the Phase 1 commit format. Existing standalone graph journal files are read only as compatibility/migration input and are merged behind authoritative committed `ChangeBatch` records. A snapshot installation may restate certified current graph state and committed journal boundaries into a new local transaction log without treating a Raft index as a domain revision.

If transaction revision continuity, commit checksum, family reference or journal correspondence cannot be validated, startup fails. Phase 1 adds no automatic reset or destructive repair path.
