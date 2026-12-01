# Phase 1 exit review — authoritative transaction foundation

Status: Complete  
Reviewed: 2026-12-01  
Branch: `refactor_semantic`  
Baseline before the uncommitted Phase 1 tranche: `ba95b3dd12e83ca6ecfc3cde0eb9bd91fd8df89a`

## Exit decision

Phase 1 satisfies the Technical Design Baseline 2.0 requirements for the graph-pilot authoritative consistency-domain transaction. Existing graph APIs remain unchanged. Phase 2 may build on this substrate after the Phase 1 changes are committed and synchronized.

No destructive Compose or k3d scenario was run. Those runs remain separately approval-bound.

## Implemented boundary

- Graph-store manifest and checkpoints advance to version 2 with a journal record family and backward readers for version 1.
- Hidden `KPREP1` family records carry transaction/command identity, family, ordinal, logical length and SHA-256.
- One checksummed commit record binds graph records, the authoritative `ChangeBatch`, revision continuity and optional idempotency metadata.
- Validation occurs before revision allocation. Rejected commands consume no revision; command/transaction replay returns the committed revision.
- Direct, local-WAL and Raft graph execution converge on `applyGraphCommitRecordCommand` and persist the same authoritative transaction/journal state.
- Recovery validates all referenced committed records, ignores uncommitted prepared records and fails store open on missing or corrupt committed state.
- Standalone JSONL graph journals remain compatibility input only; authoritative transaction batches win by `(space, domain, revision)`.
- Snapshot version 5 includes graph state, visible watermark, transaction identities and batches, transaction-log boundary, legacy journal boundary, idempotency, applied commands and consumer cursors.
- Restore validates the complete snapshot before replacement and reconstructs each domain in a staging store before publishing it.
- Raft compaction remains downstream of successful state-machine snapshot creation; executable coverage proves snapshot failure does not compact.
- Transaction and snapshot fault points are instance-scoped and disabled for nil/zero configuration.

## Executable evidence

Primary tests are in:

- `internal/graph/storage/transaction_test.go`
- `internal/graph/storage/transaction_corruption_test.go`
- `internal/graph/journal/committed_iterator_test.go`
- `internal/graph/service/phase1_transaction_test.go`
- `internal/graph/service/raft_test.go`
- `internal/clustering/consensus/snapshot_test.go`

They cover:

- no revision allocation for rejected transactions;
- replay at the original revision;
- append, sync, commit and watermark fault boundaries;
- recovery after durable commit and failure before publication;
- committed-record corruption and missing-family fail-closed behavior;
- invisibility of corrupt uncommitted payloads;
- direct/WAL/Raft equivalence;
- snapshot completeness, validation, staged restore and replay;
- acknowledged three-node graph commit plus `ChangeBatch` survival across leader loss;
- no Raft compaction after failed snapshot creation.

## Validation

Required non-destructive validation:

```text
GOWORK=off go test ./internal/graph/storage ./internal/graph/journal ./internal/graph/service ./internal/clustering/consensus ./internal/projection ./internal/daemon/app ./internal/graph/notification
GOWORK=off make test
git diff --check
```

The serial repository validation is authoritative for exit because it covers all packages and avoids the repository's documented concurrent multi-package Raft election flakiness. A concurrent broad lexical/semantic run reproduced the pre-existing no-leader/non-local-leader test behavior; isolated Phase 1 graph, consensus, automation and failover coverage remained green.

## Migration and safety outcome

Existing graph stores remain readable. Legacy transaction order is synthesized into domain transaction order without interpreting Raft indexes as public revisions. Legacy transaction snapshots retain their transaction identity and logical batch, then become fully authoritative records when installed from a version 5 snapshot.

Unknown formats, revision discontinuity, checksum mismatch, invalid snapshot boundaries or missing committed family records fail closed. Phase 1 adds no automatic reset, destructive repair, vector-format migration, retrieval API or full MVCC behavior.
