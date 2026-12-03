# Phase 3D schema planning and distributed backfill exit qualification

Status: **qualified for transition to Tranche 3E**

This review covers the Phase 3D schema planning, global usage-claim coordination,
domain-catalog publication, dynamic-field promotion, and durable backfill worker.
It does not qualify the Phase 4 physical embedding/vector executor and does not
constitute the full Phase 3 exit review.

## Qualified invariants

- `PlanSchema` remains side-effect free and captures exact immutable dependency
  identities and structural fingerprints.
- Global embedding-type claims are reserved before the partition commit. Local
  `BOUND`, `ABANDONED`, and `DELETED` evidence is authoritative for subsequent
  reconciliation.
- Claim reconciliation runs from the authoritative root leader even when the
  system-Raft and partition-Raft leaders are on different nodes. Locally applied
  system state is scheduling evidence only; system-Raft apply revalidates every
  reconciliation mutation.
- Lost bind and release acknowledgements converge after system and partition
  leader failover. Missing or contradictory roots become durable `UNRESOLVED`
  fences and continue blocking retirement across restart.
- Backfill actions use bounded owner/generation leases. Heartbeats, checkpoints,
  completion, and failure are fenced by the exact generation, and workers do not
  checkpoint after losing partition leadership.
- A crash after a graph promotion commit but before its backfill checkpoint is
  safe: the lease expires, a new leader reclaims it, the fixed-snapshot scan is
  replayed idempotently, and stable canonical node/edge references are preserved.
- Schema Raft apply persists intent and progress only. Scans and graph writes run
  asynchronously through ordinary graph transactions; provider and physical
  vector/index work do not run in deterministic apply.
- Embedding backfill actions remain durable `PENDING` intent until the Phase 4
  physical executor exists.

## Executable evidence

Primary tests:

- `internal/daemon/app/phase3d_exit_qualification_test.go`
  - split system/partition leader claim reconciliation;
  - bind and release acknowledgement recovery;
  - unresolved retirement fence restart persistence;
  - crash after graph commit, lease expiry, reclaim, idempotent completion, and
    restart persistence.
- `internal/schema/service/backfill_worker_test.go`
  - heartbeat renewal, leadership-loss checkpoint fencing, checkpoint progress,
    completion, lease expiry, reclaim, and stale-worker rejection.
- `internal/daemon/app/schema_backfill_test.go`
  - fixed two-minute snapshot leases and canonical node/edge promotion.
- `internal/catalog/service/claim_reconciler_test.go`
  - transient unavailability, bind/release repair, contradictory roots, missing
    roots, and retirement blocking.
- `internal/daemon/app/phase_d_integration_test.go`
  - multi-node domain authority, schema replay, lease convergence, failover, and
    restart persistence.

Qualification commands:

```text
GOWORK=off make test
GOWORK=off make test-phase-d
GOWORK=off make docs-check
git diff --check
```

## Deferred work

- Physical embedding-set/vector backfill execution begins in Phase 4.
- Destructive Compose and k3d disruption qualification remains separately
  approval-bound and was not required or executed for this non-destructive
  tranche exit.
- Tranche 3E retains managed inference attempt reconciliation, provider
  lost-response/failover evidence, watch resume, and deterministic legacy
  resource migration.

## Verdict

Phase 3D satisfies its non-destructive implementation and distributed correctness
gates. Work may proceed to Tranche 3E while the Phase 4 physical executor and the
full Phase 3 cross-repository exit review remain explicitly deferred.
