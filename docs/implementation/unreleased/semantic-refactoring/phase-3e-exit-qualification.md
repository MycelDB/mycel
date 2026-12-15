# Phase 3E managed inference control-plane exit qualification

Status: **qualified for transition to Tranche 3F**

This review covers the authoritative managed inference control plane, scheduled
attempt reconciliation, deterministic route failover, provider lost-response
handling, reconnectable attempt cursors, and deterministic migration of
unambiguous legacy inference catalog resources. It does not qualify the Phase 4
physical embedding/vector executor and does not constitute the full Phase 3
cross-repository exit review.

## Qualified invariants

- Attempt admission atomically pins the exact profile, route, authorization,
  credential/grant, budget and price contracts before provider access.
- A durable provider-start fence precedes secret decryption and provider calls.
  Re-execution after leader failover observes the fence and cannot issue a
  duplicate provider call.
- A scheduled runtime reconciler runs only on the local system-Raft leader.
  Expired pre-start reservations become known `FAILED` attempts; expired
  post-start attempts become conservative `AMBIGUOUS` attempts and retain their
  reservation.
- Known provider failure selects the configured failover target by exact priority.
  Profile and budget retry limits remain authoritative and deterministic.
- Lost terminal-publication responses replay through the deterministic completion
  command without advancing the control-plane revision or attempt event sequence.
- Attempt watch cursors resume across system-leader failover and process restart.
  Wrong-scope and expired cursors fail closed.
- Authoritative attempt events contain sanitized evidence only. Prompts, source
  text, provider response bodies, raw vectors and credential material are not
  persisted.
- Legacy endpoint, non-embedding model and capability resources migrate to stable
  deterministic version-one identities only when their complete replacement
  contracts are unambiguous. Migration is idempotent across replay and restart and
  retains the legacy source records.
- Legacy embedding models without exact embedding-type fingerprints, credentials
  without reusable secret-version contracts, mutable profile/grant/policy aliases,
  old budget/usage evidence and conflicting deterministic targets are explicit
  `FAILED_PRECONDITION` blockers. The migration performs no partial replacement
  writes when any blocker exists.
- Standalone daemon startup runs the deterministic legacy inference migration after
  WAL recovery. Clustered migration remains system-leader coordinated through the
  same authority; deterministic apply performs no provider or remote calls.

## Executable evidence

Primary tests:

- `internal/daemon/app/phase3e_exit_qualification_test.go`
  - system-leader-only legacy migration and follower convergence;
  - one provider call followed by terminal-publication loss;
  - duplicate-execution suppression after system-leader failover;
  - scheduled ambiguous reconciliation and sanitized evidence;
  - watch cursor resume across failover and restart;
  - deterministic primary failure to configured failover target;
  - retry-budget exhaustion, terminal replay and revision stability;
  - multi-node convergence and restart persistence.
- `internal/inference/service/attempt_reconciler_test.go`
  - scheduled expired-reservation finalization and idempotent subsequent passes.
- `internal/inference/service/legacy_migration_test.go`
  - deterministic endpoint/model/capability version-one migration;
  - replay and restart stability;
  - fail-closed ambiguous embedding-model handling before any partial write.
- Existing managed inference suites under `internal/inference/service` and
  `internal/daemon/api/admin`
  - exact contracts, encrypted credentials, authorization revisions, budget and
    price accounting, provider-start fencing, duplicate suppression, snapshots and
    sanitized API mappings.

Qualification commands:

```text
GOWORK=off go test ./internal/inference/... ./internal/daemon/api/admin ./internal/daemon/app -count=1
GOWORK=off make test
GOWORK=off make test-phase-d
GOWORK=off make docs-check
git diff --check
```

## Deferred work

- Tranche 3F completes Go/Rust SDK, Console and Mycel Lab management and
  qualification surfaces and the cross-repository Phase 3 exit review.
- Physical embedding generation, replacement vector storage and embedding
  backfill execution begin in Phase 4.
- Destructive Compose and k3d disruption qualification remains separately
  approval-bound and was not required or executed for this non-destructive
  tranche exit.

## Verdict

Phase 3E satisfies its non-destructive managed inference correctness, recovery,
failover, watch-resume and deterministic migration gates. Work may proceed to
Tranche 3F while Phase 4 physical execution and the full Phase 3 cross-repository
exit review remain explicitly deferred.
