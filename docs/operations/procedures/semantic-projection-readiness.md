# Retrieval projection readiness

Phase 12 removed the legacy semantic rule, direct semantic-search and semantic
maintenance APIs. Readiness is now expressed through explicit replacement
resources and shared retrieval evidence.

## Resource readiness

Inspect the exact resources used by the workload:

- embedding definition and active version;
- inference profile and active version;
- exact vector index and generation;
- Search Profile and active version;
- inference credential, authorization and budget state;
- stored embedding generation mode and publication evidence.

A configured resource is not automatically ready. Require the daemon’s active
version, lifecycle, revision and readiness evidence.

## Runtime readiness

For retrieval requests, inspect:

- authoritative graph revision;
- selected read view and searchable revision;
- access-path evidence;
- profile/version identity;
- continuation and security-binding evidence;
- structured error reason when an access path is unavailable.

Query embeddings are synchronous and ephemeral. Stored managed generation is
asynchronous and durable; provider work must never run inside deterministic
Raft apply.

## Maintenance readiness

Use `AdminRetrievalMaintenanceService` for durable backfill, rebuild and
compaction operations. Interrupted operations become explicit terminal restart
evidence and are retried only through a qualified owner.

Use inference attempt and budget services for managed-generation diagnostics.
Do not use provider bodies, raw vectors, source text or query text as operational
evidence.

## Storage compatibility

Use `AdminRetrievalStorageService` for read-only inventory and guarded plans.
Unknown or ambiguous storage must fail closed. Archive, authoritative reset and
retained-volume destructive cutover remain approval-bound and unsupported in
the Phase 12 public-removal scope.

## Related docs

- [Lexical retrieval operations](lexical-search.md)
- [Phase 11 exit review](../../implementation/unreleased/semantic-refactoring/phase-11-exit-review.md)
- [Phase 12 removal plan](../../implementation/unreleased/semantic-refactoring/phase-12-obsolete-semantic-surface-removal-implementation-plan.md)
