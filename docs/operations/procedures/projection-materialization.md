# Projection and derived-data materialization

MycelDB projections are derived from authoritative graph and catalog state.
Phase 12 removes obsolete semantic/search adapters but does not remove the
persisted readers, recovery records or startup fences required to recognize old
state safely.

## Ownership

- graph and catalog commits own authoritative state;
- embedding generation owns durable stored embeddings;
- index workers own vector index generations;
- lexical workers own lexical derived generations;
- `AdminRetrievalMaintenanceService` owns qualified maintenance operations;
- `AdminRetrievalStorageService` owns read-only inventory and guarded plans.

No deterministic Raft apply path may invoke a provider or wait for physical
maintenance.

## Readiness workflow

1. Identify the exact embedding definition, index and Search Profile versions.
2. Inspect the authoritative graph revision.
3. Inspect projection/read-view evidence for the requested retrieval path.
4. If derived state is unavailable, validate a maintenance action.
5. Start the qualified operation and watch or poll its durable state.
6. Re-run retrieval only after the daemon reports terminal success and current
   searchable revision evidence.

## Recovery

- replay and restart must preserve deterministic ordering;
- clustered maintenance operation identity and state are stored in the authoritative domain catalog, so follower start/get/list requests resolve through the partition leader;
- a running operation is fenced when its owning node, Raft term, or daemon epoch changes and becomes explicit `MAINTENANCE_LEADER_CHANGED` evidence; the same idempotency key returns that durable operation rather than launching another worker;
- retry is an explicit operator action after the partition has a stable leader; the new attempt is fenced separately from the prior worker;
- do not start or retry clustered maintenance during a mixed-version rolling upgrade; wait until every voter of the partition runs a version that preserves the authoritative maintenance catalog;
- interrupted legacy node-local maintenance becomes explicit `DAEMON_RESTARTED` evidence;
- retries reconstruct only a qualified operation owner;
- corrupt or unknown derived storage fails closed;
- operators must not repair projection files directly.

## Compatibility boundary

Legacy semantic/vector readers and record handlers remain where needed for
inspection, restore and startup fencing. Their presence does not re-enable the
removed public services. Ambiguous archive, authoritative embedding reset and
silent deletion remain unsupported.

## Related docs

- [Lexical retrieval operations](lexical-search.md)
- [Retrieval projection readiness](semantic-projection-readiness.md)
- [Phase 12 removal plan](../../implementation/unreleased/semantic-refactoring/phase-12-obsolete-semantic-surface-removal-implementation-plan.md)
