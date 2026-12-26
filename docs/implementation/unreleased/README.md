# Unreleased Implementation Plans

This bucket contains only implementation plans that are genuinely future or not
yet assigned to a shipped minor release.

Historical plans and handoff reports that previously lived here were audited in
[mycel#135](https://github.com/MycelDB/mycel/issues/135) and moved into
minor-version buckets under `docs/implementation/`. See the
[reclassification audit](../reclassification-audit.md) for the Git evidence and
classification notes. Patch-release evidence is intentionally associated with
minor-version buckets such as `v0.7` or `v0.17`; this archive does not create
patch-version directories.

## Future / unassigned plans

- [Embedded vector engine architecture proposal](embedded-vector-engine-architecture.md) ([mycel#484](https://github.com/MycelDB/mycel/issues/484)) — proposed scoring, traversal and storage extraction with the existing graph transaction coordinator; not an implemented or released architecture.

- [AdminTemplateService and Mycel Console template UI implementation plan](admin-template-service-and-ui-implementation-plan.md) — future operator/admin template API and Console Templates tab work. Retained here because the audit found no generated or daemon `AdminTemplateService` implementation.
- [Atomic inference budget enforcement](atomic-inference-budget-enforcement.md) — internal daemon reservation, replay, and fail-closed accounting semantics from mycel#239; its former client-managed public API delivery is superseded.
- [Procedure inference observability and control](procedure-inference-observability-and-control-implementation-plan.md) — authoritative procedure attempt records, cursor polling, procedure disable, endpoint revocation, and a transport-neutral future delivery boundary without a current message-queue dependency.
- [Procedure inference observability and control release readiness](procedure-inference-observability-control-release-readiness.md) — merged baselines, fixed capacity/retention diagnostics, cluster rollout constraints, compatibility, and required API/SDK/daemon release order.
- [Issue #313 large-transaction responsiveness](issue-313-large-transaction-responsiveness-plan.md) — measurement, transaction budgets, bounded Raft/storage execution, cancellation semantics, diagnostics, and qualification.
- [Backup, restore, and rollback implementation plan](backup-restore-rollback-implementation-plan.md) — phased cross-repository plan for production backup/restore across mycel-api, daemon, SDKs, Console, and Mycel Lab.
- [Medium-term production readiness plan](production-readiness-medium-term-plan.md) — backup/restore, dynamic pod scaling, workspace usage accounting, infrastructure capacity telemetry, performance, observability, upgrade/rollback, integrity/repair, and security/audit workstreams.
- [Projection and materialization lifecycle](projection-materialization-plan.md) — common identity, source-frontier, checkpoint, fencing, recovery, and rollout plan for derived projections.
- [Projection and materialization Phase 0 inventory](projection-materialization-inventory.md) — current projection, source-feed, checkpoint, fencing, snapshot, tombstone, and authority inventory with pilot boundary decisions.
- [Semantic retrieval and storage refactoring](semantic-retrieval-storage-refactoring-plan.md) — phased cross-repository plan for one authoritative transaction substrate, data/security revisions, global embedding-type claims, managed and external inference paths, embedding sets and direct-Raft vectors, bounded snapshot-complete lexical/vector retrieval, accepted GQL `SEARCH`, bounded plan caching/resource budgets, Search Profiles, SDK cutover, qualification gates, and removal of the old semantic stack.
