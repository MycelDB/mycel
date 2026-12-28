# Changelog

All notable changes to mycel should be documented in this file.

This project follows the spirit of [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and Go module semantic versioning. Before `v1.0.0`, daemon behavior, CLI flags, and internal implementation details may still evolve, but user/operator-impacting and compatibility-affecting changes should be called out clearly.

## [Unreleased]

## [v0.27.5] - 2026-12-25

### Fixed

- Schema reads now preserve missing-schema semantics across Raft forwarding by returning gRPC `NotFound` with the stable `schema not found` message instead of leaking a storage sentinel as `Internal`.
- Index control-plane mutations and unary retrieval-maintenance operations now use authenticated one-hop forwarding to the current source-partition leader, preserving authorization, deadlines, preconditions, idempotency, and strong consistency. Follower ingress no longer requires callers to discover the physical owner node.

### Compatibility

- This patch release uses the existing `mycel-api` contract pinned to commit `d11381b2524e63979a0dacb6bce637327b55d2d9`; no public protobuf contract change is included.
- This staging release does not yet forward graph automation reconciliation from followers. Automation/page-summary provisioning may still fail when the request reaches a non-leader; this is tracked separately. Cumulative resource growth observed during repeated provisioning remains under investigation.

### Validation

- Hermetic unit, integration, race, clustering, and full daemon tests passed on the release source. Staging qualification and release-gate evidence are required before publication.

## [v0.27.0] - 2026-12-15

### Added

- Added authoritative revision-aware schema, catalog, embedding, index, Search Profile, managed inference, authorization, budget, attempt, and generation foundations for coordinated semantic retrieval.
- Added durable authoritative Float32 embedding storage with transaction, snapshot, compaction, integrity, backup, restore-fencing, and graph-revision evidence.
- Added shared exact `RetrievalService` execution for lexical, vector, composed, Search Profile, graph-expansion, GQL, and typed QueryService paths, including opaque continuation and explain evidence.
- Added native lexical analyzers, immutable target segments, coherent read views, deterministic ranking, replay/recovery, and operator-controlled cutover.
- Added durable retrieval maintenance operations plus read-only classified retrieval-storage inventory, digest-bound plans, opaque confirmation, validation, and qualified lexical derived rebuild execution.
- Added bounded retrieval, generation, provider, maintenance, and gRPC metrics on the optional numeric-loopback health listener.

### Changed

- Query embeddings are synchronous and ephemeral; stored managed generation is asynchronous, durable, authorization-bound, and published once per work epoch.
- Cluster peer hostname channels use `dns:///` resolution, and authenticated peer transport starts before consensus-backed bootstrap while public ingress remains startup-gated.
- Repository backup evidence, restore source fencing, authoritative vector validation, quiescence ownership, and post-gate storage-plan reinspection now fail closed on stale, malformed, ambiguous, or mismatched evidence.
- Generated daemon protobuf bindings are pinned to the exact `mycel-api` v0.27.0 release source recorded in `.release/mycel-api-ref`.

### Removed

- Removed obsolete public Search, Semantic, semantic-maintenance, semantic-migration, lexical-maintenance, and intelligence-access handlers in favor of `RetrievalService` and the replacement managed admin services.
- Removed legacy query semantic expressions and legacy CLI/public compatibility surfaces. Persisted-state readers required for inspection, migration, restore, snapshots, and startup fencing remain supported.

### Fixed

- Fixed rolling Kubernetes peer replacement by re-resolving hostname destinations.
- Fixed clustered startup across transient leader gaps with bounded retries for authoritative bootstrap while preserving standalone fail-fast behavior.
- Fixed retrieval maintenance restart handling, storage safety-gate binding, lease release failure reporting, backup-set validation, vector corruption fencing, and stale post-plan mutation rejection.

### Compatibility

- This coordinated pre-v1 minor release requires v0.27 API bindings and migration from removed Search/Semantic surfaces to `RetrievalService` and Search Profiles.
- Retained-volume migration from the official v0.25 image and repository backup/restore were qualified on disposable infrastructure. Existing data must still be backed up and upgraded through the documented release gate; no automatic archive, reset, repair, or authoritative embedding deletion is introduced.
- HNSW, Vamana, IVF-Flat, and IVF-PQ remain closed for production advancement. v0.27 correctness qualification does not establish latency, throughput, capacity, availability, RTO, or production-operability claims.

### Validation

- The final coordinated candidate must pass the hermetic Mycel Lab release bundle and protected acceptance workflow before tagging or image promotion. Historical Phase 13 evidence is correctness-only and is not itself release-candidate acceptance.

## [v0.26.3] - 2026-12-07

### Added

- Added opt-in `semantic.live_vector_record_count` snapshots and scoped health checks. Counts are quota-safe only after the complete retained semantic projection is verified; the metric is not hard-limit eligible (#443).

## [v0.26.2] - 2026-12-05

### Added

- Added authenticated streaming forwarding for `CreateBlobNode` uploads to the transaction home without buffering the complete upload at ingress (#424).

### Fixed

- Multi-voter TLS deployments now verify outbound cluster peer certificates instead of dialing the shared gRPC/Raft listener in plaintext. Set `MYCELD_CLUSTER_PEER_TLS_CA_FILE` on each TLS-enabled voter; see [cluster TLS configuration](docs/operations/procedures/raft-cluster-operations.md#tls-for-cluster-peers) (#437).

## [v0.26.1] - 2026-12-03

### Added

- Added quorum-backed application readiness and an optional HTTP liveness/readiness listener.
- Added retained idempotent graph commit-outcome lookup for ambiguous commit recovery.

### Changed

- Forwarded graph reads and client RPCs reuse gRPC channels per configured peer, separately from Raft message delivery (#418).
- Unbudgeted semantic query embeddings reuse an unchanged policy-decision record within the same inference invocation while still re-evaluating authorization before provider access (#420).

### Fixed

- Clustered client forwarding activates after authoritative system Raft metadata and partition startup are ready, without restarting the daemon. Lexical and hybrid search and lexical index status return `Unavailable` if they require a remote leader but cannot be routed, rather than reading the follower's local projection (#422).
- Graceful daemon shutdown drains admitted graph commits, keeps Raft RPCs available briefly for in-flight commits, releases pending proposal waiters, and closes quorum-read barriers before transport shutdown (#429, #431).

### Compatibility

- Pinned to `mycel-api v0.26.1`; no persisted-format change was introduced.

## [v0.26.0] - 2026-11-26

### Added

- Added `graph.logical_bytes` usage accounting for committed node payload content bytes. It sums UTF-8 bytes of scalar values in node payloads, excluding keys, labels, properties, metadata, edge payloads, and physical storage overhead. It is quota-safe but not hard-limit eligible (#394).
- Added operator-triggered backfill through `mycel admin usage health --include-reconciliation`. For upgraded data, the new metric remains unavailable rather than reporting a partial total if writes resume before backfill. Existing counters keep tracking writes; backfill reports scan evidence and does not repair ordinary drift (#410).

### Fixed

- Repository backup prechecks now wait within the configured convergence deadline for missing Raft quorum-read evidence and report the affected groups. Capture still requires fresh post-quiesce barriers and fails closed if any are unverified (#415).

### Compatibility

- Pinned to `mycel-api v0.26.0`. The protobuf schema and wire format are unchanged from v0.25.0. See [usage upgrade guidance](docs/operations/cli/admin.md#backfill-graph-payload-bytes-after-upgrading-from-v025) for existing data.

## [v0.25.0] - 2026-11-24

### Changed

- Updated daemon/CLI backup handling for the `mycel-api v0.25.0` repository-only contract: public backup RPCs are deployment-wide (`StartBackup`, `ListBackupSets`, `PlanRestore`, etc.), local backup file trigger/status/list/delete RPCs and CLI commands were removed, backup policy now exposes repository-backed defaults only, and standalone deployments can publish one-node repository-backed backup sets (#404).

## [v0.24.0] - 2026-11-23

### Added

- Added the internal usage-accounting counter core for quota-safe space/domain usage metrics: versioned metric definitions, durable materialized counters, idempotent mutation-delta application, explicit domain-inclusion aggregation, rebuild health state, and runtime registration.
- Wired blob metadata commits/deletes into usage accounting so local and object-store blob logical bytes/counts update only after metadata commits, while failed uploads and object-store orphan candidates do not increase active logical usage.
- Wired graph commits into usage accounting so committed node/edge creates and deletes update quota-safe domain and space count counters exactly once across direct, WAL, and replay paths, while updates, aborts, and commit retries do not double count.
- Added the read-only admin usage accounting API and CLI (`mycel admin usage get|list|health`) backed by materialized counters, with `usage.read` and `usage.diagnostic.read` authorization gates and quota-safe fail-closed responses.
- Added dry-run usage reconciliation for graph and blob quota-safe counters, exposed through `GetUsageAccountingHealth` / `mycel admin usage health --include-reconciliation` with bounded scan evidence, drift blockers, and a `usage.reconcile` authorization gate.
- Integrated usage accounting with cluster backup/restore: production backup manifests now include usage-counter checkpoint/checksum evidence, local and repository restore paths write usage readiness markers, restored daemons fail closed in `RECONCILING`/`REBUILDING` until reconciliation verifies readiness, and corrupt/missing restored counters no longer claim quota-safe readiness.
- Added bounded diagnostic physical usage collectors for local graph/blob/blob-metadata/lexical/semantic/projection byte observations; diagnostic metrics are explicitly non-quota-safe, collector failures surface as health warnings, and no S3/MinIO bucket scan is added to the normal usage serving path.
- Added usage hard-limit admission enforcement: `AdminUsageAdmissionService` limit CRUD, durable limit records with non-secret policy refs, `mycel admin usage limits` CLI commands, graph/blob pre-commit quota reservations, `usage.limit.manage` authorization, admin activity events, and stable `ResourceExhausted` / `google.rpc.ErrorInfo` details under domain `mycel.usage`.
- Added explicit CSI/EBS snapshot capture providers for repository-backed cluster backups: opt-in Kubernetes `VolumeSnapshot` capture preflights, per-PVC snapshot readiness/cleanup evidence in `backup-set.json`, CLI parsing for `csi_volume_snapshot` / `aws_ebs_snapshot`, and fail-closed behavior before `COMPLETE` when provider capture fails (#384).
- Added backup/restore observability snapshots: `GetBackupObservability`, `mycel admin backup cluster observability`, credential-free metric rows, evaluated alert conditions, retention/incomplete-prefix probes, and rollout/runbook documentation for production backup/restore operations (#385).
- Added external object-store dependency manifests for repository-backed cluster backups: object-store blob payload inventories are published as checksum-bound object reference manifests, backup sets record non-secret external store/recovery-point evidence, and restore planning fails closed on missing manifests, mismatched recovery points, or unavailable external payload validation (#383).
- Added restored-cluster derived subsystem readiness reporting: restore writes a durable local marker for preserved/discarded/rebuild-required derived artifacts, PVC helper restores publish the same marker, admin cluster readiness exposes derived subsystem state/evidence, and health reports degraded restored-derived rebuild requirements (#382).
- Added repository-backed cluster backup retention planning and safe pruning: automatic post-backup retention, public retention preview/apply admin and CLI paths, keep-last-successful/keep-for semantics, age-gated incomplete-prefix cleanup, active backup/restore blockers, and partial-deletion warnings (#381).
- Added restore operation hardening for repository-backed cluster restores: owner-gated restart resume for safe pre-apply phases, phase-aware cancel finalization, execution-time staging/target capacity blockers, durable per-node post-restore validation evidence, and bounded restore operation history pruning (#380).
- Added production Kubernetes restore controller orchestration for repository-backed `NEW_CLUSTER_BOOTSTRAP` restores: StatefulSet scale-down fencing, missing/replacement PVC preparation, helper pod evidence capture, per-node restore evidence, and RBAC/configuration guidance (#379).
- Added the daemon foundation for repository-backed production backups: backup repository CRUD admin RPC handlers, persisted repository catalog state, structured credential-reference/encryption validation, sanitized validation evidence, development-only env/file credential gating, Kubernetes/ExternalSecret projected-file credential resolution, TLS CA reference support, and S3-compatible sentinel write/head/read/list probes.
- Added production `backup-set.json` schema v1 and `COMPLETE` marker validators with checkpoint-barrier, artifact inventory, derived-subsystem, external-dependency, compatibility, deterministic tree checksum, raw-secret scan, and capacity checks for fail-closed restore readiness.
- Added explicit backup quiesce participant evidence for active read/write counts, read allowlist profile, admission state, and deadline, plus stable `google.rpc.ErrorInfo` reasons for `cluster_quiesced` and `transaction_aborted_by_quiesce`.
- Added import/export quiesce participation so active domain imports and space export jobs drain before backup capture, and new import/export mutations fail closed with stable quiesce errors while a backup quiesce lease is active.
- Added the Phase 6 repository-backed cluster backup execution MVP using portable `FILESYSTEM_IMMUTABLE_COPY`: per-node archive/manifest/inventory upload to S3-compatible repositories, production `backup-set.json` and `COMPLETE` publishing, repository-truth list/get/validate admin/CLI paths, and durable operation state for repository IDs, prefixes, and upload phase.
- Added repository-backed `PlanClusterRestore` support for `NEW_CLUSTER_BOOTSTRAP` / `PRESERVE_BACKUP_ID` restore planning, including validation, compatibility, capacity, derived-state actions, and explicit blockers for destructive replacement or unsupported identity transforms.
- Wired Phase 7 restore-planning contract fields for target cluster/node mappings, staging locations, and required clean-target/source-fencing preconditions so restore execution can remain fail-closed until those proofs are supplied.
- Started `NEW_CLUSTER_BOOTSTRAP` restore execution for repository-backed physical backups with explicit local `target_data_dir` mappings, local staging, clean-target/source-fencing precondition checks, repository artifact download/checksum verification, archive extraction, and post-extract data-dir validation; PVC-target and destructive existing-cluster execution remain blocked.
- Hardened repository-backed restore execution with system-Raft-backed restore operation records, asynchronous execution, idempotency-key replay, progress/status/list/cancel admin operations, plan-freshness enforcement, and terminal failed/canceled operation persistence.
- Added restore execution restart reconciliation, operation-scoped staging cleanup, atomic local data-dir apply through verified temporary directories, absolute target path enforcement, and PVC mapping support when a Kubernetes helper/controller supplies a mounted `target_data_dir` for the target PVC.
- Added an offline repository restore CLI path for helper pods, `mycel admin backup cluster restore-repository-local`, which downloads `backup-set.json`, `COMPLETE`, and the selected node archive from an S3-compatible repository, validates marker/manifest/checksum evidence, and restores one ordinal into an empty mounted data directory/PVC.
- Added daemon restore execution hooks and an opt-in in-cluster Kubernetes PVC restore helper for repository-backed pure PVC restores. The daemon can now create helper pods that mount target PVCs and invoke `restore-repository-local`, while preserving the fail-closed mounted-data-dir requirement when no helper is configured, recording helper progress/cleanup, and validating clean-target proof mappings against requested PVC/data-dir targets. Enable with `MYCELD_BACKUP_KUBERNETES_RESTORE_HELPER_ENABLED=true` and `MYCELD_BACKUP_KUBERNETES_RESTORE_HELPER_IMAGE=<mycel-image>`.
- Added best-effort cleanup and deletion support for repository-backed backup prefixes: failed/canceled cluster backup operations now delete their backup-set prefix before a `COMPLETE` marker is published, failed per-node repository uploads clean their node prefix to avoid restore-discoverable partial artifacts, and `DeleteClusterBackupSet` plus `mycel admin backup cluster delete --repository-id ...` delete completed repository backup-set objects after checking that no backup/restore operation is actively using the set.
- Hardened production backup-set validation for Phase 8 derived/external dependency policy: omitted optional derived artifacts must publish no partial artifact evidence and must be marked rebuild-required, discarded derived artifacts must be explicitly discarded, and external object-store payload dependencies that exclude payload bytes must include recovery-point evidence.
- Hardened gRPC quiesce read allowance to use only explicitly registered read-only methods; method-name prefixes such as `Get*`/`List*` no longer admit work during backup quiesce.
- Extended backup policy persistence to retain repository-backed backup/restore contract fields such as default repository, capture provider, quiesce read profile, derived-subsystem policy, retention policy, and validation options.

### Compatibility

- Coordinated minor release with `mycel-api`, `mycel-go-sdk`, and `mycel-rust-sdk` v0.24.0. Operators should update the daemon and v0.24 clients together for repository-backed production backup/restore, backup observability, restored-derived readiness, usage accounting, and hard usage admission behavior.
- Backup-set compatibility metadata now requires the v0.24.0 restore line for newly generated production repository backup sets. Existing older backup sets retain their recorded compatibility evidence and still fail closed on unsupported features or missing dependencies.
- Physical diagnostic usage metrics remain non-quota-safe; hard usage limits are enforced only for metrics marked hard-limit eligible. Product policy, pricing, and warning thresholds remain outside Mycel.

### Validation

- Affected daemon packages, CLI/admin API packages, SDK/API contract CI, and post-merge develop CI passed before release preparation.
- Release qualification uses the `cluster-release-gate` Mycel Lab suite with a v0.24.0 release-candidate image before publication.

## [v0.23.1] - 2026-11-18

### Added

- Documented delegated principal auth-session lifecycle, stale-session recovery guidance, and stable `google.rpc.ErrorInfo` reasons for long-running service clients (#363).

### Changed

- Protected RPCs now validate that an access token's durable auth session is still active before service handlers run, so revoked or expired delegated sessions fail with `codes.Unauthenticated` and a stable auth-session reason (#363).

### Compatibility

- Daemon patch release. The public protobuf/API contract remains compatible with the `mycel-api v0.23.0` contract pinned in `.release/mycel-api-ref`; no Console, MCP, or Lab release is required.
- Companion Go and Rust SDK patch releases expose convenience helpers over the same standard gRPC `Unauthenticated` plus `google.rpc.ErrorInfo` contract.

### Validation

- Affected auth/session packages, docs checks, daemon-only checks, public-surface checks, and PR CI passed for the implementation and promotion PRs.

## [v0.23.0] - 2026-11-17

### Added

- Added request-level semantic projection consistency policies for SearchService, including strict freshness, read-your-writes, bounded-stale last-good snapshot serving, and best-effort semantic-channel degradation (#357).
- Added per-channel lexical and semantic freshness diagnostics on search responses so callers can inspect served revision, latest known revision, lag, state, and skip/staleness reasons (#357).

### Compatibility

- Requires the coordinated `mycel-api`, Go SDK, and Rust SDK v0.23.0 contracts for the new semantic consistency request and response fields.
- Strict semantic projection freshness remains the default. Relaxed semantic freshness never bypasses tenant, domain, read, deletion, or AI-processing policy enforcement; current graph authorization and visibility checks remain fail-closed.
- v0.23 clients and daemons must be updated together for semantic consistency behavior; no legacy semantic-search compatibility bridge is provided.

### Validation

- Daemon CI passed for the semantic consistency implementation and release synchronization PRs.
- Targeted client/semantic tests, affected package race tests, build, docs check, daemon-only check, and public-surface check were run for the implementation branch.

## [v0.22.8] - 2026-11-17

### Fixed

- Lexical replay now automatically rebuilds unavailable or rebuild-required local indexes from an authoritative graph snapshot, keeping search fenced during recovery while avoiding indefinite first-run `rebuild_required` states (#352).
- Stale semantic projection replica-status updates are rejected as deterministic Raft command outcomes without regressing configuration, fencing, or source-frontier metadata; replay and leadership-change handling preserve partition-group availability and projection readiness fences (#354).

### Compatibility

- Daemon-only patch release. The public protobuf/API contract remains compatible with the `mycel-api` v0.22.0 contract pinned in `.release/mycel-api-ref`; no SDK, Console, or Lab release is required.
- Projection control metadata remains Raft-authoritative. Rejected stale replica-status commands do not weaken readiness or exact-domain access fences.

### Validation

- Targeted projection, semantic service, and consensus tests passed, including race tests and `go vet` for the affected packages.

## [v0.22.7] - 2026-11-16

### Added

- Added size-based daemon log rotation with configurable active-file and numeric retention limits. Rotated logs remain available to backups when `MYCELD_BACKUP_INCLUDE_LOGS=true` (#349).

### Compatibility

- Daemon-only patch release. The public protobuf/API contract remains compatible with the `mycel-api` v0.22.0 contract pinned in `.release/mycel-api-ref`; no SDK, Console, or Lab release is required.
- Existing deployments continue using `MYCELD_DATA_DIR/log/myceld.log` as the active log path. Rotated files use numeric sibling names and are local operational artifacts.

### Validation

- Daemon CI, targeted log rotation/backup tests, race tests, documentation checks, and public-surface checks passed.

## [v0.22.6] - 2026-11-16

### Fixed

- Semantic rules now reject enabled embedding bindings that reference missing, disabled, non-embeddings, cross-space, or domain-incompatible intelligence profiles. Profile updates and deletion are rejected atomically when they would invalidate referenced rules (#345).
- Semantic maintenance and reliability diagnostics now fail closed with precise unresolved intelligence-profile dependency details (#345).

### Compatibility

- Daemon-only patch release. The public protobuf/API contract remains compatible with the `mycel-api` v0.22.0 contract pinned in `.release/mycel-api-ref`; no SDK, Console, or Lab release is required.
- Intelligence profile IDs are authoritative for semantic bindings. Key fallback remains supported only when a binding does not carry a profile ID.

### Validation

- Targeted semantic, admin API, and CLI tests passed.

## [v0.22.5] - 2026-11-14

### Fixed

- Raft apply and replay now distinguish deterministic command rejections from infrastructure/state-machine failures. Failed applications fence the local group, leave the applied index unchanged, fail closed in status/readiness, and replay the committed entry after recovery instead of skipping it (#340).
- Partition-group startup no longer holds the multi-group registry lock while replaying state machines, preventing recovery requests from deadlocking during committed-entry replay (#340).
- Lexical replay now automatically rebuilds unavailable or rebuild-required local indexes from an authoritative graph snapshot, keeping search fenced during recovery while avoiding indefinite first-run `rebuild_required` states (#352).

### Compatibility

- Daemon-only patch release. The public protobuf/API contract remains compatible with the `mycel-api` v0.22.0 contract pinned in `.release/mycel-api-ref`; no SDK, Console, or Lab release is required.
- Committed Raft entries remain authoritative. Deterministic command rejections are recorded as terminal outcomes, while infrastructure and state-machine failures remain replayable after recovery.

### Validation

- Daemon CI, targeted Raft apply/replay tests, and SonarCloud quality gates passed.
- Mycel Lab unit, race, vet, documentation, and workflow-policy checks passed. The destructive Compose apply-failure recovery qualification is available in Mycel Lab and requires a pinned release image.

## [v0.22.4] - 2026-11-14

### Fixed

- Made graph-change handoff durable through an authoritative source-partition
  Raft journal, so committed graph mutations remain recoverable when local
  notification delivery is lost (#337).
- Added idempotent semantic and lexical journal replay with revision-pinned
  graph reads, contiguous-history validation, durable consumer cursors, and
  fail-closed `rebuild_required` fencing for replay gaps.
- Preserved the lexical historical replay final-frontier publication invariant
  while recovering retained graph history after restart.

### Compatibility

- Daemon-only patch release. The public protobuf/API contract remains
  compatible with the `mycel-api` v0.22.0 contract pinned in
  `.release/mycel-api-ref`; no SDK, Console, or Lab release is required.
- Graph journal and projection metadata are Raft-authoritative. Local semantic
  and lexical artifacts remain rebuildable and are not part of the public
  compatibility contract.

### Validation

- Full daemon tests, documentation checks, and SonarCloud quality gates passed.
- Destructive Compose graph-change handoff-loss and lexical replay frontier
  qualifications passed with cleanup and redaction evidence.

## [v0.22.3] - 2026-11-13

### Fixed

- Fixed clustered lexical historical replay so intermediate materializations do
  not publish lower projection frontiers after a newer frontier has already been
  observed. Replay now publishes one final frontier only after the complete
  cursor is materialized, preventing fresh multi-node startup failures caused by
  rejected frontier regressions (#330).

### Compatibility

- Daemon-only patch release. The public protobuf/API contract remains
  compatible with the `mycel-api` v0.22.0 contract pinned in
  `.release/mycel-api-ref`; no SDK, Console, or Lab release is required.
- Live lexical graph changes retain their existing publish-after-materialization
  behavior. Historical replay publication suppression affects only intermediate
  replay progress; local artifacts remain rebuildable from authoritative graph
  history and projection metadata.

### Validation

- Targeted lexical replay, clustered lexical, and full daemon tests passed.
- Mycel Lab Compose lexical replay guardrail passed against both the released
  `v0.22.2` image and the fixed local image, with cleanup and redaction checks.

## [v0.22.2] - 2026-11-12

### Fixed

- Added a common projection/materialization lifecycle for graph checkpoints,
  lexical indexes, and semantic indexes, with source-partition Raft control
  metadata, opaque frontiers, fenced ownership, atomic checkpoint publication,
  rebuildable local artifacts, and fail-closed readiness after restart or
  leadership changes (#330).
- Added deterministic projection backup catalogs and artifact evidence with
  restore validation for missing, stale, corrupt, incompatible, or mismatched
  derived state; invalid local artifacts cannot certify a restored checkpoint
  (#330).

### Compatibility

- Daemon-only patch release. The public protobuf/API contract remains
  compatible with the `mycel-api` v0.22.0 contract pinned in
  `.release/mycel-api-ref`; no SDK, Console, or Lab release is required.
- Projection artifacts are rebuildable and graph/Raft state remains
  authoritative. Operators should follow the projection materialization
  recovery procedure after a fail-closed readiness result.

### Validation

- `go test ./...` passed for the daemon and Mycel Lab.
- Hermetic Compose/k3d release qualification passed with cleanup and redaction
  evidence; bundle SHA-256:
  `e90b547b8147e5b8db6df0b4cb17ac76878edca149fa1d7279a17e741124b92e`.

## [v0.22.1] - 2026-11-10

### Fixed

- Made the built-in `mycel-file` vector store identity deterministic across daemon nodes, migrated a compatible legacy default catalog entry, and resolved legacy rule bindings through the local backend so clustered semantic indexing and search remain stable after rollout (#326).

### Compatibility

- Daemon-only patch release. No protobuf/API, SDK, Console, or Lab release is required. The daemon remains pinned to the `mycel-api` v0.22.0 contract in `.release/mycel-api-ref`.

## [v0.22.0] - 2026-11-09

### Added

- Added durable, bounded graph automation reconciliation over validated binding discovery, with idempotent start/get/cancel RPCs, restart-safe progress, fresh-input skipping, deterministic invocation scheduling, and a CLI reconciliation command set (#311).
- Added trusted automation generation provenance for successful inference writebacks, with fail-closed replay and provenance validation (#319).
- Added authenticated revision-fenced graph writes that reject stale opaque witnesses at the authoritative commit boundary (#54).
- Added bounded atomic graph transaction admission that rejects oversized transactions rather than splitting them, preserving one-transaction atomicity (#313).

### Compatibility

- Graph automation reconciliation requires the matching mycel-api and Go SDK v0.22 contract. Existing event-driven bindings remain unchanged.
- Revision-fence witnesses are opaque and must not be decoded, logged, or blindly retried.
- Oversized atomic transactions now fail with a structured resource-exhaustion error; clients that do not require one atomic commit must chunk work explicitly.

## [v0.21.4] - 2026-11-04

### Fixed

- Clustered lexical indexing now schedules durable graph-change replay when a node acquires a partition leadership term, including scopes created while that node was a follower. New domains become searchable after retained-state leadership changes without another graph write or an operator rebuild when complete notification history is available; ownership, freshness, and replay-gap checks remain fail-closed (#297).
- Stateless lexical/hybrid search and lexical-status requests can now be forwarded from a follower to the graph partition leader without inventing graph session or transaction IDs. The exception is limited to the exact search/status RPC methods; backend authentication, cluster admission, target/principal authorization, and route-loop guards remain enforced (#299 validation follow-up).
- Semantic projection readiness failures now identify missing leases/baselines and leader, term, generation, rebuild-epoch, or freshness mismatches. Direct and hybrid search preserve structured readiness details across cluster forwarding and use `Unavailable` for transient readiness or `FailedPrecondition` for required/failed rebuilds, without weakening projection fences (#299).

### Compatibility

- Daemon-only patch release. The public protobuf/API contract remains compatible with the v0.21 API revision pinned in `.release/mycel-api-ref`; no SDK, Console, or Lab release is required. No durable graph format or migration changes are introduced.

### Validation limits

- Existing unrelated app-wide race-test and vet findings remain documented in #307. No fresh destructive Compose/K3s or hosted-provider qualification is claimed for this patch; earlier v0.21.3 and development-image evidence does not qualify the v0.21.4 image or the original retained deployment.
- Local release checks exposed timing-sensitive failures in the unchanged automation Raft test `TestClusteredGraphAutomationOutputRetriesGraphConflict`: the initial integration run failed with a graph conflict, and one of 20 isolated repetitions failed with no leader. The full Raft subsystem bundle passed on one unchanged-source retry. Failed logs were retained; no tests or assertions were disabled.

## [v0.21.3] - 2026-11-04

### Fixed

- Clustered semantic search now recovers safely after restart or leader-term changes when reliability state is already complete and fresh, by re-certifying current-leader projection leases from persisted local evidence or bounded graph-truth re-materialization while preserving fail-closed readiness semantics (#300, #301).
- Semantic backfill now assigns deterministic record IDs from stable semantic provenance so unchanged re-materialized records preserve identity across projection recovery (#300, #301).

### Compatibility

- Patch release for the daemon only. Public protobuf/API bindings remain compatible with the existing v0.21 API ref pinned in `.release/mycel-api-ref`; no SDK, Console, or Lab release is required for the semantic projection recovery fix.

## [v0.21.2] - 2026-11-01

### Fixed

- Indexed query continuation tokens can now be resumed by stateless clients that open a later read-only transaction in the same principal/space/domain scope. Resumed execution uses the cursor's captured snapshot revision instead of the later transaction's current revision, while read-write overlay cursors remain transaction/read-view-bound (#287, #293).

### Compatibility

- Patch release for the daemon only. Public protobuf/API bindings remain compatible with the existing v0.21 API ref pinned in `.release/mycel-api-ref`; no SDK, Console, or Lab release is required for the stateless indexed query cursor fix.

## [v0.21.1] - 2026-11-01

### Fixed

- Query pagination now suppresses continuation tokens when `LIMIT` / `FETCH` has already been exhausted, preserving query limits as total result caps while keeping `page_size` as the response fetch size (#288, #289).
- Inference deletion conflicts now include bounded, versioned structured reference details in addition to the compatibility error message, allowing cleanup clients to prove complete immutable-audit closure when the legacy 32-reference message is truncated while still failing closed above the structured bound.
- Compose cluster tests now use immutable, anonymously pullable multiarch MinIO and mc helper images rebuilt from the exact previously validated upstream releases, replacing unavailable mutable Quay tags.
- Semantic inference authorization denials now survive the planner's all-bindings-skipped fallback and return `PermissionDenied` for both local and Raft-forwarded searches. Partial search remains available when another binding succeeds, and the internal semantic-read boundary preserves categorized gRPC status codes instead of relabeling a leader's denial as `Internal`.

### Compatibility

- Patch release for the daemon only. Public protobuf/API bindings remain compatible with the existing v0.21 API ref pinned in `.release/mycel-api-ref`; no SDK, Console, or Lab release is required for the query pagination fix.

## [v0.21.0] - 2026-10-27

### Added

- Added daemon-authoritative, WAL-replay-safe inference budget scopes for procedure and semantic embedding work, with route-pinned rule-owned scopes, atomic pre-provider attempt reservation, retry/concurrency/batch/token/deadline/duration/versioned-cost enforcement, bounded retention, conservative ambiguous-outcome accounting, authenticated capability discovery, fixed-snapshot immutable attempt pages, and sanitized reconciliation evidence (#239).
- Added daemon-owned procedure-inference attempt/run evidence, typed bounded polling, immutable execution attribution, procedure control barriers, authorization start/publication fences, crash-safe publication reconciliation, and sanitized lifecycle/capacity/retention diagnostics (#239).
- Added generation-scoped semantic record provenance, distinct analyzed/fresh revision frontiers, bounded gap/capacity diagnostics, pinned rebuild with delta catch-up, stale-completion rejection, and Raft-snapshotted reliability state (#238).
- Added integrity-protected direct semantic pagination and authorization-safe hard eligibility filters with bounded candidate post-filter diagnostics (#238).
- Added the opt-in, credential-free `token-basis-v1` fake embedding strategy with exact normalized vectors, finite scripted delays/errors/refusals/wrong-dimension outcomes, bounded concurrency-safe attempt accounting, and explicit process-reset semantics (#237).
- Added system-Raft-authoritative vector-store identity enforcement with immutable UUIDs, required normalized-unique machine keys and display names, UUID-preserving rename, structured conflict details, fail-closed legacy ambiguity, and validated snapshot/restore behavior (#258).

### Changed

- Refreshed the bundled OpenAI inference packages to use the concrete supported `gpt-5.6-sol`, `gpt-5.6-terra`, and `gpt-5.6-luna` IDs with verified 1,050,000-token context, 128,000-token output, image-input, operation, and `max_completion_tokens` metadata; retained the supported `text-embedding-3-small` and `text-embedding-3-large` entries with verified dimensions and removed unsupported or moving GPT-5.6 names (#261).
- Search now requires channel-owned query text in `lexical.query` and `semantic.query`, rejects continuation tokens from the removed shared-query fallback contract, and binds new tokens only to explicit channel queries. The CLI lexical command populates `lexical.query`; hybrid search uses separate `--lexical-query` and `--semantic-query` flags (#242).
- Non-empty semantic-rule display names are now case-insensitively unique within each space/domain. Admin collisions return `ALREADY_EXISTS`, concurrent storage mutations revalidate the authoritative catalog, and persisted catalogs or restored snapshots containing duplicate normalized names fail closed without changing the protobuf or JSON field shape (#262).
- Admin semantic rules now require enum-only graph-change trigger events in `trigger.events`, reject `UNSPECIFIED` and unknown values, canonicalize trigger sets deterministically, and no longer accept or project legacy string events (#257). This intentionally requires regenerated clients.
- Vector-store package application and catalog updates now use UUID identity, preserve semantic-rule references across display-name changes, reject case/whitespace-normalized collisions atomically, and never select an arbitrary duplicate legacy key (#258).
- Procedure-inference RPCs are additive for existing clients; the new CLI audit/control commands require the matching unreleased API/SDK contract merged through `mycel-api` #43, Go SDK #32, and Rust SDK #31. The daemon release API ref pins the exact merged contract until an approved API tag exists. After procedure-inference/control Raft or snapshot state is written, downgrade requires a supported full backup/restore path and an older daemon must not consume the newer retained state directly.
- Admin inference credentials now enforce catalog endpoint/auth-mode compatibility, accept `auth_type=none` without creating, rotating, or resolving secret material, and reject unknown statuses fail-closed. Credential creation, status changes, API-key rotation, and credential/secret deletion are conditional single WAL/Raft lifecycle mutations with directory-synced pre-write intents that preserve concurrent revocation, reuse secret identity, retain failed local records behind one global/space/maintenance WAL fence, stop Raft application without advancing the applied index on fatal persistence failure, durably retain typed deterministic rejection outcomes across restart with torn-tail repair, fail-closed journal validation, and serialized marker compaction, prevent unsafe snapshot advancement while failed entries remain replayable, rebuild derived projections in reference-safe order, reject deletion of referenced secrets, and prevent endpoint changes from orphaning credentials (#238).
- Semantic search now rejects legacy or incompatible records without matching configuration/route provenance, fails closed when a bounded hard-filter scan cannot prove completeness, and never relabels configured route IDs as provider-observed route evidence (#238).
- Semantic rebuild and publication transitions now use rule-scoped fencing, immutable revision-pinned graph reads, monotonic same-epoch publication ordering, and guarded generation/epoch/state changes, preserving cross-rule concurrency while rejecting stale baseline, completion, and failure updates (#238).
- Cancelled semantic maintenance remains a bounded freshness barrier until explicitly covered by a pinned rebuild; revision zero is preserved as an explicit empty-domain rebuild target (#238).
- Bounded explicit semantic reconciliation and physical-index reconstruction now share the rule publication fence while ordinary refresh/delete paths use per-key latest-record lookup and offset/checksum-journaled, idempotent repair across segment sync, intent promotion, keyed-view, and physical-publication failures; prospectively bounded, length-checked segment recovery prevents corruption-driven allocation, torn-tail overtaking, and intent overflow, exact tombstone provenance prevents newer same-key deletes from being swallowed, ordering is generation/current-epoch aware, and binding paths are collision resistant (#238).
- Graph deletes resolve exact binding/store/source and target-epoch identities including key-only stores, while selector updates or nested-root deletes enqueue cleanup before freshness can advance (#238).
- Semantic analyzer admission now enforces prospective retained-item, gap-interval, revision-span, and serialized-range limits before allocating another reliability barrier; stable IDs/timestamps and claim/retry/completion transitions replicate deterministically, snapshot-derived rebuild state, legacy timestamp fallback, and lease reset preserve deterministic semantic timestamps and durable bytes, active-consumer checkpoints compact dirty events and completed work through durable WAL/Raft mutations, and hard mutation/byte thresholds checkpoint retry-churn logs independently of analyzer availability (#238).
- Inference now rejects empty, non-finite, and declared-dimension-mismatched embedding responses before publication; the historical unconfigured fake connector response remains unchanged (#237).

### Fixed

- Concurrent disjoint graph commits that become durable in revision order but finalize daemon-local sessions in reverse order now both return success while the session revision view remains monotonic; exact idempotent replay continues to return the original commit before and after restart (#267).
- Default standalone daemons now report client/read/write readiness and healthy cluster status without requiring Raft groups; explicit single-node and multi-node Raft runtimes continue to fail closed on missing groups or leaders (#268).
- Raft-cluster semantic backfill, dirty-work processing, and rebuild requests now execute on the semantic partition leader that owns the authoritative derived vector index used by forwarded search. Routing requires authenticated cluster transport, operation leases revalidate leader and term through publication/completion, rebuild ownership permits safe new-term takeover of abandoned work, and per-node projection leases prevent promoted empty or stale nodes from serving search until a reconciled local baseline with current provenance and authoritative freshness is established. Rebuild also holds the backup gate throughout orchestration; missing or changed leadership fails closed instead of acknowledging locally invisible records.
- Raft-forwarded graph reads now preserve deterministic graph error codes across the internal backend boundary, including `NotFound` for absent entities instead of relabeling absence as `Internal`.
- Semantic-rule enable/disable mutations are now ID-qualified and version-conditional, preserve one replicated update timestamp, reject concurrent identity replacement, and return the exact successfully committed state instead of a request-local cache entry. Conditional mutations use an explicitly versioned WAL/Raft record so unsupported mixed-version replicas fail closed, and deterministic WAL rejections remain recoverable without blocking later progress.

## [v0.20.0] - 2026-10-19

### Added

- Added durable graph transaction commit idempotency using principal/space/domain-scoped keys, canonical mutation binding, original-result replay, bounded retention/capacity, delivery repair, runtime diagnostics, and Raft snapshot preservation (#220).
- Added the transport-neutral logical query model, shared binder, rule-based physical planner, real physical-plan Explain output, and bounded pull-operator runtime used by structured queries and GQL (#213).
- Added native indexed, semantic, traversal, broad, mutation, and script execution with finite work/memory budgets, transaction-overlay visibility, rollback journals, lifecycle revalidation, and request/view-bound cursors (#213).

### Changed

- Replaced subsystem-to-subsystem service coupling with neutral model/runtime contracts and consumer-owned narrow ports for graph, blob, inference, semantic, and automation composition (#195, #196, #197, #198, #199).
- Moved query execution ownership out of the daemon transport adapter so each accepted plan has one native executor while generated protobuf and gRPC dependencies remain at the API boundary (#213).
- Made lexical and hybrid pagination candidate-aware and request-bound, with bounded filtering/hydration and compatible legacy lexical continuation where the source plan remains safe (#206).
- Reused each unique query term's live document frequency during BM25 scoring, removing broad-term quadratic posting-list rescans without changing ranking semantics (#214).

### Fixed

- Made lexical indexing and operator rebuilds domain-revision-aware, revision-pinned, monotonic, and restart-replayable without blocking graph/Raft writes (#205).
- Hardened query execution against unbounded scans, stale or cross-request cursors, partial mutation results, overlay accounting gaps, traversal cycles, and failed-statement write leakage (#213).
- Preserved cancellation-safe committed automation finalization and bounded transaction finalization state while preventing writes after rollback or close (#213).

### Compatibility

- Use `mycel-api`, Go SDK, and Rust SDK v0.20.1 for durable commit idempotency fields, diagnostics, and corrected repeatable-read contract documentation. The v0.20.1 API/SDK patch is wire-compatible with v0.20.0. Existing commits without idempotency keys remain supported.
- Graph Raft snapshots advance to version 2 to retain idempotency state; version 1 remains readable. Older daemons are not expected to read version 2 snapshots, so downgrade requires a compatible pre-upgrade snapshot or rebuild procedure.
- Query compatibility remains governed by the documented QRX0/QRX4 gates. Continuation cursors are accepted only when their source-safe plan family, request, schema, revision, and read view remain compatible.

## [v0.19.4] - 2026-10-13

### Fixed

- Fixed automation Raft replay so stale/superseded invocation updates are treated as no-ops when durable invocation state already dominates the replayed command, preventing restart readiness failures from `stale automation invocation update` (#188, #189).
- Fixed graph Raft replay so superseded stale graph commits repair applied-command markers instead of surfacing replay-time `graph conflict` errors, while preserving live conflict behavior (#188, #189).
- Serialized graph applied-command marker persistence to avoid concurrent marker write temp-file races during replay/idempotency repair (#189).

### Compatibility

- Patch release for the daemon only. Public protobuf/API bindings remain compatible with `mycel-api v0.19.0`; no SDK, Console, or Lab release is required for API compatibility.

## [v0.19.3] - 2026-10-13

### Added

- Added daemon configuration for the hybrid weighted-RRF rank constant via `MYCELD_SEARCH_HYBRID_RRF_K`, with the effective value reported in hybrid-search diagnostics and query plans (#183).

### Changed

- Productized weighted reciprocal-rank-fusion hybrid search as the documented app-facing hybrid retrieval path, including formula, candidate-count guidance, semantic min-score gating behavior, diagnostics, and downstream usage recommendations (#181, #182).

### Fixed

- Fixed semantic and hybrid search result hydration so vector hits are read from the current graph/domain revision rather than graph revision zero, preventing valid search hits from being dropped after indexing (#178, #179, #180).
- Fixed semantic rule backfill and maintenance so per-binding physical search-index state is mirrored into central semantic search-index metadata, keeping rule summaries and search availability aligned with rebuilt `latest.json`/`state.json` files (#184, #185).
- Refreshed semantic rule/index dirty queue counts after maintenance processing completes so rule summaries do not continue to report stale pending work (#184, #185).

### Compatibility

- Patch release for the daemon only. Public protobuf/API bindings remain compatible with `mycel-api v0.19.0`; no SDK, Console, or Lab release is required.

## [v0.19.2] - 2026-10-10

### Fixed

- Fixed identity principal Raft startup replay after restoring a snapshot when the committed tail contains a duplicate-principal application outcome, preventing daemon CrashLoop/startup failure during snapshot replay recovery (#172, #173).

### Changed

- Docker publish now reads the compatible `mycel-api` ref from `.release/mycel-api-ref`, with an optional workflow-dispatch override, so daemon-only patch releases no longer require semantically empty matching API compatibility tags (#174, #175).

### Compatibility

- Patch release for the daemon only. Public protobuf/API bindings remain compatible with `mycel-api v0.19.0`; Docker publish uses `.release/mycel-api-ref` to consume that API ref without requiring a matching API tag.

## [v0.19.1] - 2026-10-10

### Fixed

- Fixed stale persisted graph `meta.automation` from being treated as an active automation output fence during ordinary graph updates, preventing completed/expired automation metadata from blocking later user or client writes (#166, #167).
- Restricted automation output fence validation to explicitly marked automation-output mutations while preserving fail-closed validation for active automation writes (#167).

### Compatibility

- Patch release for the daemon only. No public protobuf/API, CLI, SDK, Console, or Lab changes are required beyond updating the daemon binary/container image.

## [v0.19.0] - 2026-10-09

### Changed

- Unified space access enforcement around `Space.OwnerID` plus identity scoped roles/capabilities, so space/domain visibility and data-plane access now use the same identity grant model exposed by admin principal APIs (#160).
- Canonicalized legacy `space.owner` role requests to `space.admin`; actual ownership remains represented only by the space owner field (#160).

### Removed

- Removed the legacy space-local ACL implementation, storage path, raft/WAL grant commands, snapshot ACL state, and daemon `GrantSpacePrincipal` adapter now that the API contract no longer exposes that RPC (#160).

### Compatibility

- Operators and clients should use matching `mycel-api`/SDK v0.19.0 bindings for the removed admin space grant RPC.
- Existing `Space.OwnerID` ownership continues to grant owner-derived access. Existing legacy `meta/access.json` space ACL grants are no longer read or enforced; migrate delegated access to identity scoped role/capability grants.

## [v0.18.0] - 2026-10-07

### Added

- Added asynchronous cluster backup operations matching `mycel-api` v0.18.0, including operation start/status/cancel flow, readiness blockers, waitable CLI support, and durable operation state (#146).
- Added offline cluster system-backup restore CLI primitives, including restore planning and local restore execution with fail-closed archive, manifest, identity, and raft metadata validation (#156).
- Added persistent daemon access-token signing secrets with file and inline environment configuration so access tokens survive daemon restarts and can be verified across clustered nodes (#150).
- Added read-only transaction graph snapshot reads pinned to `GraphTransaction.BaseRevision`, including historical node/edge reads, structured scans, hierarchy, adjacency, subtree traversal, and raft read barriers (#157).

### Changed

- Delegated cluster/system reliability validation make targets to canonical Mycel Lab suites and documented the native Compose/k3d validation, backup/restore, restart soak, and release-gate flows.
- Changed backup quiescence so daemon-owned cluster backup operations honor the configured read-admission policy while still blocking writes and unknown methods during backup (#155).
- Changed semantic dirty-event and graph checkpoint background writers to enter runtime mutation gates, reducing the risk of untracked durable writes during cluster backup (#154).

### Fixed

- Fixed raw tar user backup auto-compression behavior (#147).
- Fixed same-raft-ID PVC rejoin snapshot reporting when a node rejoins from empty storage (#149).
- Excluded transient `exports/` data from system backup snapshots (#154).

### Compatibility

- Operators and clients should use matching `mycel-api`/SDK v0.18.0 bindings for the async cluster backup API contract.
- Read-only transactions now provide repeatable graph reads at their begin-time base revision instead of current-read behavior. Long-running read-only transactions may retain additional in-memory historical graph versions until bounded snapshot-retention/compaction is introduced.
- Cluster restore remains an explicit offline operator workflow; restore CLI commands do not contact daemon login paths and require safe, empty target data directories by default.
- Multi-node access-token verification now requires shared daemon signing secret material via the configured signing-secret file or inline base64 secret.

## [v0.17.0] - 2026-09-30

### Added

- Added advanced-storage graph durability and observability surfaces, including domain graph checkpoint/index status reporting compatible with `mycel-api` v0.17.0.
- Added personal data export support and raft restart/write soak coverage used to validate clustered durability.

### Changed

- Hardened raft restart and disruption behavior so unadmitted local-node forwarding states return retryable `Unavailable` while true cluster-ID mismatches remain `PermissionDenied`.
- Pinned Docker publish workflow actions to full commit SHAs.

### Fixed

- Fixed clustered bootstrap admin identity divergence by deriving a deterministic bootstrap admin principal ID across fresh nodes (#126).
- Fixed graph Raft replay idempotency when graph effects exist but applied-command markers are missing.
- Fixed graph notification initialization to fail closed when its data directory is unset (#122).
- Updated Bash scripts to use Bash `[[ ... ]]` conditionals where Bash shebangs are used (#124).

### Compatibility

- Operators should use matching `mycel-api`/SDK v0.17.0 bindings for the new graph checkpoint/index status fields.
- Fresh clustered deployments now bootstrap the configured admin username to the same principal ID on every node. Existing clusters with already-diverged bootstrap admin principal IDs require reset or explicit repair; the change prevents recurrence for new data directories.

## [v0.16.1] - 2026-09-24

### Changed

- Moved lexical graph-change indexing off the synchronous graph commit path. Lexical indexing now consumes durable graph-change notifications asynchronously and replays retained history from the indexed graph revision after restart (#94).

### Fixed

- Made lexical graph-change replay idempotent for duplicate/replayed revisions.
- Closed graph-change notification registrations cleanly during daemon shutdown so background delivery cannot continue after runtime teardown.

### Compatibility

- No protobuf/API or SDK changes. This daemon patch release uses the same API contract as v0.16.0.

## [v0.16.0] - 2026-09-24

### Added

- Added the server-side graph `replace_references` operation for transaction-scoped reference edge reconciliation, matching `mycel-api`/SDK v0.16.0 (#93).
- Added graph write tracing and benchmarking support used to diagnose Commonfolio update latency (#91).

### Changed

- Reduced graph write latency by moving semantic dirty marker processing off the user-facing graph Raft commit path (#89).
- Reduced Raft write amplification by appending entries to the new `entries.log` raft storage format instead of rewriting the full legacy `entries.pb` file on each append (#95).

### Fixed

- Fixed multi-second AddNode/UpdateNode latency observed in production-like Commonfolio graph writes by combining async semantic maintenance, batched caller writes, server-side reference replacement, and faster raft entry appends (#84, #92).
- Populated stable transaction IDs for raft-applied graph dirty events so async semantic maintenance can process replicated graph changes safely.

### Compatibility

- New v0.16.0 daemons read legacy `entries.pb` raft logs and write the append-only `entries.log` format after startup. Older daemon versions are not expected to read `entries.log`; downgrade only from a pre-upgrade PVC snapshot or after following the raft storage downgrade guidance in the operator docs.
- Clients using server-side reference replacement should use matching `mycel-api` and SDK v0.16.0 bindings.

## [v0.15.0] - 2026-09-18

### Added

- Added graph procedure and automation-binding `put` commands for file-based authoring (#60).
- Consolidated procedure and binding management under the canonical `mycel automation` namespace (#61).
- Added server-backed validation for graph procedures and automation bindings (#62).
- Added `image_analysis` support for graph automation procedure inference operations (#63).
- Added runnable image attachment summary graph automation examples and operator documentation (#77).

### Changed

- Cleaned up legacy and ambiguous automation CLI command surfaces while preserving compatibility where needed (#65).
- Improved clustered readiness gating so client readiness waits for Raft write readiness in clustered deployments.

### Fixed

- Passed image blob payloads through to image-analysis graph automations (#74).
- Made the OpenAI-compatible chat connector honor `output_token_parameter=max_completion_tokens` metadata while preserving the default `max_tokens` request shape (#76).

## [v0.13.0] - 2026-09-12

### Added

- Added `object_store` blob backend configuration with first-class S3-compatible provider settings for AWS S3, MinIO, and LocalStack while retaining legacy `s3` aliases (#48).
- Made the local compose cluster start MinIO and use it as the default object-store blob backend for Mycel daemons (#48).

### Fixed

- Cleaned up production magic numbers by moving operational knobs into configuration and replacing storage/protocol literals with named constants (#46).

## [v0.12.0] - 2026-09-09

### Added

- Added hybrid search design/implementation planning and internal weighted reciprocal-rank fusion primitives for lexical + semantic search orchestration.

### Fixed

- Reduced K3s raft disruption gate flakes by retrying transient committed-read probes and treating restarted pod process availability, not Kubernetes readiness, as the active-disruption restart barrier (#42).

## [v0.11.1] - 2026-09-09

### Added

- Added third-party notices and license inventory for release compliance.

### Removed

- Removed deprecated root CLI commands: `mycel init`, `mycel acl`, and `mycel accounting`.

### Fixed

- Fixed raft backend transport churn by reusing pooled per-peer gRPC connections and bounding raft send timeouts.
- Made compose cluster release gates self-contained under `tests/compose/cluster`.
- Fixed K3s PVC replacement recovery so a same-node-ID raft member with empty persistent storage catches up instead of remaining stale after rejoin.

## [v0.11.0] - 2026-09-07

### Added

- Added lexical search v1: per-space/domain BM25 indexes, `SearchService` gRPC endpoints, freshness diagnostics, leader-owned indexing/forwarding seams, CLI search/status/rebuild commands, and operator documentation.

### Fixed

- Reduced raft-heavy release gate flakes by retrying transient lossless graph notification delivery failures and serializing raft-sensitive package phases by default.

## [v0.10.0] - 2026-09-04

### Added

- Added S3-backed blob payload storage for new blob uploads, with local storage remaining the default and existing local blobs remaining local (#6).
- Added REPL line editing and command history, with sensitive command filtering (#12).
- Added REPL paste-friendly command handling for semicolon-terminated commands, continuation lines, and pasted multi-command blocks (#5).

### Changed

- Moved product-facing query roadmap pages out of repository docs and replaced them with public-manual pointers (#14).
- Improved standalone daemon health semantics so a ready standalone node is not marked unhealthy solely because cluster admission does not apply (#17).

### Fixed

- Fixed `space` subcommands when run inside the REPL (#7).
- Fixed a backup scheduler retry-after state race after transient backup failures (#9).

## [v0.9.0] - 2026-08-31

### Added

- First public-release baseline for the MycelDB daemon and CLI.
- Open-source project documentation: README links, contributing guide, security policy, code of conduct, changelog, pull request template, issue templates, and gitleaks false-positive baseline.
- Operator-facing daemon/CLI coverage for spaces, domains, graph/query workflows, semantic/inference setup, automation, activity, backups, and raft/cluster reliability.

### Changed

- Documented daemon-only repository boundaries and SDK/API consumption guidance.
- Documented release validation expectations for daemon-only checks, public Go surface checks, docs checks, tests, builds, and cluster-sensitive gates.

## Release notes policy

For each release, add a dated section such as:

```md
## [v0.9.0] - YYYY-MM-DD

### Added
### Changed
### Deprecated
### Removed
### Fixed
### Security
```

Include notes for daemon behavior, CLI flags, configuration, storage formats, raft/clustering behavior, backup/restore behavior, authentication/authorization, public protobuf/API changes, migration requirements, and matching `mycel-api`/SDK versions.
