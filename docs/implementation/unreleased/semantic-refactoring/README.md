# Semantic refactoring implementation evidence

This directory tracks executable evidence and tranche plans for
[`semantic-retrieval-storage-refactoring-plan.md`](../semantic-retrieval-storage-refactoring-plan.md).
Technical Design Baseline 2.1 remains authoritative; ADR-SR-013 adds the
algorithm-tagged ANN-family amendment while preserving Gates 1–12 and every
existing authority, security and resource invariant.

## Current status

| Deliverable | Status | Evidence |
|---|---|---|
| Six-repository source/tree provenance | Complete | `mycel-lab/tests/reliability/baselines/semantic-refactoring-phase-0-v1.json` |
| API/generated SDK alignment at baseline | Complete | Go SDK `5d022e6b`; Rust bindings `67f202d2`; Rust API submodule alignment `1e5ba4e`; target API goldens `4b29a9b` |
| Non-destructive repository validation | Complete | [`baseline-validation-report.md`](baseline-validation-report.md) |
| Current daemon/package inventory | Complete | [`current-architecture-inventory.md`](current-architecture-inventory.md) |
| Console ownership/sensitive fixture inventory | Complete | `mycel-console/docs/implementation_plans/semantic_refactoring_phase_0_inventory.md` |
| Lab suites/provenance/replacement-ID inventory | Complete | `mycel-lab/docs/implementation/semantic-refactoring-phase-0-inventory.md` |
| Baseline performance and restart/failover/backup reports | Complete for Phase 0 | Checked-in ARM64 development microbenchmarks and approved digest-pinned operational reports cover semantic restart/recovery, scaling, Compose rolling restart, k3d Raft disruption and fresh-PVC backup/restore; scaling remains explicitly development-only and inconclusive |
| Architecture import-boundary golden/test | Complete | `internal/architecture/semantic_imports_test.go` and its checked-in cross-zone edge golden |
| Deterministic target reference datasets | Complete | Float32 conversion and edge cases, normalization boundaries, maximum dimensions, exact metrics/ties, BM25/BM25F, Boolean/phrase, graph filtering, RRF, structural GQL `SEARCH`, cache/resource limits and coverage-policy boundaries are checked in under `internal/search/reference/testdata` |
| Reusable disabled-by-default fault injection | Complete for Phase 0 | `internal/runtime/faultinject` is instance-scoped and tested; current vector append/sync/local-manifest and inference attempt/start/terminal boundaries are wired, while new transaction/snapshot boundaries activate in their owning phases |
| ADR register for Gates 1–12 | Complete | [`architecture-decision-register.md`](architecture-decision-register.md) |
| Target API descriptor golden | Complete | `target-api-services.json` plus generated `operation-rpc-map.json` freeze file/service/RPC/message, streaming, pagination, idempotency and capability contracts; source descriptor assertions land with owning API phases |
| Error-reason and capability registries | Complete | `mycel-api/docs/semantic-refactoring/error-reason-registry.json` and `capability-registry.json` |
| Compatibility/common-operation/introspection fixtures | Complete | `mycel-api/docs/semantic-refactoring/client-operability-contract.json` plus API validation script |
| Benchmark dataset/runner manifests | Complete | `mycel-lab/tests/reliability/benchmarks/semantic-refactoring-qualification-v1.json` pins four profiles, deterministic dataset identities/checksums, seeds, protocol, provenance and regression gates |
| Phase 0 exit review | Approved | [`phase-0-exit-review.md`](phase-0-exit-review.md) records the reviewed snapshot, operational findings and approval to begin Phase 1 |
| Phase 1 authoritative transaction foundation | Complete | [`phase-1-authoritative-transaction-implementation-plan.md`](phase-1-authoritative-transaction-implementation-plan.md) and [`phase-1-exit-review.md`](phase-1-exit-review.md) record the commit protocol, recovery, journal, snapshot, failover and repository-validation evidence |
| Phase 2 MVCC, canonical data and dependencies | Complete | [`phase-2-mvcc-canonical-data-dependencies-implementation-plan.md`](phase-2-mvcc-canonical-data-dependencies-implementation-plan.md) and [`phase-2-exit-review.md`](phase-2-exit-review.md) record the public contracts, stable identities, MVCC/retention, security overlays, dependencies, transaction-local rejection and cross-repository validation |
| Phase 3 schema, catalogs and inference control plane | Approved | [`phase-3-schema-catalog-inference-implementation-plan.md`](phase-3-schema-catalog-inference-implementation-plan.md) and [`phase-3-exit-review.md`](phase-3-exit-review.md) record the API, global claim authority, domain catalogs, schema planning, managed inference, SDK, Console, Lab and cross-repository exit evidence |
| Phase 3D schema planning and distributed backfills | Qualified | [`phase-3d-exit-qualification.md`](phase-3d-exit-qualification.md) records split-leader claim reconciliation, retirement fences, leased worker failover, crash/reclaim, canonical node/edge promotion and restart evidence |
| Phase 3E managed inference control plane | Qualified | [`phase-3e-exit-qualification.md`](phase-3e-exit-qualification.md) records scheduled attempt reconciliation, provider lost-response handling, deterministic failover, watch resume, restart and fail-closed legacy migration evidence |
| Phase 3F SDK, Console and Lab clients | Qualified | [`phase-3f-exit-qualification.md`](phase-3f-exit-qualification.md) records Go/Rust lifecycle and opaque-evidence helpers, complete Console replacement controls, write-only credential safety, four clean-source Lab scenarios and cross-repository client validation |
| Phase 4 embedding sets and authoritative vector storage | Approved | [`phase-4-embedding-sets-authoritative-vector-storage-implementation-plan.md`](phase-4-embedding-sets-authoritative-vector-storage-implementation-plan.md) and [`phase-4-exit-review.md`](phase-4-exit-review.md) record the additive APIs, exact Float32 authority, transaction-integrated vector storage, lifecycle/publication services, bounded recovery, managed generation, SDK, Console and clean-source Lab evidence |
| Phase 5 unified index catalog and exact vector retrieval | Approved | [`phase-5-unified-index-exact-retrieval-implementation-plan.md`](phase-5-unified-index-exact-retrieval-implementation-plan.md) and [`phase-5-exit-review.md`](phase-5-exit-review.md) record the authoritative index/security-population catalog, crash-safe replica-local Flat storage, leader-fenced online build/catch-up/readiness/activation recovery, exact snapshot/security-bound retrieval with independent coverage policies, managed query embeddings and continuations, complete daemon/SDK/Console surfaces, controlled exact benchmarks and four clean-source Lab scenarios |
| Phase 6 approximate vector acceleration | Closed and deferred without a production ANN selection — HNSW, Vamana, IVF-Flat and IVF-PQ failed the complete fixed qualification path; Flat/exact is the only production-vetted family, HNSW remains explicit experimental opt-in, and further ANN work requires a new architecture review | [`phase-6-approximate-vector-acceleration-implementation-plan.md`](phase-6-approximate-vector-acceleration-implementation-plan.md), [`phase-6h-hnsw-quality-scale-implementation-plan.md`](phase-6h-hnsw-quality-scale-implementation-plan.md), [`phase-6h8-global-navigation-feasibility-plan.md`](phase-6h8-global-navigation-feasibility-plan.md), accepted [`phase-6h8b-ann-family-design-review.md`](phase-6h8b-ann-family-design-review.md), [`baselines/phase6-development-arm64.json`](baselines/phase6-development-arm64.json), [`baselines/phase6h1-tuning-development-arm64.json`](baselines/phase6h1-tuning-development-arm64.json), [`baselines/phase6h2-format-v2-validation.json`](baselines/phase6h2-format-v2-validation.json), [`baselines/phase6h3-standardized-construction-validation.json`](baselines/phase6h3-standardized-construction-validation.json), [`baselines/phase6h4-segmented-storage-development-arm64.json`](baselines/phase6h4-segmented-storage-development-arm64.json), [`baselines/phase6h5-segmented-ann-execution-validation.json`](baselines/phase6h5-segmented-ann-execution-validation.json), [`baselines/phase6h6-parameter-selection-development-arm64.json`](baselines/phase6h6-parameter-selection-development-arm64.json), [`baselines/phase6h7-segmented-recovery-validation.json`](baselines/phase6h7-segmented-recovery-validation.json), [`baselines/phase6h8-million-vector-release-arm64.json`](baselines/phase6h8-million-vector-release-arm64.json), [`baselines/phase6h8-progressive-fanout-diagnostic-arm64.json`](baselines/phase6h8-progressive-fanout-diagnostic-arm64.json), [`baselines/phase6h8a-global-navigation-feasibility-fixtures.json`](baselines/phase6h8a-global-navigation-feasibility-fixtures.json), [`baselines/phase6h8a-packed-global-navigation-source.json`](baselines/phase6h8a-packed-global-navigation-source.json), [`baselines/phase6h8a-global-navigation-100k-stress-matrix-arm64.json`](baselines/phase6h8a-global-navigation-100k-stress-matrix-arm64.json), [`baselines/phase6h8a-global-hnsw-topology-upper-bounds-arm64.json`](baselines/phase6h8a-global-hnsw-topology-upper-bounds-arm64.json), [`baselines/phase6h8b-vamana-100k-stress-upper-bounds-arm64.json`](baselines/phase6h8b-vamana-100k-stress-upper-bounds-arm64.json) and [`baselines/phase6-million-vector-arm64-attempt.json`](baselines/phase6-million-vector-arm64-attempt.json) record the published HNSW/retrieval/client work, fixed representative/stress ground truth, standardized diversified construction, atomic segmented storage, bounded concurrent segmented execution, and the selected 100,000 × 768 ARM64 finalist (`M=16`, `M0=32`, `efConstruction=200`, 25,000-entry segments, direct diversified navigation, effort 200 generally and 1,600 for inner product). Non-destructive 6H.7 now covers segmented restart/search, aggregate corruption fencing, predecessor preservation, promoted-replica rebuild after local loss, cancellation cleanup, race safety, and traversal-time revocation/erasure scoring fences. The clean native ARM64 6H.8 release run improved unfiltered stress recall to `0.839` but failed recall, p95 and zero-truncation gates because equal effort-1,600 fan-out exhausted the fixed 500,000-candidate budget across forty segments. The release runner now fails fast after cold gate failure. Seven bounded progressive strategies removed truncation but failed recall and latency, so independent-segment score routing is rejected. The approved 6H.8A checkpoint evaluates one checksummed logically global HNSW topology with compact deterministic navigation representations and bounded physical capture/build units; deterministic projected Float32/signed-int8 fixtures, exact-range/progressive-selection coverage oracles, a packed cross-range global builder/search source and an environment-gated 100,000-vector matrix runner remain isolated from serving. The first ARM64 stress screen rejected projected signed-int8 at effort 4,096 (`0.667 / 0.516 / 0.368 / 1.000` recall), projected Float32, and the full-dimensional control. The final full-dimensional controls also failed: `M=16` with upper-beam 64 reached only `0.695 / 0.668 / 0.589 / 1.000`, and `M=32`, `M0=64`, `efConstruction=400` reached `0.946 / 0.903 / 0.857 / 1.000` with `63.696625 ms` unfiltered p95. HNSW is therefore rejected for the random high-dimensional inner-product stress contract under the unchanged gates; no dimension, encoding or HNSW topology is selected, and another million-vector run remains blocked pending an explicit ANN-family design review. The 25,000/10,000 adaptive crossover remains benchmark-only; production adaptive defaults remain disabled, no ANN family is selected, and any renewed qualification requires a new architecture review. [`phase-6-closure-review.md`](phase-6-closure-review.md) records the closure decision and authorizes Phase 7 without waiving the failed ANN gates. |
| Phase 7 native lexical core and physical format | Approved | [`phase-7-native-lexical-core-implementation-plan.md`](phase-7-native-lexical-core-implementation-plan.md) records the side-by-side target boundary and tranche gates; [`phase-7a-lexical-target-format-contract.md`](phase-7a-lexical-target-format-contract.md), [`phase-7c-lexical-analyzer-document-contract.md`](phase-7c-lexical-analyzer-document-contract.md), and [`phase-7d-lexical-target-segment-contract.md`](phase-7d-lexical-target-segment-contract.md) freeze the format, analyzer/document and immutable-segment contracts; [`phase-7e-lexical-ranking-statistics-contract.md`](phase-7e-lexical-ranking-statistics-contract.md) records exact evaluation and BM25/BM25F; [`phase-7f-lexical-generation-recovery-contract.md`](phase-7f-lexical-generation-recovery-contract.md) records encrypted manifests, merge, pinning and recovery; [`phase-7-exit-review.md`](phase-7-exit-review.md) approves Phase 8 implementation while preserving the explicit serving-cutover gate; [`baselines/phase7h-native-lexical-development-arm64.json`](baselines/phase7h-native-lexical-development-arm64.json) records clean-source qualification and development-native benchmark evidence without a production performance claim. |
| Phase 8 snapshot-complete lexical serving and cutover | Approved | [`phase-8-lexical-serving-cutover-implementation-plan.md`](phase-8-lexical-serving-cutover-implementation-plan.md) records typed lexical Execute/Explain, exact DAAT, coherent read views and retained revisions, authorization-first fallback, production native runtime registration, persistent standalone cutover, system-Raft all-member promotion/rollback authority, restart and leader-change recovery, SDK/Console delivery, and expanded Lab source qualification; [`phase-8-exit-review.md`](phase-8-exit-review.md) records clean synchronized approval and authorizes Phase 9. |
| Phase 9 shared retrieval planning and execution | Approved | [`phase-9-shared-retrieval-planning-execution-implementation-plan.md`](phase-9-shared-retrieval-planning-execution-implementation-plan.md) records the typed QueryService contract, structural direct GQL `SEARCH`, neutral logical/physical operators, execution-wide limits, plan-template cache, unified cursors, SDK/Console delivery and Lab exit gates; [`phase-9-exit-review.md`](phase-9-exit-review.md) records clean synchronized qualification and approval. |
| Phase 10 Search Profiles, graph-assisted retrieval and hybrid fusion | Approved | [`phase-10-search-profiles-hybrid-retrieval-implementation-plan.md`](phase-10-search-profiles-hybrid-retrieval-implementation-plan.md) records the coordinated public contract, authoritative profile catalog, neutral compilation, projection, graph roles, weighted RRF, clients, Console and Lab gates; [`phase-10-exit-review.md`](phase-10-exit-review.md) records synchronized clean-source qualification and approval. |
| Phase 11 managed inference, generation cutover and replacement qualification | Approved for the non-destructive replacement scope; destructive storage mutation and operational cutover remain deferred | [`phase-11-managed-inference-generation-cutover-implementation-plan.md`](phase-11-managed-inference-generation-cutover-implementation-plan.md) records authoritative managed/external generation, replacement maintenance, guarded retrieval-storage inspection/planning/apply, clients, Console and Lab gates; [`phase-11-exit-review.md`](phase-11-exit-review.md) records synchronized clean-source qualification, the final fail-closed storage action disposition and retained approval boundaries. |
| Phase 12 obsolete semantic surface removal | Approved for qualified public/client removal; persisted-format destruction, operational cutover and release metadata advancement remain deferred | [`phase-12-obsolete-semantic-surface-removal-implementation-plan.md`](phase-12-obsolete-semantic-surface-removal-implementation-plan.md) records the removal boundary; [`phase-12-exit-review.md`](phase-12-exit-review.md) records synchronized descriptor, daemon, SDK, Console, legacy-fence and Lab qualification. |
| Phase 13 distributed hardening, benchmarks and release evidence | Approved for the authorized non-destructive hardening, correctness and release-evidence scope; destructive execution, live contracts, production performance, publication and v0.27 metadata remain deferred | [`phase-13-distributed-hardening-release-evidence-implementation-plan.md`](phase-13-distributed-hardening-release-evidence-implementation-plan.md) records the tranches; [`phase-13-exit-review.md`](phase-13-exit-review.md) records synchronized correctness qualification and the exact deferred boundaries; [`phase-13-metric-registry.json`](phase-13-metric-registry.json) freezes bounded metrics; [`phase-13-gap-inventory.json`](phase-13-gap-inventory.json) preserves approval-bound gaps and the Phase 6 ANN closure. |

## Baseline rules

- A historical semantic or Lab pass qualifies only its exact pinned contract and
  cannot be relabeled as replacement evidence.
- Source revisions and trees must be full Git object IDs. Images require immutable
  digests. Floating branches, tags or `latest` images are invalid evidence.
- The original source baseline is non-destructive. Actual Compose/k3d evidence
  is recorded separately in the operational execution manifest and does not
  establish a release performance claim.
- Generated bindings are produced from the pinned API checkout and are never
  hand-edited.
- Phase 0 changes must not alter daemon behavior or migrate/reset user data.

## Phase 1 tranche

Phase 1 is implementation-complete and preserves the existing graph API while
moving graph commits, revisions and logical journal publication onto one
authoritative consistency-domain transaction. The implementation and validation
evidence is recorded in
[`phase-1-exit-review.md`](phase-1-exit-review.md).

Phase 2 is complete under
[`phase-2-exit-review.md`](phase-2-exit-review.md). Phase 3 is approved under
[`phase-3-exit-review.md`](phase-3-exit-review.md). Phase 4 is approved under
[`phase-4-exit-review.md`](phase-4-exit-review.md), with its tranche record in
[`phase-4-embedding-sets-authoritative-vector-storage-implementation-plan.md`](phase-4-embedding-sets-authoritative-vector-storage-implementation-plan.md). Phase 5 is approved under
[`phase-5-exit-review.md`](phase-5-exit-review.md). Phase 6 is closed and deferred
without a production ANN selection under
[`phase-6-closure-review.md`](phase-6-closure-review.md). Phase 7 implementation
is complete under
[`phase-7-native-lexical-core-implementation-plan.md`](phase-7-native-lexical-core-implementation-plan.md),
with exit approval recorded in
[`phase-7-exit-review.md`](phase-7-exit-review.md). Phase 8 is approved under
[`phase-8-exit-review.md`](phase-8-exit-review.md), with its tranche record in
[`phase-8-lexical-serving-cutover-implementation-plan.md`](phase-8-lexical-serving-cutover-implementation-plan.md). Phase 9 is approved under
[`phase-9-exit-review.md`](phase-9-exit-review.md), with its tranche record in
[`phase-9-shared-retrieval-planning-execution-implementation-plan.md`](phase-9-shared-retrieval-planning-execution-implementation-plan.md). Phase 10 is approved under
[`phase-10-exit-review.md`](phase-10-exit-review.md), with its tranche record in
[`phase-10-search-profiles-hybrid-retrieval-implementation-plan.md`](phase-10-search-profiles-hybrid-retrieval-implementation-plan.md). Phase 11 is approved for its non-destructive replacement scope under
[`phase-11-exit-review.md`](phase-11-exit-review.md), with its tranche record in
[`phase-11-managed-inference-generation-cutover-implementation-plan.md`](phase-11-managed-inference-generation-cutover-implementation-plan.md); ambiguous archive, authoritative reset and destructive operational cutover remain deferred. Phase 12 is approved for qualified public/client removal under
[`phase-12-exit-review.md`](phase-12-exit-review.md), with its removal boundary recorded in
[`phase-12-obsolete-semantic-surface-removal-implementation-plan.md`](phase-12-obsolete-semantic-surface-removal-implementation-plan.md); persisted-format destruction and operational cutover remain deferred. Phase 13 is active under
[`phase-13-distributed-hardening-release-evidence-implementation-plan.md`](phase-13-distributed-hardening-release-evidence-implementation-plan.md), with its authorized non-destructive scope approved under
[`phase-13-exit-review.md`](phase-13-exit-review.md); destructive environments, live-contract qualification, dedicated-host claims, release publication and v0.27 metadata remain deferred.
The global embedding-type authority now includes linearizable system-Raft reads,
immutable structural contracts, deterministic seeds, durable claims and fences,
permanent tombstones, and persisted retirement operations that remain waiting
across restart/snapshot until partition acknowledgements reconcile them. Operator
reconciliation now verifies linearizable authoritative definition/profile roots,
repairs lost bind/release acknowledgements from local `BOUND`, `ABANDONED`, and
`DELETED` evidence, and converts missing or contradictory roots into durable
`UNRESOLVED` retirement fences. Domain schema/catalog aggregates are now a
first-class graph transaction family: direct, WAL and Raft commits share the
prepared-record protocol and domain watermark; stale plans/catalog writes fence on
the same domain revision; checkpoints, graph snapshots and deterministic legacy
migration preserve complete schema history; and corrupt or missing committed
schema records fail closed. The legacy schema store is now a compatibility
projection, with authoritative graph values and tombstones taking precedence.
Tranche 3D now resolves schema embedding-type, analyzer, inference-profile and
budget-policy defaults to exact immutable identities and structural fingerprints,
compiles field/analyzer affected-index maps, and atomically installs schema-issued
embedding definition versions with local `BOUND` claim evidence. Claim reservation
precedes partition apply, definitive rejection persists `ABANDONED` before global
release, and lost binding acknowledgement remains conservatively reserved for the
existing reconciliation path. The schema DSL and planner now emit deterministic
`PROMOTE_DYNAMIC_FIELD` and `BACKFILL` actions; the authoritative domain aggregate
persists idempotent pending work plus resumable state, counters and opaque
checkpoints without running scans or providers in Raft apply. Bounded worker leases
now carry an owner, fencing generation, expiry, heartbeat, retry time and exact
progress preconditions; expired work is reclaimed after partition-leader failover
and stale workers cannot checkpoint or complete it. A daemon worker executes
bounded dynamic-field batches through ordinary graph transactions, migrates dynamic
data references to stable field identities, resumes after cursor expiry by safely
rescanning already-idempotent work, and preserves fixed read-snapshot lease
semantics. Tranche 3D intentionally left embedding backfill intent pending rather than
introducing a replacement vector service early. Tranche 4G now executes that
intent through the authoritative embedding-set lifecycle without enabling a
replacement search index or retrieval path. Automatic
claim reconciliation now repairs lost bind/release acknowledgements from
linearizable local-root evidence, skips transiently unavailable roots, and persists
missing or contradictory roots as `UNRESOLVED` retirement fences. Reconciliation
runs from each root authority leader even when system-Raft and partition-Raft
leaders are split; locally applied global state is scheduling evidence only and the
system-Raft mutation revalidates the authoritative transition. Direct compatibility
writes reject managed directives so they cannot bypass planning or claim
coordination. Multi-node evidence covers split-leader claim convergence, durable
retirement fences, lease convergence, leadership-loss checkpoint fencing, crash
after graph commit, idempotent reclaim, canonical node/edge promotion, completion
and restart. Tranche 3D is qualified under
[`phase-3d-exit-qualification.md`](phase-3d-exit-qualification.md). Destructive
operational qualification remains separately deferred and approval-bound. The replacement inference authority now includes
system-Raft-replicated endpoint/model/capability,
immutable capability-bound price-definition versions, profile-version,
budget-policy-version, and write-only credential resources with
exact dependency fingerprints, deterministic routing, global embedding-type claims,
encrypted immutable secret versions, opaque authorization revisions, revocation and
erasure, revisioned credential grants and authorization policies with exact scoped
selectors and retirement fences, atomic admission and budget reservation,
provider-start authorization fences before secret access, duplicate-attempt
suppression, start-time linearizable embedding-type fingerprint/dimension checks,
authoritative integer-micro cost reservation and reconciliation, conservative
ambiguous charging, append-only sanitized attempt evidence,
budget-usage projection, encrypted local projection persistence, replay, restart,
and snapshot coverage. Inference control state version 6 migrates earlier formats
while preserving their existing catalog and budget fingerprints. Go and Rust SDK helpers preserve opaque attempt evidence,
the Console exposes a sanitized authoritative-attempt surface, and Mycel Lab pins
a non-destructive Phase 3 attempt contract fixture. Transitional runtime invocation
and semantic embedding adapters now detect exact managed profile-version references,
reserve through the authoritative attempt state machine, fence provider access, and
retain legacy policy/usage projections only as compatibility evidence. Missing price
authority still fails closed, while cost-limited budgets that pin an exact active
price-definition version now reserve and charge through authoritative attempt state.
A system-leader-only runtime reconciler now finalizes expired pre-start attempts and
conservatively marks post-start lost responses `AMBIGUOUS`. Multi-node evidence
covers one-call terminal-publication loss, duplicate suppression after failover,
deterministic route failover and retry limits, terminal replay, watch resume and
restart. Deterministic legacy endpoint, non-embedding model and capability mappings
create stable version-one replacement resources; ambiguous types, credentials,
mutable aliases, accounting evidence and target conflicts fail closed before any
partial replacement write. Tranche 3E is qualified under
[`phase-3e-exit-qualification.md`](phase-3e-exit-qualification.md). Tranche 3F now
has aligned Go/Rust pagination and opaque evidence helpers, typed schema-plan and
capability models, reconnectable inference-attempt cursors, write-only credential
operations, a capability-gated Console replacement control-plane overview, and a
managed schema validate/plan/review/apply controller with server-retained opaque
plan evidence. A non-destructive Lab client/recovery/migration fixture is also
pinned. Console now also manages embedding-type creation, immutable numerical
contracts, metadata, deprecation/reactivation, retirement/deletion operations,
and usage-claim diagnostics/reconciliation without exposing etags or structural
fingerprints to TypeScript. Analyzer management now also covers domain-scoped
parent creation, typed immutable index/search pipelines, active-version
selection, deprecation/reactivation, retirement, deletion, diagnostics, and
usage references. The Tauri boundary derives all analyzer etags from freshly
read server resources and publishes revisions as decimal strings.
Embedding-definition management now covers exact embedding-type selection,
source bindings, managed/query profile and budget dependencies, parameter values,
active-version selection, lifecycle operations, usage references, and the durable
usage-claim identity without exposing etags or structural fingerprints. Managed
inference-profile management now covers parent/version creation, exact immutable
model preprocessing/output contracts copied inside Rust, route and credential
selection, privacy requirements, embedding-type claims, budget dependencies,
default parameters, activation, lifecycle operations, deletion, diagnostics,
dependency rendering, and usage references. Managed inference-budget management
now covers parent/version creation, operations and usage modes, request/attempt,
concurrency, batching, token, duration, and exact integer-micros cost limits,
price-version dependencies, active-version selection, diagnostics, and scoped
authoritative usage. Managed inference authorization now covers exact owner and
workload scopes, operations, workload modes, profile/endpoint/model/capability
version selectors, actor/on-behalf-of identities, privacy requirements, data
classes, token/request limits, priority, expiration, current grant revocation,
and current policy expiration. Restrictive policy creation and current-state
invalidation require explicit Console review. Tauri fetches the current grant or
policy before mutation and Rust derives the mandatory opaque etag precondition;
TypeScript receives neither etags nor opaque authorization-revision evidence.
Managed credential controls now cover metadata-only reads, write-only creation
and rotation, active/disabled/revoked transitions, and deletion with secret-version
erasure. Tauri fetches current credential metadata before rotation, status, or
deletion and Rust derives the mandatory opaque etag precondition. Go status,
rotation, and deletion helpers likewise fetch current metadata for every mutation
and reject caller-supplied preconditions. Console clears
secret form state immediately, zeroes transient byte arrays, requires explicit
review for every current-state transition, requires a bounded revocation reason,
and permits deletion only from the server-enforced revoked state. Credential
metadata exposed to TypeScript omits etags and opaque authorization revisions;
secret-version numbers remain decimal strings. Replacement inference catalog
management now covers endpoint, model, capability, and exact price-definition
roots, immutable version creation, active-version selection, retirement,
dependency evidence, readiness, and diagnostics. Go mutations re-read current
roots or versions and reject caller preconditions; Tauri also reads current
resources before Rust derives mandatory etag preconditions. TypeScript supplies
neither etags nor fingerprints. Model creation and versioning require an exact
server model-version contract source; Rust installs model kind, embedding-type
evidence, preprocessing/output contracts, and fingerprints. Catalog versions,
limits, token capacities, and integer-micros prices remain decimal strings.
Sensitive endpoint and capability parameter definitions expose no defaults,
allowed values, or persisted values. All JavaScript-visible 64-bit counters and
resource revisions remain decimal strings. Executable Lab drivers and the full
cross-repository Phase 3 exit review are complete; Phase 4 now owns physical
embedding-set generation, authoritative vector bytes and publication. Phase 4
Tranches 4A through 4G are complete: graph Raft snapshot format 9 now transports
checksummed authoritative vector families in bounded chunks, resumable install
keeps replicas unready through full validation, quiesced backups preserve exact
segments and mapping tables, and conditional compaction publishes durable
replica-local mapping generations while pinned readers retain predecessor files.
Leased embedding backfills now obtain fixed authorized source snapshots, reserve
and fence managed inference attempts, durably stage and finalize exact Float32
vectors before attempt success, reject ambiguous outcomes, and publish through the
common source-preconditioned set path with restart and leader-failover resume.
Tranche 4H adds matching Go/Rust exact-byte, digest, resumable upload,
pagination/export and opaque-evidence helpers; a capability-gated Console
lifecycle whose Tauri boundary retains vectors and evidence; and four clean-source,
redacted, non-destructive Lab scenarios. Phase 4 is approved under
[`phase-4-exit-review.md`](phase-4-exit-review.md). Replacement index and retrieval
execution remains Phase 5.

Future destructive or release-qualification runs remain separately
approval-bound and must use immutable images, exact source provenance and dedicated
artifact roots.
