# Semantic retrieval and storage refactoring implementation plan

## Status

Phases 0 through 5 and 7 through 11 are complete and approved within their
recorded boundaries. Phase 6 implemented and qualified multiple
approximate-vector families, but no family met the fixed production gates. The
Phase 6 ANN objective is therefore closed and deferred: Flat/exact remains the
only production-vetted vector path, HNSW remains explicit experimental opt-in,
and Vamana plus IVF variants remain qualification-only. Further ANN work
requires a new architecture review.

Phase 12 is complete and approved within its recorded public/client removal
boundary. Phase 13 is the active implementation phase on the coordinated
`refactor_retrieval_phase13` branches under
[`semantic-refactoring/phase-13-distributed-hardening-release-evidence-implementation-plan.md`](semantic-refactoring/phase-13-distributed-hardening-release-evidence-implementation-plan.md).
Ambiguous archive, authoritative reset, destructive operational cutover,
dedicated-host performance qualification and production release claims remain
closed unless separately approved.

Repositories:

- `mycel-api`
- `mycel`
- `mycel-go-sdk`
- `mycel-rust-sdk`
- `mycel-console`
- `mycel-lab`

The authoritative architecture is
[`docs/design/semantic-refactoring.md`](../../design/semantic-refactoring.md),
Technical Design Baseline 2.0. This plan maps that design to the current
repositories and divides the work into independently testable phases. No phase
may leave the daemon unable to start, existing graph operations unusable, or a
new public RPC registered without a working implementation.

The system is pre-production. Public compatibility and a deprecation period are
not required, but replacement APIs and storage paths must be complete before the
old semantic APIs and components are removed. Persisted data is never deleted
silently; incompatible data requires an explicit migration or reset decision.
This revision of the plan has been reconciled with the design's authoritative
transaction substrate, global embedding-type ownership, managed inference,
security-revision, direct-Raft vector, and bounded snapshot-completeness
contracts.

## Relationship to adjacent implementation plans

- [`projection-materialization-plan.md`](projection-materialization-plan.md)
  remains reusable for replica-local definition, frontier, fencing, checkpoint,
  manifest, and publication mechanics. This plan supersedes it wherever the old
  semantic pilot treats vector records or semantic stores as rebuildable
  projection state: embedding metadata and authoritative vector bytes now
  participate in the owning data consistency domain's transaction substrate.
- [`atomic-inference-budget-enforcement.md`](atomic-inference-budget-enforcement.md)
  remains reusable internal machinery for managed query embeddings, semantic
  maintenance, automation, and procedures. It does not define a client-created
  public budget scope.
- The procedure inference observability/control plans remain authoritative for
  procedure attempt ledgers and procedure-specific kill switches. This plan
  reuses the inference profiles, grants, credential, endpoint, authorization,
  budget, and sanitized-attempt foundations without merging procedure execution
  state into retrieval storage.
- `mycel-console` remains a version-pinned operator client through the Rust SDK
  and a narrow Tauri bridge; it gains no Console-only daemon authority. New React
  work follows its feature-owned API/model/controller boundaries and Playwright
  belongs there.
- `mycel-lab` remains the deterministic Compose/k3d reliability and benchmark
  harness. Existing semantic suites are migrated to replacement contracts rather
  than treated as reusable qualification evidence.

## Delivery rules

1. Work on the coordinated branch for the active phase, based on each
   repository's current `develop` branch. Phase 7 uses
   `refactor_retrieval_phase7`; published phase branches are advanced only with
   additive commits and are never rebased or rewritten.
2. The contract order for every public tranche is:
   `mycel-api` -> generated daemon bindings -> daemon core and adapters -> Go
   SDK -> Rust SDK -> Mycel Console Tauri/UI -> Mycel Lab and cross-repository
   acceptance tests.
3. Generated protobuf bindings are never hand-edited.
4. New service definitions may land before their implementation, but the daemon
   must not register the service until every advertised method is functional.
5. During migration, each request has exactly one authoritative execution path.
   Side-effect-free planning and result comparison may be shadowed; writes and
   maintenance work must never execute in both old and new stacks.
6. Graph and authoritative retrieval writes remain Raft-owned. Acknowledged
   commits survive leader changes, replay, snapshot installation, and restart.
7. Derived indexes fail closed when their provenance, source frontier,
   configuration, or local artifact cannot be certified.
8. Exact requests never silently approximate. Incomplete coverage, fallback,
   truncation, and partial results are explicit.
9. Managed provider invocation remains a supported MycelDB capability for query
   embeddings, semantic maintenance, automation, and procedures. Provider calls
   occur only through the authorized inference subsystem, never inside
   deterministic Raft apply or while holding graph/Raft publication-critical
   locks. External generation and caller-supplied typed vectors remain optional
   additional paths.
10. Every phase includes unit, failure, persistence, and integration coverage
    appropriate to the changed boundary.

## Current repository baseline

### `mycel-api`

Current contracts are all under `v1` and include:

- client graph, schema, query, semantic, lexical/hybrid search, and graph-change
  APIs;
- admin semantic generation-rule, semantic maintenance, semantic migration,
  inference, schema, and lexical-maintenance APIs;
- natural-language semantic requests whose query embedding is produced by the
  daemon;
- semantic generation rules that combine source selection, provider routing,
  maintenance, storage, and search concerns.

The replacement contracts will remain additive until cutover. At removal,
retained messages must reserve deleted field numbers and names. Protobuf cannot
reserve deleted top-level service or message names, so those removals must also
be recorded in a checked-in removed-symbol ledger and reviewed through an
explicit Buf breaking-change report.

### `mycel`

Reusable foundations already exist:

- Raft group routing and composite state machines under
  `internal/clustering/consensus`;
- graph transactions and conflict checks under `internal/graph/storage` and
  `internal/graph/service`;
- a durable graph-change journal under `internal/graph/journal`, included in
  graph Raft snapshots, with per-consumer checkpoints and conservative
  compaction;
- common projection definitions, desired frontiers, checkpoints, replica
  status, publication, and artifact manifests under `internal/projection`;
- schema DSL/model/compile packages under `internal/schema`;
- separate embedding catalog/domain packages under `internal/embedding`;
- a native lexical analyzer, segment store, BM25 search path, projection
  integration, and compaction under `internal/search/lexical`;
- neutral logical, physical, and execution layers under `internal/query`;
- hybrid rank fusion under `internal/search/hybrid`;
- three-node Raft, snapshot, routing, backup/restore, and readiness test
  harnesses.

The main gaps are:

- graph, schema/catalog, semantic metadata, and vector data are separate
  authoritative stores without one visible cross-store commit watermark;
- the current journal describes graph changes rather than all authoritative
  catalog, dependency, embedding, and publication changes;
- graph nodes still retain legacy `Content`, `BlobRef`, and `Props` fields;
- schema fields do not have durable stable field identities or field revisions;
- `internal/semantic/model` combines generation policy, provider routing,
  maintenance, vector records, indexes, and transitional aliases;
- `SemanticIndexID`, `AdvancedEmbeddingRecord`, and semantic-index-oriented file
  paths remain in active storage interfaces;
- vectors are represented as semantic records rather than immutable embedding
  sets with authoritative numerical storage;
- index definitions, versions, local generations, consistency policies, and
  read views are not managed through one retrieval-wide contract;
- lexical read state does not yet implement the complete base + searchable
  delta + revision-compatible statistics contract in the target design;
- public search adapters still own compatibility and orchestration logic that
  belongs in the shared query engine;
- daemon-owned semantic dirty work, backfill, provider routing, and budgets are
  coupled to the old semantic model instead of reusable inference profiles,
  generic derived-data work, and authoritative publication preconditions;
- current security checks do not yet expose the separate data-snapshot and
  current authorization/security-revision contract required by historical
  retrieval;
- embedding types are not yet owned by one DBMS-scoped global authority with
  durable partition usage claims and coordinated retirement.

### SDKs

Both SDKs commit generated bindings and expose convenience wrappers around the
current semantic and search APIs. They need generated support and idiomatic
helpers for the replacement catalog, embedding-set, derived-data, typed
retrieval, index, inference-control, managed-maintenance, and Search Profile
services. Old semantic helpers are removed only in the removal phase.

### `mycel-console`

The Console pins an exact local `mycel-rust-sdk` contract in
`src-tauri/Cargo.toml` and hard-codes matching compatibility metadata. Its Tauri
bridge currently owns legacy `semantic.rs`, `semantic_maintenance.rs`,
`lexical.rs`, inference and schema adapters; React types and routes expose
Semantic Rules, Vector Stores and separate lexical/direct-semantic search. GQL
execution sends no parameters, many commands reduce SDK failures to strings,
legacy graph revisions use JavaScript numbers, semantic capabilities/roles are
hard-coded, and no Playwright harness exists. Replacement work must preserve
write-only secrets/raw vectors, opaque revisions, structured errors, capability
scope and explicit confirmation workflows while removing old semantic routes.

### `mycel-lab`

Mycel Lab is a Go reliability/benchmark harness pinned to a released Go SDK and
contains extensive legacy semantic graph-index suites, provider emulators,
Compose/k3d environments and artifact-safety controls. Those scenarios currently
provision semantic rules/indexes and invoke old semantic/search/maintenance APIs.
They must be migrated to exact replacement API/SDK/image identities, retain
fail-closed redaction and destructive-run approval, and produce new evidence;
old passes do not qualify this refactor.

## Dependency and ownership direction

The target dependency direction is:

```text
Raft command and partition routing
              |
              v
  authoritative transaction substrate
      /        |          |          \
   graph    catalog    dependencies   embeddings/vectors
      \        |          |          /
       committed logical change journal
              |
              v
 projection registry + maintenance scheduler
      /                         \
 lexical generations       vector generations
      \                         /
        snapshot-bound index read views
                    |
                    v
 logical/physical query planning and execution
                    |
                    v
 daemon gRPC adapters and SDKs
          /                     \
 Mycel Console             Mycel Lab actors
 operator workflows        acceptance/qualification
```

The exact package layout may evolve after ADR review, but ownership should
converge on:

```text
internal/commit/               authoritative transaction substrate, family records,
                               one commit log, visible watermark, recovery,
                               snapshot boundary and logical journal
internal/derived/              DataRef, provenance, reverse dependencies,
                               freshness and invalidation
internal/embedding/            type/definition/set domain and authoritative
                               metadata services
internal/vector/               authoritative segments, location table, read
                               handles, kernels, exact and ANN accelerators
internal/index/                logical catalog, versions, generations, scheduler,
                               read-view contracts
internal/search/model/         shared freshness/coverage/accuracy policies,
                               results, evidence and diagnostics
internal/search/lexical/       analyzers, documents, codecs, segments, statistics,
                               deltas, merges and lexical operators
internal/search/profile/       versioned Search Profiles and parameter binding
internal/query/                shared logical/physical planning and execution
internal/inference/            immutable profile/endpoint/model/capability and
                               provider-budget versions, type-compatible route
                               resolution, credential grants/revocation, one
                               authoritative sanitized attempt stream and provider
                               invocation
internal/daemon/api/           authentication, routing, protobuf mapping and
                               gRPC status mapping only
```

`internal/query`, `internal/search/model`, and numerical/reference packages must
not import `internal/daemon` or generated protobuf packages.

## Public contract shape

Gate 10 freezes the following target names and conventions. The intended
additive files and services are:

### Management

- `mycel/admin/v1/embedding_type.proto`
  - `AdminEmbeddingTypeService`
- `mycel/admin/v1/embedding_definition.proto`
  - `AdminEmbeddingDefinitionService`
- `mycel/admin/v1/analyzer.proto`
  - `AdminAnalyzerService`
- `mycel/admin/v1/index.proto`
  - `AdminIndexService`
- `mycel/admin/v1/search_profile.proto`
  - `AdminSearchProfileService`
- inference-management contracts, split into files as appropriate, exposing
  `AdminInferenceCatalogService`, `AdminInferenceProfileService`,
  `AdminInferenceCredentialService`, `AdminInferenceAuthorizationService`,
  `AdminInferenceBudgetService`, and `AdminInferenceAttemptService`; these own
  stable resources with immutable profile, endpoint, model, capability and
  provider-budget versions, encrypted versioned secret references, revisioned
  credential grants/policies, current revocation, deterministic route policy,
  daemon-owned budget scopes and one authoritative sanitized attempt stream
- `mycel/admin/v1/retrieval_maintenance.proto`
  - `AdminRetrievalMaintenanceService`
- `mycel/admin/v1/retrieval_storage.proto`
  - `AdminRetrievalStorageService` for inspect, plan, apply, and operation
    monitoring of migration, rebuild, archive, and reset actions
- additions to schema management for `ValidateSchema`, `PlanSchema`, and
  revision-bound `ApplySchema`

### Data, query, and operations

- `mycel/client/v1/embedding.proto`
  - `EmbeddingService` for set lifecycle, batch upload, publication, retrieval,
    export, and deletion
- `mycel/client/v1/derived_data.proto`
  - `DerivedDataService` for stale/missing discovery, source snapshots,
    preconditioned publication, and invalidation subscription
- `AdminRetrievalMaintenanceService` operations for managed generation/backfill,
  reconciliation, rebuild status, cancellation, and long-running operation
  tracking
- `mycel/client/v1/retrieval.proto`
  - `RetrievalService` with `ExecuteRetrieval`, `ExplainRetrieval`,
    `ExecuteSearchProfile`, and `ExplainSearchProfile`; one typed retrieval
    specification covers lexical, vector, and composed/hybrid execution
- `QueryService` revisions for the Mycel GQL `SEARCH` clause, typed GQL
  parameters including typed Float32 vectors, retrieval score/rank/evidence
  projections, resolved resource-limit evidence and grammar-extension version
- shared retrieval policy and evidence messages, either in
  `mycel/common/v1/retrieval.proto` or the client retrieval file
- retain or revise authorized inference invocation contracts where direct
  invocation is a supported capability; query embedding itself remains owned by
  retrieval execution rather than an application-side orchestration requirement

Public requests expose logical IDs and revision tokens only. They never expose
vector slots, segment-local document IDs, local filesystem paths, credentials,
or provider response bodies.

Each replacement vector retrieval path accepts exactly one query input through a
protobuf `oneof`: natural-language text resolved through a pinned authorized
inference profile, or a caller-supplied vector with an explicit compatible
embedding type. A path never accepts both and has no precedence rule; Search
Profiles may bind different exclusive inputs to different paths. Managed query
embedding, managed stored-embedding generation, external publication, and caller-
supplied typed vectors all publish or execute through the same type,
authorization, budget, provenance, and error contracts.

Target services remain in the existing `v1` packages for this pre-product
breaking cutover. They use authoritative `*_id` foreign references; keys and
labels are not alternative identities. Versioned resources have immutable
version IDs, explicit lifecycle/activation, opaque etags, typed enums/timestamps,
and idempotency keys for retryable effects. Target APIs remove `Semantic*` and
`IntelligenceAccess*` names after replacement qualification.

Common read contracts define `DomainRevision` as consistency-domain ID plus the
domain-local committed-transaction revision. A read context selects latest,
exact, minimum, or read-only-transaction state. Target data APIs do not expose a
Raft index as a data revision; existing public Raft-index fields are transitional
and raw indexes remain admin diagnostics. Retrieval responses report requested,
served, visible and opaque current-authorization revision evidence plus requested
and achieved policies. Base indexed, contiguous searchable, durable, statistics,
fallback, missing-derived and outstanding-work evidence is carried per lexical
or vector access path, not collapsed across paths. Pagination tokens bind the
request, read/security context, policies, profile/catalog/index versions and
access paths.

Expected failures use an appropriate gRPC code, `google.rpc.ErrorInfo` domain
`myceldb.io`, a stable uppercase reason, applicable standard Google RPC details,
and a bounded `MycelErrorDetail` for typed revision, limit, retrieval, inference
or storage-compatibility evidence. SDKs never parse human messages, preserve
unknown reasons, and expose explicit retry disposition; they automatically retry
only the same stable request/attempt identity. Explicitly permitted partial or
degraded success carries typed per-path status. A mandatory-path failure is an
RPC error.

An authenticated compatibility response available without cluster-admin
authority reports daemon build, API contract ID, enabled feature-contract
versions, GQL retrieval-extension version and planner/resource-policy version.
A checked-in machine-readable capability registry assigns stable names and
scopes to every target action, distinguishes read/manage/apply authority, and
contains no target `semantic.*` capability. SDKs expose both compatibility and
effective-capability helpers; Console fails closed before mutation if its exact
required contract is absent.

Versioned-resource APIs include typed parameter definitions, lifecycle and
activation/readiness, validation diagnostics, resolved dependency versions and
fingerprints, and bounded usage references. Retirement, generation, build,
reconciliation, maintenance and storage actions share reconnectable operation
IDs, states, bounded progress, cancellation, resumable watch cursors, sanitized
terminal errors and revision evidence. Credential values are write-only; query
text, secret drafts and raw vectors are excluded from operation metadata,
continuation tokens, logs and diagnostics.

Persisted retrieval state is classified as authoritative, rebuildable derived,
or ambiguous legacy state. Authoritative data is never silently deleted/reset or
opened under an unknown format. Rebuildable artifacts are fenced/quarantined and
rebuilt side-by-side; deletion is explicit. Ambiguous roots block affected-domain
readiness. `AdminRetrievalStorageService` provides `InspectRetrievalStorage`,
`PlanRetrievalStorageAction`, `ApplyRetrievalStorageAction`, and get/list/watch/
cancel operations. Apply requires a still-current plan digest and confirmation;
authoritative embedding reset additionally requires quiescence, verified backup
or export outside development mode, explicit non-regenerable-data acknowledgement,
and replicated tombstone transactions. `make reset` remains development-only.

## Cross-repository PR train

For every phase that changes protobufs:

1. **API contract PR**
   - add or revise `.proto` files;
   - add comments for lifecycle, idempotency, revision, error, pagination, and
     consistency semantics;
   - run format, lint, and an intentional breaking-change report.
2. **Generated binding PRs**
   - regenerate `mycel/internal/gen` using the sibling API checkout;
   - regenerate `mycel-go-sdk/gen/go`;
   - update the Rust API submodule or set `MYCEL_API_ROOT`, then regenerate
     `crates/mycel/gen/rust`.
3. **Daemon PR**
   - implement transport-neutral domain/service logic first;
   - add thin adapters under `internal/daemon/api`;
   - register the RPC service only when all methods are operational.
4. **SDK PRs**
   - add Go and Rust helpers, typed builders, pagination, error helpers, and
     examples;
   - remove no old helper before the replacement path is complete.
5. **Mycel Console PR**
   - update the exact Rust SDK/API compatibility pin and Tauri typed adapter;
   - add feature-owned React API/model/controller/UI work and tests without
     expanding `src/services/adminService.ts`;
   - expose no mutation before compatibility and effective-capability checks
     pass.
6. **Mycel Lab acceptance PR or commit**
   - run a live daemon through both SDKs and the applicable Console workflow;
   - update exact source/image/config identities and replacement scenarios;
   - record the exact API, daemon, SDK and Console commits used.

No repository should publish a release from the middle of a PR train.

## Mycel Console and Mycel Lab adoption tranches

These are phase-exit requirements, not optional post-refactor polish. Console
work follows `mycel-console/docs/guidelines/react_coding_guidelines.md`, keeps
Tauri as a thin SDK adapter, and does not commit generated API/SDK bindings,
`node_modules`, `dist`, or `src-tauri/target`. Lab work pins exact source or
image digests and retains only redacted artifacts.

| Backend phase | Mycel Console tranche | Mycel Lab tranche |
|---|---|---|
| 0 | Inventory legacy commands/routes/types/capabilities and compatibility assumptions; add sanitized UI fixtures for target revisions, errors, evidence and operations. | Inventory semantic suites, Compose/k3d manifests, provider emulators, SDK pins and artifact contracts; freeze replacement scenario IDs and baseline provenance. |
| 1 | No target mutation UI; consume revision fixtures only. | Add transaction/journal crash and leader-change fixtures through daemon test hooks where applicable. |
| 2 | Add bootstrap compatibility check, string/opaque `DomainRevision`, structured SDK/Tauri/TypeScript errors, effective-capability model and safe sensitive-input primitives. | Add compatibility/capability/error assertions and reject mismatched API/SDK/daemon combinations. |
| 3 | Replace legacy Semantic Rules/Intelligence Access editors with feature-owned embedding type/definition, analyzer, index, Search Profile, schema plan/apply and inference resource/version editors, including usage references and write-only credential flows. | Provision/version/retire catalog and inference resources and exercise schema conflict/usage fencing. |
| 4 | Add embedding-set upload/resume/finalize/inspect/export/delete workflows, external publication diagnostics and destructive confirmation. | Exercise managed/external generation, resumable publication, failover, snapshot/restore and set atomicity. |
| 5–6 | Add exact and ANN vector retrieval/explain, index generation/readiness, coverage/security/fallback evidence, cursor lifecycle and maintenance progress/cancel/reconnect views. | Exercise mixed-ACL fail-closed behavior, authorization races, exact fallback limits, ANN recall, generation rebuild and cursor/provider non-reinvocation. |
| 7–8 | Add analyzer/index lifecycle and lexical retrieval/explain with revision/statistics/coverage evidence; retire separate legacy lexical command models as replacement paths qualify. | Exercise lexical flush/merge/recovery equivalence, catch-up bounds, historical deletion and three-node rebuild. |
| 9 | Add typed GQL parameters/vectors, structural `SEARCH`, explain/limits and planner/resource-policy compatibility; remove `SEMANTIC_SIMILAR` usage. | Run GQL grammar/parameter/error/resource-limit and cache-invalidation scenarios against exact contract revisions. |
| 10 | Add Search Profile binding/explain/execute, fusion/projection/provenance and managed-query-embedding UX without persisting query text or vectors. | Exercise profile version pinning, hybrid evidence, budget/failure accounting and rare-event datasets. |
| 11 | Add managed generation/reconciliation/retirement/rebuild and storage inspect/plan/apply operation views with digest-bound confirmation, reconnect and cancellation. | Own destructive Compose/k3d migration/reset/backup/restore, interrupted operation and security-erasure scenarios. |
| 12 | Remove old semantic/lexical routes, capabilities, types, commands and compatibility line after replacement qualification; archive the approved removal ledger/report. | Remove legacy scenario code/config and prove old symbols/contracts/images are absent. |
| 13 | Run Playwright component/live-daemon suites, accessibility checks, redaction checks and exact compatibility release checks. | Run pinned AMD64/ARM64/three-node qualification, durability/disruption suites and publish the release evidence manifest. |

## Phase 0 — Baseline, inventories, and architecture decisions

### Outcome

Freeze the implementation choices that affect persisted formats, public
contracts, security, and recovery. No production behavior changes.

Phase 0 evidence and live completion status are indexed in
[`semantic-refactoring/README.md`](semantic-refactoring/README.md).

### Work

- Record baseline correctness and performance for graph writes, current lexical
  search, current semantic search, hybrid search, restart, leader failover, and
  backup/restore.
- Add a source-relative architecture test that inventories imports between
  graph, semantic, lexical, query, daemon API, and generated packages.
- Add deterministic test datasets for exact Float32 search, BM25/BM25F,
  Boolean/phrase matching, graph filtering, and weighted RRF.
- Add reusable fault injection around authoritative family-record append/sync,
  commit-record append/sync, visible-watermark publication, recovery, snapshot,
  bounded vector snapshot transfer, provider-attempt reservation/publication,
  and local manifest publication.
- Write and approve ADRs for:
  1. one authoritative transaction-record/family layout, commit-log recovery,
     snapshot boundary, and atomic logical-journal visibility;
  2. data and security revision domains, current linearizable authorization,
     ordinary MVCC deletion versus security erasure, minimum-revision reads,
     retention, and snapshot expiry;
  3. stable schema field IDs, explicit rename semantics, nested selectors,
     canonical equality/no-op rules, and the permitted capabilities of
     undeclared permissive fields;
  4. DBMS-scoped embedding-type ownership, durable usage-claim identities,
     conservative orphan reconciliation, and retirement/deletion workflows;
  5. vector segment format, checksums, alignment, bounded direct-Raft command
     limits, BUILDING-set quotas/backpressure, snapshot transfer, and backup
     ownership;
  6. index activation, local readiness, routing, exact fallback, wait behavior,
     historical coverage retention, explicit partial-result policy, and concrete
     SNAPSHOT_COMPLETE coverage budgets;
  7. homogeneous security-population identity, mixed-ACL lexical statistics and
     ANN isolation, and the bounded exact authorized fallback;
  8. managed inference profiles/endpoints/capabilities, encrypted credential
     references and grants, provider-budget reservation, ambiguous outcomes,
     query-vector reuse, and managed/external generation policy;
  9. transaction-local retrieval: preserve bounded pure-graph overlays but
     reject every lexical/vector/semantic/hybrid/profile retrieval operation in
     read-write transactions before index, provider or mutation access;
  10. public API naming, requested/served/base/searchable/durable/statistics/
      authorization revision evidence, structured errors, and incompatible-data
      reset policy;
  11. Float32 exact numerical semantics, normalization tolerance, score
      orientation, stable tie ordering, and scalar/SIMD cross-platform tolerance;
  12. GQL retrieval syntax, plan-cache binding, resource budgets, and benchmark
      environments.
- Freeze the authenticated compatibility response schema, feature-contract
  version identifiers, machine-readable capability registry, common operation
  envelope/watch cursor and versioned-resource introspection conventions.
- In `mycel-console`, inventory every legacy semantic/lexical command, type,
  route, capability, compatibility pin and persistence surface; check in
  sanitized target fixtures for opaque revisions, structured errors, evidence,
  operations and write-only inputs.
- In `mycel-lab`, inventory every semantic suite/manifests/provider emulator,
  record current API/daemon/SDK/image provenance, and assign replacement scenario
  IDs without accepting old pass/fail history as target evidence.

### Decision deadlines

Phase 0 is a staged decision program rather than one global blocker:

| Gate | Must be accepted before |
| --- | --- |
| 1. Transaction substrate/commit log and the foundational parts of 2. revision/security ownership | Phase 1 |
| 3. Stable field identity and permissive-field rules | Phase 2 |
| 4. Global type claims, catalog API parts of 10, and catalog/inference-control parts of 8 | Phase 3 |
| 5. Vector format/direct-Raft limits and 11. numerical contract | Phase 4 |
| 6. Coverage/readiness/retention, 7. security populations, and query-inference parts of 8 and 10 | Phase 5 |
| 9. Transaction-local search and GQL/plan-cache parts of 10 and 12 | Phase 9 |
| Final benchmark environments and release thresholds from 12 | Phase 13 qualification |

A later gate may be drafted earlier, but implementation must not begin its
owning phase with the decision unresolved. Gates 1 through 12 are accepted in
the design. Phase 0 has no remaining architecture gate; final wire numbering,
transaction-envelope bytes, lexical codecs, adaptive thresholds and scoring
weights remain implementation/qualification work within the accepted contracts.

### Tests

- Existing unit and integration suites remain green.
- Reference datasets produce checked-in deterministic expected results.
- Fault-injection controls are themselves unit tested and disabled by default.
- Check in a target API descriptor manifest/golden specification for the accepted
  service/RPC names, v1 package placement, authoritative-ID references,
  `DomainRevision`, per-access-path evidence and final absence of target
  `Semantic*`/`IntelligenceAccess*` symbols. Executable descriptor assertions
  land with the owning API phases and the final absence assertion lands in
  Phase 12.
- Check in the error-reason registry and validate uniqueness, `myceldb.io`
  domains, intended gRPC mappings, bounded/redacted detail schemas and unknown-
  reason preservation requirements. Adapter/SDK and storage-plan behavior tests
  land with the owning phases.
- Numerical golden datasets cover Float32 conversion, `NONE`/`UNIT_L2`, the
  `1e-4` norm boundary, zero/signed-zero/subnormal/maximum values, cancellation,
  all metrics, inclusive thresholds, stable logical-ID ties, maximum dimensions,
  and canonical scalar expected scores/order.
- Check in GQL grammar/AST contract fixtures for direct lexical, vector text,
  typed-vector and profile `SEARCH`, `SCORE`/`RANK`/`EVIDENCE`, default ordering,
  forbidden mutations and removal of `SEMANTIC_SIMILAR` fallback. Check in plan-
  cache key/invalidation vectors and resource-limit boundary fixtures; executable
  parser/cache/budget tests land in Phase 9.
- Benchmark manifests pin the four accepted runner profiles, dataset checksums,
  seeds, concurrency, warm-up/measurement duration and regression calculation.
- Gate 3 fixtures enforce that undeclared permissive fields do not silently
  participate in durable dependency/index contracts and that promotion to a
  declared stable `FieldID` is explicit.
- Baseline benchmark output records commit, seed, hardware, OS, Go version, and
  cache state.
- Console fixture tests prove 64-bit revisions remain opaque strings, unknown
  structured error reasons survive mapping, and credentials/query vectors/query
  text cannot enter persisted state or serialized diagnostics.
- Lab baseline manifests record exact source, API, SDK, image, configuration and
  dataset identities and reject missing or floating provenance.

### Migration/reset

None.

### Operational checkpoint

The current daemon starts and serves the unchanged API. All twelve architecture
gates and the six-repository baseline reports are reviewed before Phase 1 begins;
later phases implement and qualify the accepted contracts at the deadlines
above.

## Phase 1 — Authoritative commit, revision, and journal foundation

### Outcome

Introduce one consistency-domain-scoped authoritative transaction substrate,
commit log, and committed logical change journal. Route graph-only commits
through it first without changing public graph behavior. This is one visibility
and recovery authority over specialized record families, not a local two-phase
commit coordinator between independently authoritative stores.

### Daemon work

- Add a versioned append-only domain transaction log distinct from the Raft log.
  Allocate a domain-local public revision during deterministic apply only after
  validation succeeds; successful idempotent replay returns the original
  revision and rejected commands consume none.
- Add a deterministic command envelope containing command/transaction identity,
  partition, expected revisions, typed family mutations, source/catalog
  preconditions, and deterministic logical `ChangeBatch` inputs.
- Give every prepared family record a versioned envelope with transaction and
  command identity, family kind, ordinal, length, and checksum. Persist the
  deterministic `ChangeBatch` as a journal-family record before the commit
  record rather than as an independent after-effect.
- Add one partition-owned transaction substrate that:
  1. validates all constraints against committed state;
  2. appends hidden, idempotent records to each participating authoritative
     family;
  3. syncs every family containing prepared records;
  4. appends one checksummed commit record containing transaction/command
     identity, revision, previous committed revision, participating-family
     ranges/references, `ChangeBatch` reference, record checksums, and transaction
     checksum;
  5. syncs the authoritative commit log;
  6. publishes all referenced records and advances one visible watermark.
- The logical `ChangeBatch` is stored in or durably referenced by the same commit
  record. It has no independent post-commit append/sync decision.
- Records without a durable commit record are invisible and reclaimable. A
  durable commit record requires recovery to validate and complete all
  referenced families before readiness; a missing/corrupt referenced record is
  an explicit restore/repair failure and a family write may never become
  independently visible.
- Start with one transaction append/sync cycle at a time. Permit later group
  commit only if it preserves individual commit records, ordering, crash
  behavior, and all-or-nothing visibility.
- Generalize `internal/graph/journal` into, or adapt it as a revision-ordered
  iterator over committed transaction records supporting graph, catalog,
  dependency, derived, embedding-set, security-invalidation, and activation
  changes. Keep adapters for current lexical and semantic consumers.
- Route existing graph Raft mutations through the transaction substrate as the
  pilot record family. Retain exactly one graph execution path.
- Include the visible watermark, commit log, participating-family state, journal
  boundary, security-invalidation state, and consumer checkpoints in one
  consistent partition snapshot.
- Gate Raft log compaction on a snapshot that can recover every authoritative
  family and the journal through the same complete-transaction watermark.

### Reusable paths

- `internal/graph/storage/txn.go`
- `internal/graph/service/raft.go`
- `internal/graph/service/raft_snapshot.go`
- `internal/graph/journal`
- `internal/clustering/consensus`
- `internal/projection`

### Tests

- Kill after each family append/sync and before/after commit-record append/sync
  and watermark publication; verify no partial read is possible after restart.
- Apply the same Raft command twice and after snapshot restore; return the
  original revision without duplicating family or journal records.
- Reject a command before commit and prove it consumes no public revision.
- Corrupt or fail the commit-record `ChangeBatch` reference after family
  preparation; recovery ignores uncommitted records or keeps the node unready
  for a durable but incomplete commit without exposing a partial revision.
- Three-node leader failover preserves every acknowledged graph commit.
- Snapshot installation restores the transaction-log boundary, graph and every
  participating authoritative family, journal, security-invalidation state,
  consumer checkpoints, checksums, and visible watermark consistently.
- Existing graph, lexical, semantic, automation, and notification tests pass
  through the compatibility adapters.

### Migration/reset

- Never copy a legacy Raft index or Raft-derived public revision into
  `DomainRevision`. If the existing journal proves a complete ordered sequence
  of committed graph transactions, import that sequence deterministically into
  new domain revisions and persist the migration mapping for diagnostics only.
  Otherwise compact the certified current graph state into one explicit initial
  domain transaction/revision and mark every derived consumer for rebuild.
- Import existing graph journal entries as graph-only `ChangeBatch` records only
  when their committed order and data correspondence are provable; otherwise
  retain the bootstrap snapshot plus an explicit rebuild boundary. Invalidate
  legacy data-revision/page/cursor tokens at cutover.
- If graph, journal or revision evidence is inconsistent, startup fails with an
  explicit backup, mapping or reset instruction; it never guesses a watermark.

### Operational checkpoint

All old APIs remain functional. The daemon can be upgraded, restarted, and
rolled through a three-node cluster while serving graph writes and current
search APIs.

## Phase 2 — MVCC details, canonical graph data, and generic dependencies

### Outcome

Establish the revision semantics needed by derived publication and snapshot
search. Add generic dependency and freshness machinery without replacing the
current semantic API yet.

### `mycel-api` and generated bindings

- Add common `DomainRevision` (consistency-domain ID plus committed-transaction
  revision), latest/exact/minimum/read-only-transaction read context, opaque
  authorization-revision token, read-security evidence, source-snapshot,
  freshness, and precondition messages needed by later services. Add target
  data-revision fields while legacy public Raft-index fields remain explicitly
  transitional until their cutover; raw indexes remain admin diagnostics.
- Add the authenticated server-compatibility response and common long-running
  operation/status/progress/watch-cursor messages. Check in the initial
  machine-readable target capability registry and structured error detail/retry
  disposition contract.
- Land the source protobuf first, regenerate daemon/Go/Rust bindings with the
  repository scripts, and do not register a derived-data service yet. Clients
  never request historical security state or compare authorization tokens
  numerically.

### Daemon work

- Add entity, payload, property/field, edge, and collection-membership
  revisions. Define canonical equality so no-op writes do not rotate unrelated
  field revisions.
- Add stable `EntityTypeID` and `FieldID` catalogs plus entity-type field
  bindings. Resolve every declared namespace/name path on a concrete entity to
  exactly one field ID; shared bindings use the same ID and ambiguous overlapping
  type bindings are rejected.
- Canonically store declared values by field identity while preserving dynamic
  path-keyed storage for undeclared permissive values. Keep public names resolved
  through the active or snapshot-pinned schema and carry IDs/dynamic paths
  explicitly in mutations and `ChangeBatch` records.
- Preserve identity across rename only through an explicit existing ID or rename
  operation; delete-plus-add, name reuse, namespace moves, and incompatible type
  reinterpretation create new identities and explicit migrations.
- Permit undeclared fields for storage, filters/scans, projection, ad hoc queries,
  and catch-all lexical projection, but reject them from durable embedding/
  dependency/unique/ordered/field-ranking contracts until promoted.
- Represent a nested selector as declared root `FieldID` plus canonical JSON
  Pointer. Initially any nested change rotates the root revision and invalidates
  subpath dependencies conservatively.
- Make data snapshots pin graph versions and relevant physical resources.
- Replace hash-derived authorization revisions with monotonic scoped counters:
  per-principal authorization and per-session revisions in system Raft, a space
  security revision in the space authority, and a domain security revision in
  the data consistency domain. Keep inference authorization revisions as
  separate provider-invocation fences.
- Add a current linearizable `ReadSecurityContext` carrying the complete scoped
  revision tuple, principal/session/scope, security-population identity, and
  security-invalidation overlay. A historical data snapshot never restores
  historical access.
- Acquire multi-authority security contexts through barrier/evaluate/re-read and
  bounded retry; monotonic components prevent change-away-and-back from escaping
  detection. Unrelated-principal mutations must not invalidate the caller.
- Distinguish ordinary MVCC deletion from current non-historical access
  revocation/security erasure. The latter excludes the entity and all derived
  representations from every data snapshot immediately.
- Bound snapshot lifetime and expose typed expired-snapshot failures.
- Add transport-neutral `DataRef`, `SourceSnapshot`,
  `DerivationProvenance`, `DependencyEdge`, and freshness models under
  `internal/derived`.
- Implement reverse dependency lookup and same-entity dependency compilation
  from schema.
- Implement explicit dynamic cross-entity dependency registration plus
  collection selectors that track membership and relevant member fields,
  including members added after the prior publication. Bound fan-out and fail
  publication rather than creating an uncertifiable dependency graph.
- Apply dependency invalidation in the same authoritative commit as the source
  graph/catalog mutation and journal it.
- Implement transitive `MISSING`, `CURRENT`, `STALE`, and `INVALID` evaluation.
  Security revocation and security erasure immediately exclude results
  regardless of index lag or historical data revision; ordinary deletion obeys
  MVCC visibility at the selected data revision.
- Reject derivation cycles while allowing ordinary graph cycles.
- Preserve bounded private-overlay behavior for pure graph operations. Reject
  every retrieval-backed operation in every read-write transaction, including an
  empty overlay, with `TRANSACTION_LOCAL_RETRIEVAL_UNSUPPORTED` before index,
  vector, provider-budget or graph-mutation effects. Never silently search only
  committed state.

### SDKs

- Expose the generated `DomainRevision`, read-context and opaque authorization-
  evidence types plus builders that do not numerically interpret authorization
  tokens. No derived-data client is exposed until the service is registered.
- Expose compatibility, effective-capability, common-operation and structured-
  error helpers without message parsing, numeric revision coercion or automatic
  mutation retry.

### Tests

- Same-field concurrent writes conflict; independent field writes can commit.
- Pinned readers retain the old value through concurrent commit and compaction.
- Selective declared-field edits invalidate only affected derived values;
  dynamic-path changes invalidate the appropriate wildcard/ad hoc consumers.
- Explicit type/field rename preserves identity and revisions; delete-plus-add,
  namespace move, incompatible reinterpretation, and name reuse do not.
- Multiple matching entity types resolve one path to one shared ID or fail
  validation; resolution never depends on iteration order.
- Permissive-field stable-contract rejection, catch-all lexical allowance,
  promotion/backfill, invalid existing values, and conservative nested-subpath
  invalidation.
- Transitive stale and invalid propagation.
- Collection insertion, removal, and member edit invalidation.
- Cycle rejection and idempotent dependency publication.
- Ordinary deletion before/at/after pinned data revisions, separately from
  access revocation and security erasure against current and pinned snapshots.
- Authorization tuple changes during finalized unary reads: deny, reauthorize
  and restart at most once, or fail explicitly according to the contract.
  Streaming reads recheck before each batch; page/cursor tokens bind the tuple
  and never act as authorization proof.
- Change-away-and-back advances monotonic revisions; unrelated-principal changes
  do not invalidate the caller.
- Minimum-revision follower reads route, wait, or fail explicitly.
- Compatibility mismatch, missing feature-contract version, unknown error reason,
  common-operation cursor resumption and capability scope fixtures round-trip
  through generated daemon, Go SDK, Rust SDK and Console mappings.

### Migration/reset

- Bootstrap each scoped monotonic security counter at a nonzero revision from
  authoritative current state. Invalidate legacy cursors and hash-derived
  authorization tokens; retain hash calculations only behind temporary
  compatibility adapters.
- Existing node/edge types and declared fields receive deterministic bootstrap
  IDs from a versioned namespace and their current domain/kind/type/namespace/
  name; persist them immediately and never recompute them from future names.
  Detect ambiguous multi-type bindings and require explicit operator mapping.
- Legacy string-keyed graph buckets remain readable through a schema-aware
  adapter; new writes normalize declared values to identity-keyed canonical
  `Properties`, `Payload`, and `Meta`, while bounded backfill/lazy migration
  preserves undeclared values. A field absent at bootstrap has no revision.

### Operational checkpoint

Existing graph and search APIs remain functional. New revision and freshness
state survives Raft replay and snapshots, but no old semantic resource is
removed. The Console can connect only through its exact compatibility line,
represents revisions opaquely and renders structured failures without enabling
new target mutations.

## Phase 3 — Schema planning and embedding/analyzer catalogs

### Outcome

Deliver working replacement management APIs for schema planning, the global
embedding-type catalog and usage claims, domain-owned embedding definitions,
analyzers, and managed inference control-plane resources. Catalog resources are
authoritative and versioned; physical indexes and embedding instances are not
required yet.

### `mycel-api`

- Add `EmbeddingType`, `EmbeddingDefinition`, and
  `EmbeddingDefinitionVersion` messages and lifecycle RPCs.
- Add durable embedding-type usage-claim inspection/reconciliation and
  long-running retirement/deletion operation contracts.
- Add analyzer definitions and version lifecycle RPCs.
- Add or revise `AdminInferenceCatalogService`,
  `AdminInferenceProfileService`, `AdminInferenceCredentialService`,
  `AdminInferenceAuthorizationService`, `AdminInferenceBudgetService`, and
  `AdminInferenceAttemptService` with immutable profile, endpoint, model,
  capability and provider-budget versions; encrypted secret versions,
  revisioned credential grants/policies and current revocation; deterministic
  route policy; daemon-owned budget/attempt status; and sanitized attempt-history
  and authorization-management contracts. Do not introduce target
  `IntelligenceAccess*` names.
- Extend schema management with revision-bound `ValidateSchema`, `PlanSchema`,
  and `ApplySchema` results.
- Include stable entity-type/field IDs, field bindings, explicit rename and
  dynamic-field promotion actions, resolved defaults, structural fingerprints,
  dependency diagnostics, ambiguity diagnostics, and destructive-change
  diagnostics.
- Add usage-inspection methods needed before retirement/deletion.
- For every versioned resource, expose typed parameter definitions, resolved
  dependency/version identities and fingerprints, lifecycle/activation/readiness,
  validation diagnostics and bounded usage references. Bind each RPC/action to
  the target capability registry and common operation envelope.

### Daemon

- Refactor reusable pieces from `internal/embedding/catalog` and
  `internal/embedding/domain`; separate type/definition/set contracts from
  inference routing while allowing definitions to pin managed generation and
  query inference profiles.
- Store DBMS-scoped embedding types and durable usage claims in exactly one
  system-wide Raft authority. Every partition-owned persistent dependent that
  directly pins a type (including definition, index/profile, or other catalog
  versions as resolved by the ADR) carries its claim ID and immutable type
  fingerprint. Store domain-scoped resources in the owning partition
  transaction substrate; partition apply performs no remote catalog read.
- Define claim-owning root resource classes so definition versions and any
  direct type-bound index/profile/standalone collection claim globally, while
  sets/vectors beneath a claimed definition remain protected by local references
  rather than per-instance global claims.
- Implement idempotent global `RESERVED` -> local `BOUND` -> global `BOUND`
  creation. Persist local `ABANDONED` tombstones before releasing failed/orphaned
  reservations so delayed creates cannot race release; persist local `DELETED`
  tombstones after all dependents are removed and before global release.
- DEPRECATED blocks new reservations but permits earlier claims to complete.
  Retirement reconciles reserved claims, fences every owning partition, waits
  for durable acknowledgements, and blocks on unavailable partitions. Deletion
  requires zero non-released/unresolved claims and leaves permanent type and
  claim tombstones. No DRAFT state is required initially.
- Make `internal/inference` the single authoritative control plane. Add stable
  logical resources and immutable profile/endpoint/model/capability/budget
  versions, explicit embedding type/model/preprocessing contracts, global type
  claims for directly type-bound profile versions, deterministic configured
  route priority, revisioned grants/policies, encrypted secret versions and
  current revocation. Endpoint/credential rotation may preserve a definition
  only while the pinned model/preprocessing/output contract remains unchanged;
  a changed model or preprocessing contract requires a new profile, embedding
  type and definition transition. Keep semantic inference models only as
  transitional adapters.
- Seed built-in types and analyzers through idempotent versioned migrations using
  normal registration paths.
- Extend `internal/schema/dsl`, `model`, and `compile` to resolve stable entity-
  type IDs, field definitions/bindings, embedding defaults, source selectors,
  cardinality, stable field IDs, derivation
  dependencies, generation mode (`MYCEL_MANAGED`, `EXTERNAL`, or `EITHER`),
  exact compatible inference-profile versions for managed generation and query
  embedding, and immutable provider-budget-policy versions.
- After required global claims are durably issued, schema application commits
  partition catalog changes, definition versions, dependencies, and the active
  schema pointer atomically. Ambiguous failure leaves conservative claims for
  reconciliation rather than unsafe rollback.
- Compile reverse dependency and affected-index maps at activation rather than
  scanning the catalog on every graph edit.
- Keep old semantic generation rules operational but separate from new
  definitions.

### SDKs

- Add create/get/list/version/activate/deprecate/reactivate/retire/delete helpers,
  usage-claim/operation watchers, schema plan/apply helpers, and inference-
  profile/endpoint/grant/budget administration helpers.
- Add typed lifecycle enums and opaque-etag optimistic preconditions.
- Add introspection-driven editor models, effective-capability checks,
  write-only credential requests and reconnectable common-operation watchers for
  Console and other operator clients.

### Tests

- Structural type fields are immutable; metadata-only updates are allowed.
- Equal dimensions with incompatible `SpaceID` are rejected.
- Seed migrations are idempotent and report conflicts.
- Schema default changes version only affected definitions.
- Explicit rename preserves stable field and definition identities; ambiguous
  delete-plus-add is never inferred as rename.
- Stale schema plans are rejected at commit.
- Global claim/deprecation ordering; lost binding acknowledgement; ambiguous
  local creation; delayed create rejected after local `ABANDONED`; orphan-claim
  reconciliation; all-local-dependents-before-`DELETED`; failed global release;
  unavailable-partition retirement blocking; zero-unresolved-claim deletion;
  root-claim aggregation without per-set claims; and permanent tombstones.
- Definition lifecycle and usage fences.
- Inference-profile version lifecycle and type claims; explicit model/
  preprocessing/output-contract compatibility; deterministic route priority;
  endpoint/secret rotation; credential/grant/policy revocation; atomic attempt
  admission plus budget reservation; duplicate-attempt suppression; provider-
  start fencing; redacted evidence; and fail-closed ambiguous outcomes.
- Parser/compiler golden tests for node, edge, payload, property, single, and
  multiple cardinality definitions.
- Go and Rust SDK pagination and lifecycle tests against a live daemon.
- Console controller/component tests cover version creation/activation,
  dependency and usage rendering, stale schema plan conflicts, capability-gated
  mutations and secret create/rotate forms that never receive the stored value.
- Lab provisions, versions and retires catalog/inference resources, including
  unavailable-partition and stale-schema-plan failures, with exact provenance.

### Migration/reset

- Existing GWL is reparsed and assigned stable entity-type and declared-field
  IDs according to the accepted identity decision. Ambiguous multi-type bindings
  and undeclared/permissive dependencies require explicit operator resolution.
- Inventory claim-owning root resources in every partition, create deterministic
  migration claims and local bindings, and keep type retirement/deletion disabled
  until reconciliation completes. Ambiguous roots remain explicit blockers.
- Produce a conversion plan for existing semantic generation rules, inference
  profiles, endpoints, models/capabilities, credentials/secret versions, grants,
  policies, budgets, bindings, attempt evidence and indexes. Create deterministic
  version-one resources and preserve reusable sanitized evidence. Automatically
  migrate only unambiguous resources into separate definition, generation-policy,
  inference-profile, set, and index contracts; require operator mapping for
  ambiguous output-type/model/preprocessing relationships. Do not assume
  external generation is the replacement for managed rules.

### Operational checkpoint

New catalog, inference-control, and schema APIs are registered and usable from
both SDKs and the compatibility-pinned Console. Existing semantic search and
maintenance continue through the old stack until managed and external
replacement paths are both functional. Lab replacement catalog scenarios pass
without legacy semantic resource provisioning.

## Phase 4 — Embedding sets and authoritative vector storage

### Outcome

Deliver authoritative, independently addressable embedding sets and vectors,
including the common preconditioned publication path used by managed generation,
external workers, and caller uploads. Search indexes remain optional.

### `mycel-api`

- Add set lifecycle RPCs: create, resumable batch put, finalize, publish, abort,
  get, list, export, delete, and atomic single-vector replacement.
- Add `DerivedDataService` methods to list missing/stale values, retrieve
  authorized source snapshots, publish with source preconditions, and consume
  invalidations.
- Add idempotency keys, stable batch identities and content digests, expected
  source revisions, generation, expected count, cardinality, committed-batch
  progress, and revision tokens.
- Use bounded client streaming or chunked unary batches for vector ingestion;
  each transport chunk maps to one or more bounded committed Raft commands and
  reports resumable progress. Vector components are binary32; the initial API
  does not promise Float64 preservation. Never expose physical locations.

### Daemon

- Add authoritative embedding-set metadata and immutable instances.
- Add homogeneous vector pools per embedding type using the accepted little-
  endian Float32 format: 4 KiB versioned headers, 64-byte-aligned padded slots,
  approximately 1 MiB CRC32C blocks, whole-segment SHA-256 manifests, 256 MiB
  target segments, 1 GiB hard segment ceiling, and a durable logical ID-to-
  location table separate from numerical bytes.
- Add snapshot-pinned vector read handles, bulk retrieval, streaming scans, and
  the canonical scalar exact kernels for cosine, squared L2, and inner product.
  Convert provider Float64 output once to Float32 with round-to-nearest,
  ties-to-even after any explicitly pinned preprocessing and before validation,
  hashing or scoring; managed query vectors use the same ephemeral conversion.
- Reject NaN/Inf, Float32 overflow, invalid dimensions, incompatible spaces,
  `UNIT_L2` vectors with `abs(norm - 1) > 1e-4`, and zero vectors for cosine or
  unit-normalized types. Preserve finite subnormals and signed-zero bytes; never
  silently normalize or enable SIMD flush-to-zero. Explicit pinned L2
  preprocessing normalizes in Float64, rounds once to Float32, then validates.
- Implement the canonical ascending-dimension Float64-FMA reference. Public
  relevance is always higher-is-better: cosine similarity, inner product, or
  negative squared-L2 distance. Canonicalize reported negative zero, allow only
  tolerance-bounded cosine clamping, expose the raw metric/orientation, apply
  inclusive minimum-score thresholds, and break exact equal-score ties by
  stable logical identity only.
- Replicate logical vector bytes in deterministic bounded Raft commands carrying
  set ID, batch ID, SHA-256 canonical-content digest, logical instance
  identities, dimensions, and raw Float32 bytes. Enforce the accepted 4 MiB
  default/8 MiB hard serialized command size, 256 default/1,024 hard vector
  count, 8,192 dimensions/32 KiB per-vector ceiling, and eight pending proposals
  per partition through pre-proposal admission and stable resource-exhaustion
  reasons. Deterministic apply has no wall-clock timeout. Physical segment/slot
  assignment is local and replayable.
- Publish a set and switch its current pointer in one authoritative commit after
  validating owner, definition version, source snapshots, upstream validity,
  cardinality, expected count, and generation ordering.
- Enforce initial per-scope limits of 32 active BUILDING sets and 1 GiB
  unfinalized bytes, with 1 GiB default/4 GiB hard single-set limits. Interrupted
  uploads resume by batch identity or abort explicitly. Time alone never deletes
  authoritative BUILDING data; reclamation commits an abort tombstone and
  observes retention/snapshot safety.
- Add vector segments and location metadata to backup/restore. They are
  authoritative and cannot be treated like rebuildable index artifacts.
- Stream snapshots and installation in 4 MiB default chunks with a 16 MiB hard
  ceiling, persist verified progress, support restart/resume, rate-limit
  recovery, and keep a replica unready until segment SHA-256, block checksums,
  transaction/vector-batch watermarks, and every committed mapping validate.
- Implement compaction with pinned old mappings and conditional publication.
- Add thin authenticated adapters and register `EmbeddingService` and
  `DerivedDataService` only after every Phase 4 method, resumability contract and
  structured failure is functional.

### SDKs

- Add streaming/chunking upload helpers, set builders, publication
  preconditions, export helpers, and typed obsolete-publication errors.
- Use native Float32 vector builders and exact Float32 byte import/export. Any
  optional Float64 convenience conversion must be explicit, checked for finite
  Float32 range and documented as round-to-nearest, ties-to-even.

### Tests

- Set state-machine and cardinality tests, including completed empty multiple
  sets.
- Retry the same batch identity/digest and instance key/payload idempotently;
  reject conflicting duplicate identities or digests.
- Concurrent publishers and older-generation rejection.
- Source changed after worker read causes publication rejection.
- Failed replacement leaves prior publication intact.
- Byte-for-byte vector preservation across bounded Raft replication, restart,
  bounded-memory snapshot/rejoin, backup/restore, and compaction.
- Every accepted command/segment/snapshot/BUILDING-set quota, stable rejection
  reason, proposal backpressure, interrupted upload resume, explicit abandonment/
  abort, and leader failover during BUILDING.
- Crash before and after location-map publication.
- Pinned handle survives compaction; no use after close.
- Canonical scalar numerical references for cosine, inner product and squared
  L2; provider/caller Float32 rounding; `NONE`/`UNIT_L2` and the `1e-4` boundary;
  zero/signed-zero/subnormal/cancellation/maximum-dimension cases; inclusive
  thresholds; no fuzzy ties; stable embedding/projected identity order;
  malformed-segment fuzzing; and scalar/SIMD cross-platform tolerance tests.
  Exact optimized Top-K must match exhaustive canonical identities/order.
- Go/Rust large-batch ingestion and cancellation tests.
- Console tests cover resumable upload/finalize/abort, external publication
  preconditions, export, destructive delete confirmation and raw-vector buffers
  that are never persisted, logged or included in command errors.
- Lab replacement scenarios cover managed/external publication, leader failover
  during BUILDING, bounded snapshot/rejoin and backup/restore with exact vector
  digests.
- Before Phase 5, run a controlled exact-scan and catch-up qualification over the
  accepted vector dimensions/populations to confirm the coverage defaults for
  pending vectors, full fallback population, authoritative bytes scanned,
  working memory and wait duration. Any default adjustment stays within the
  accepted hard ceilings and is recorded as an explicit design/plan update.

### Migration/reset

- New vector data is stored under a new format/versioned root. Existing
  semantic-index vector files are never opened as authoritative vector pools.
- No automatic migration of `AdvancedEmbeddingRecord` is attempted unless the
  conversion report proves an unambiguous type, space, definition version,
  owner, source snapshot, and generation. The default supported path is export
  if possible, then explicit retrieval-data reset followed by managed
  regeneration or external republish according to the definition policy.

### Operational checkpoint

Applications, the Console and Mycel-managed workers can publish/read durable
vectors through one authoritative contract. No provider call occurs inside graph
commit or Raft apply. The pre-Phase-5 coverage-limit qualification and Lab
publication/durability reports are reviewed. Existing semantic search remains
available until replacement retrieval is complete.

## Phase 5 — Unified index catalog, maintenance, and exact vector retrieval

### Outcome

Deliver logical index management, local physical generations, shared search
policies, and exact vector retrieval with snapshot-complete behavior.

### `mycel-api`

- Add index definition/version lifecycle and local operation/status RPCs.
- Add common `FreshnessPolicy`, `IndexCoveragePolicy`, and `AccuracyPolicy`
  enums plus explicit partial-result policy and bounded coverage-budget fields.
- Add `RetrievalService.ExecuteRetrieval` and `ExplainRetrieval` with the initial
  vector retrieval variant only. Each vector path uses a protobuf `oneof` and
  accepts exactly one input: natural-language text with a resolved inference
  profile/definition, or a caller-supplied compatible typed vector. Lexical and
  composed variants are added only when they become functional in Phases 8 and
  10; they are not advertised in Phase 5.
- Add the initial `AdminRetrievalMaintenanceService` contract for index/vector
  inspect, validate, rebuild, compact and cancel plus get/list/watch operation
  monitoring. Distinguish replicated logical intent from node-local progress.
- Land the source protos and regenerate daemon/Go/Rust bindings before dependent
  implementation.
- Responses report requested/served/visible `DomainRevision` values, current
  opaque authorization revision, requested/achieved policies, profile/version
  bindings, truncation/partial state and bounded execution statistics. Report
  logical index/version, base indexed, contiguous searchable, durable,
  statistics, missing-derived, fallback and outstanding-work evidence separately
  per access path. Vector results expose a higher-is-better `double` score plus
  raw metric value/orientation; squared-L2 score is negative squared distance.
- Add structured errors using gRPC status plus `google.rpc.ErrorInfo` domain
  `myceldb.io`, stable reasons, standard Google RPC details and bounded
  `MycelErrorDetail`. Cover inference denial/failure/budget exhaustion,
  incompatible route/type, unavailable coverage, expired historical snapshot,
  wait timeout, resource exhaustion, ambiguous provider outcome and
  `TRANSACTION_LOCAL_RETRIEVAL_UNSUPPORTED`. Encode retry disposition explicitly
  and never infer safe automatic retry from status code alone.

### Daemon

- Add cataloged security populations with stable ID, version, homogeneous mode,
  scope and membership-policy fingerprint. Bind every index version/generation
  and candidate set to one population; index/Raft partitioning is never treated
  as authorization.
- For mixed or fine-grained ACL populations, enumerate currently authorized
  embedding/entity IDs first and score only those authoritative vectors through
  the accepted bounded exact fallback. If its population/bytes/memory limits
  cannot prove the requested result, fail closed with the stable security/
  coverage reason; never search an unrestricted population and post-filter it.
- Add a shared logical index catalog with immutable structural versions and
  replica-local generations. Keep a version PREPARING until every existing non-
  empty logical partition has at least one integrity/configuration/security-
  compatible READY generation caught up through its activation revision; then
  atomically switch the replicated active pointer and retain the predecessor for
  pinned readers/rollback.
- Reuse `internal/projection` for definitions, desired frontiers, local claims,
  checkpoints, fencing, and validated artifact manifests.
- Add a shared bounded storage-maintenance scheduler for index catch-up, builds,
  validation, rebuild, merges, vector compaction, and later MVCC GC. Implement
  the Phase 5 maintenance operations through this scheduler. Provider invocation
  and automation use separate inference/automation concurrency and budget
  controls.
- Implement Flat exact vector generations first.
- Add vector read views that bind the authoritative data snapshot, active
  compatible index version, local generation, exact pending authoritative scan,
  visibility, current `ReadSecurityContext`, security-population identity,
  security-invalidation overlay, and pinned resources.
- Implement `INDEX_ONLY`, `SNAPSHOT_COMPLETE`, and `WAIT_FOR_INDEX` independently
  from `EXACT`, `APPROXIMATE`, and `AUTO`. `INDEX_ONLY` performs no wait or
  query-time catch-up; `WAIT_FOR_INDEX` waits only for a compatible contiguous
  searchable view and never falls back; `SNAPSHOT_COMPLETE` uses bounded
  base/delta/wait/catch-up/exhaustive fallback to prove coverage.
- `SNAPSHOT_COMPLETE + EXACT` completely considers existing eligible published
  embeddings at the selected data snapshot using an exact base plus retained
  delta and pending authoritative scan, or a bounded full authoritative scan.
  Missing source embeddings remain `MISSING` derived data and are reported
  separately; a query does not launch unbounded stored-embedding generation.
- Enforce the accepted defaults/hard ceilings: pending revision span 10,000/
  100,000; pending exact vectors 50,000/200,000; full fallback population
  100,000/500,000; authoritative vector bytes 512 MiB/2 GiB; coverage memory
  128/512 MiB; wait 2/30 seconds. Complete requests return explicit coverage/
  expiry/resource errors when proof is impossible and never silently become
  `INDEX_ONLY`; partial results require the separate explicit policy and report
  achieved coverage as partial.
- Acquire and recheck current authorization/security state around result
  finalization. Enforce eligibility after candidate retrieval so stale physical
  entries cannot leak or reappear; ordinary deletion follows the selected data
  revision while security erasure overrides every snapshot.
- Implement synchronous `ResolveQueryEmbedding` through an exact pinned
  inference-profile version. Atomically commit attempt admission and conservative
  budget reservation, recheck current authorization/revocation, durably establish
  the provider-start fence with exact endpoint/secret versions, invoke outside
  Raft apply/publication locks, durably complete attempt evidence, honor
  cancellation/deadline and validate the returned vector. Reuse only within one
  execution when profile version, type/preprocessing contract, parameters,
  principal/security and budget context match and every consuming path is
  independently authorized; do not add persistent or cross-principal caching.
- Natural-language pagination invokes the provider once. Materialize the bounded
  final order or retain principal/security-bound server-side cursor state with
  the ephemeral query vector and remaining execution state; charge it to memory,
  expire it with the snapshot and put only an opaque handle/binding digest in the
  token. If state cannot be retained, return no resumable cursor rather than
  recomputing provider output.
- Add `VectorExactSearch`, `VectorDeltaSearch`, `VectorRerank`, candidate-set,
  entity aggregation, and Top-K operators to the neutral query packages. Exact
  operators return the same identities/order as exhaustive canonical scalar
  scoring. Optimized kernels obey the accepted metric-specific tolerance and
  canonically rescore every uncertainty set that could change Top-K, threshold
  membership or a tie.
- Add thin adapters and register `AdminIndexService`, the Phase 5
  `AdminRetrievalMaintenanceService` methods and vector-capable
  `RetrievalService` only after every advertised operation is functional.

### SDKs

- Add typed policy/coverage-budget builders, natural-language and typed-vector
  exact-search helpers, wait deadlines, explain helpers, maintenance operation
  watchers and cursor helpers that never expose or resend provider-generated
  vectors. Add one normalized structured-error model that exposes gRPC code,
  stable reason, typed details and retry disposition, preserves unknown reasons
  and never parses the human message.

### Tests

- Index version lifecycle, online build under concurrent writes, failed
  replacement, replay twice, and crash before checkpoint.
- Partition moves while a generation lags.
- Promoted leader without a local baseline remains fenced or uses an explicitly
  permitted exact fallback.
- Exact graph-first and vector-first results have identical identities and
  stable ordering to the exhaustive canonical Float32 reference. Returned
  metric/score evidence, inclusive thresholds, cosine clamp, negative-zero
  canonicalization and stable ties satisfy the accepted contract.
- Immediate insert/update/ordinary delete/security erase under every coverage
  policy, including historical snapshots and expired-retention failures.
- Every pending-revision/vector/fallback/memory/wait budget limit returns the
  specified explicit error rather than approximation or silent index-only
  degradation; missing embeddings remain distinct from index lag.
- Vector retrieval reports its own base, searchable, durable and applicable
  statistics evidence; direct fallback omits inapplicable index fields. Later
  multi-path phases must preserve this per-path shape rather than collapse it.
  Cursor tokens reject changes to every accepted bound component.
- Structured status tests assert gRPC code, `ErrorInfo` domain/reason, standard
  and Mycel details, redaction and retry disposition without matching message
  text; provider ambiguity is never marked for automatic retry.
- Natural-language and caller-vector equivalence for a deterministic fake
  provider; profile denial, credential/grant revocation, route incompatibility,
  provider timeout/rate limit, budget exhaustion, ambiguous outcome, and query-
  vector reuse tests. Natural-language continuation performs one provider attempt
  across all pages, preserves ordering, retains no raw vector/text in the token
  or diagnostics, and fails explicitly after cursor-state expiry.
- Mixed/fine-grained ACL exact fallback scores only authorized vectors, obeys
  every fallback/resource limit and fails closed without unauthorized counts or
  post-filtered unrestricted search.
- Authorization revision races and invalidation filter stale generation entries;
  finalized results/cursors cannot rely on an old authorization revision.
- Activation with one READY generation per non-empty logical partition, empty
  partitions, non-ready replicas, predecessor retention, total generation loss,
  route/wait/fallback/rebuild, promoted-leader fencing, restart, and snapshot
  installation. Exact fallback alone does not certify initial activation.
- Console tests cover natural-language and typed-vector exclusivity, evidence and
  structured-error rendering, cursor expiry without provider reinvocation,
  readiness/fallback distinctions, maintenance reconnect/cancel and capability-
  gated index mutations. Query text and raw vectors remain memory-only.
- Lab scenarios cover mixed-ACL and authorization races, all coverage limits,
  leader promotion/rebuild, cursor continuation, provider failures/budgets and
  exact reference equivalence through both SDKs.

### Migration/reset

Physical generations are new rebuildable artifacts. They may be deleted and
rebuilt without changing authoritative embedding data.

### Operational checkpoint

Typed-vector and managed natural-language exact retrieval are production-
functional through both SDKs and Console, with explicit coverage and security
evidence. The applicable Lab exact/security/disruption scenarios pass. The old
semantic API is still present but is no longer required for replacement
retrieval.

## Phase 6 — Approximate vector acceleration

### Closure status

Closed without a production ANN selection. HNSW, Vamana, IVF-Flat and IVF-PQ
were evaluated under the fixed quality, latency, candidate, memory, recovery and
scale gates; none qualified for serving advancement. Flat/exact remains the only
production-vetted family. `AUTO` resolves to exact unless a future
architecture-reviewed ANN family qualifies. This closure authorizes Phase 7 but
does not relax or waive any Phase 6 gate.

See
[`semantic-refactoring/phase-6-closure-review.md`](semantic-refactoring/phase-6-closure-review.md).

### Outcome

Add replica-local HNSW acceleration and adaptive Flat/HNSW generations without
changing authoritative vector data or exact semantics.

### Work

- Implement or integrate a low-level HNSW structure behind Mycel-owned index
  lifecycle, persistence, filtering, and read-view contracts.
- Add BUILDING -> CATCHING_UP -> READY -> SERVING generation transitions.
- Add adaptive promotion/demotion with hysteresis and benchmark-derived
  thresholds; a transition creates a generation, not an index version.
- Use adaptive candidate expansion for post-filtering. Exactly rescore every
  returned ANN candidate from authoritative Float32 before thresholding,
  ordering, tie-breaking and evidence. For `SNAPSHOT_COMPLETE`, combine the
  compatible ANN base with exact retained/pending authoritative vector coverage;
  this satisfies coverage but does not upgrade ANN recall to `EXACT` accuracy.
- Keep quantized encodings optional and rebuildable; they never replace
  authoritative vector bytes.
- Dispatch scalar/SIMD kernels by CPU features with portable fallback.
- Bind every ANN generation and candidate set to one explicit homogeneous
  security-population identity/version/fingerprint. Never build or traverse
  across population boundaries. A current security-erasure overlay prevents an
  erased vector from scoring, returning or traversal; fence/rebuild a structure
  that cannot safely avoid it.
- Reuse the Phase 5 bounded authorized-first exact fallback for mixed or fine-
  grained ACL populations. Phase 6 adds no mixed-population ANN path: an ANN-only
  requirement fails explicitly, post-filtering unrestricted ANN is forbidden,
  and the exact fallback never returns partial results.

### Tests

- Generation build/catch-up/publication under concurrent embedding publication.
- Old serving generation remains active after replacement failure.
- Approximate result eligibility, security-population isolation, mixed-ACL
  fail-closed/exact-fallback behavior, and deterministic final tie-breaking.
- Recall@K against exact reference over fixed seeds and filter selectivities;
  `SNAPSHOT_COMPLETE + APPROXIMATE` covers pending eligible vectors through the
  selected snapshot while continuing to report approximate achieved accuracy.
- SIMD/scalar metric-specific tolerance on AMD64 and ARM64 where runners exist;
  returned ANN scores match authoritative exact rescoring and subnormals are
  preserved or routed to the scalar path.
- Corrupt/missing ANN artifacts trigger rebuild or exact fallback, never loss of
  authoritative data.
- Console distinguishes exact versus approximate accuracy and population/
  fallback evidence without promising recall; Lab records recall@K, generation
  provenance and AMD64/ARM64 kernel equivalence.

### Migration/reset

Fence and rebuild ANN artifacts; quarantine deletion is an explicit operator
action. No authoritative migration.

### Operational checkpoint

`APPROXIMATE` and `AUTO` are functional and explicitly reported. `EXACT`
continues to use only authoritative precision and exact operators.

## Phase 7 — Native lexical core and physical format

Status: active under
[`semantic-refactoring/phase-7-native-lexical-core-implementation-plan.md`](semantic-refactoring/phase-7-native-lexical-core-implementation-plan.md).

### Outcome

Build the target lexical projection, codecs, segments, forward inventory, and
reference ranking behind the existing lexical serving path.

### `mycel-api` and generated bindings

- Add typed lexical expression messages for TERM, AND, OR, NOT, PHRASE, FIELD,
  and KEYWORD plus lexical index/ranking configuration fields. Do not yet add the
  lexical variant to `ExecuteRetrieval`.
- Land source protos and regenerate daemon/Go/Rust bindings before daemon work.

### Daemon

- Extend analyzer catalog support for standard, keyword, English, French,
  technical, and an explicit versioned multilingual language-handling policy.
- Compile declared stable field IDs and accepted permissive projections into
  stable logical lexical documents with source revision, security-population
  identity, and owner mapping.
- Add field-aware term dictionaries, sorted sealed dictionaries, postings,
  frequencies, optional positions/offsets, block headers, and independent
  streams.
- Add uncompressed reference codecs and delta + unsigned-varint production
  codecs.
- Add immutable checksummed segments, crash-safe manifests, revision-bound
  deletion overlays, and pinned readers.
- Add compact forward inventories for incremental corpus-statistics subtraction.
- Implement exact exhaustive BM25 and BM25F references with deterministic ties.
- Implement incremental document, field, term, and union document-frequency
  statistics.
- Implement size-tiered merge without reanalysis and without changing logical
  statistics.
- Feed the new lexical builder from the committed logical journal while the
  current lexical engine remains the serving authority.
- Shadow only side-effect-free result comparisons on bounded deterministic
  datasets; do not return mixed old/new results.

### SDKs

- Add typed lexical expression and ranking/index configuration builders. Keep
  execution helpers unavailable until Phase 8 adds and serves the lexical
  retrieval variant.

### Tests

- Analyzer token, position, offset, and technical-identifier golden tests.
- Round-trip and malformed-input fuzz tests for every dictionary/posting/position
  codec and segment section.
- Term, field, Boolean, phrase, and NOT results against the exhaustive
  reference.
- BM25/BM25F formula, union DF, repeated terms, empty corpus, absent field, and
  deterministic tie tests.
- Update/delete/partition-move statistics deltas equal full recomputation.
- Flush and merge preserve exact scores and old pinned readers.
- Crash at each file/manifest publication boundary.
- Console analyzer/index configuration fixtures use only target version and
  parameter-introspection contracts. Lab runs offline build/flush/merge/recovery
  reference comparisons without treating the new engine as serving yet.

### Migration/reset

New lexical artifacts use a new format root and rebuild from graph snapshots plus
journal replay. Existing lexical files remain untouched until cutover.

### Operational checkpoint

The old lexical endpoint still serves. The new engine can build, recover,
validate, and match exact references offline and in shadow comparison.

## Phase 8 — Snapshot-complete lexical read views and serving cutover

### Outcome

Make the new lexical engine authoritative for typed lexical retrieval and for
legacy lexical requests translated into the new logical model.

### `mycel-api` and generated bindings

- Add the lexical variant to the existing typed `ExecuteRetrieval`/
  `ExplainRetrieval` specification now that the complete serving path is ready.
  Reuse the Phase 7 expression/ranking messages and per-path evidence contract.
- Regenerate daemon/Go/Rust bindings before enabling the daemon path.

### Daemon

- Add `LexicalReadView` binding one data snapshot and current
  `ReadSecurityContext` to a serving manifest, retained searchable delta
  (durable or reconstructable),
  ordinary revision-bound suppression overlays, current security-invalidation
  overlay, statistics, analyzer/ranking versions, visibility, and homogeneous
  security-population identity.
- Distinguish requested/served data, base indexed, contiguous searchable,
  durable, visible-data, statistics, and authorization revisions; never
  checkpoint beyond recoverable state.
- Implement coherent flush publication of segments, remaining delta, deletions,
  statistics, and watermark.
- Implement graph-first and lexical-first operators and prove exact equivalence.
- Add DAAT as the first optimized scorer. Add WAND/Block-Max only after safe
  upper-bound reference tests pass.
- Enforce the accepted mixed-ACL contract. Shared statistics are valid only for
  one explicit homogeneous security population. A structural policy change
  immediately invalidates population certification and fences incompatible
  generations. Grant/revocation alone changes current authorization, not corpus
  identity. Mixed fallback enumerates authorized sources first, reads only those
  sources, and computes query-local authorized statistics; result filtering or
  shared mixed statistics are forbidden and partial fallback is unsupported.
- Implement bounded `SNAPSHOT_COMPLETE` catch-up using retained/durable delta,
  bounded query-time analysis of outstanding sources, waiting, or exhaustive
  authorized fallback. Enforce the accepted pending revision 10,000/100,000,
  query-local documents 10,000/50,000, source bytes 64/256 MiB, lexical fallback
  documents 50,000/200,000, memory 128/512 MiB, and wait 2/30 second defaults/
  ceilings plus explicit partial-result policy. Missing derived representations
  and coverage lag remain distinct.
- Retain compatible historical postings, ordinary deletion overlays,
  statistics, analyzer/index/catalog versions, and authoritative graph versions.
  Use two-minute default/ten-minute maximum interactive snapshot and cursor
  lifetimes plus a fifteen-minute default/twenty-four-hour maximum historical
  window; a high current watermark alone never proves historical coverage.
- Register typed lexical retrieval.
- Translate the current `SearchService` lexical request into the new logical
  request so there is one execution owner.
- Stop writes to the old lexical index after successful cutover; retain it only
  for rollback until the removal phase.

### SDKs

- Add typed lexical execute/explain, pagination, coverage and error helpers in
  both SDKs after regenerating from the Phase 8 API contract.

### Tests

- Search immediately after insert, update, ordinary delete, security erasure,
  access revocation, and partition move.
- Base + delta results and scores equal exhaustive snapshot reference.
- Old/new term visibility at pinned revisions.
- Flush, merge, restart, replay, and old-snapshot behavior.
- Every pending revision/document/source-byte/memory/fallback/wait bound, lag,
  retention gap, expired historical snapshot, and wait timeout is explicit;
  `SNAPSHOT_COMPLETE` never returns an `INDEX_ONLY` subset.
- Base + durable delta + query-local catch-up results and BM25/BM25F statistics
  equal the exhaustive snapshot reference for one security population.
- Authorization revision changes during unary/streaming execution are rechecked;
  population certification changes fence immediately; security-erased documents
  are removed from effective statistics; no unauthorized term/population/index
  counts, evidence, diagnostics, or statistics disclosure.
- Legacy request adapter and typed request return equivalent results where their
  semantics overlap.
- Three-node leader promotion and retained-volume recovery.
- Console typed lexical execute/explain tests cover expressions, ranking,
  evidence, coverage errors, historical expiry and capability gating; no legacy
  lexical request model remains on the qualified UI path.
- Lab exercises flush/merge/recovery, authorized query-local statistics,
  catch-up ceilings, historical deletion and three-node rebuild through the
  replacement retrieval API.

### Migration/reset

Build new lexical generations before flipping the serving pointer. If history is
insufficient, rebuild from a current graph snapshot. Rollback before the next
phase may restore the old serving path; no authoritative data is affected.

### Operational checkpoint

All lexical queries execute through the new engine. Existing public lexical RPCs
still work through translation. Console's qualified lexical UI and Lab lexical
scenarios use the replacement retrieval contract.

## Phase 9 — Shared retrieval planning and execution

### Outcome

Move graph, lexical, and vector retrieval into the common neutral planner and
executor. Daemon adapters stop owning search algorithms.

### `mycel-api`

- Replace untyped GQL parameter maps with a typed parameter union supporting
  ordinary scalar/structured values and typed Float32 vectors with embedding-
  type identity.
- Document the Mycel GQL retrieval-extension grammar: `SEARCH <alias> USING
  LEXICAL|VECTOR INDEX '<id>' [VERSION '<version-id>'] QUERY TEXT|VECTOR
  $parameter [TOP $parameter] AS <hit>`, plus the Search Profile form added in
  Phase 10. Resource references are structural literals; query inputs are
  parameters.
- Add typed `SCORE`, `RANK`, and authorization-safe `EVIDENCE` result values,
  grammar/planner/cache diagnostics, caller-lowered `QueryResourceLimits`,
  resolved usage/limit evidence and stable per-resource exhaustion reasons.
  Advance the compatibility response's GQL retrieval-extension and planner/
  resource-policy versions for this breaking tranche.
- Land the public schema first, archive the explicitly approved Phase 9 Buf
  breaking report for the QueryService cutover, and regenerate daemon, Go SDK and
  Rust SDK bindings with repository scripts before dependent code; never hand-
  edit them.
- Remove `SemanticSearchExpr`/`SEMANTIC_SIMILAR` after the new clause is live;
  keep `TEXT_CONTAINS` explicitly defined as a non-ranked substring predicate.

### Daemon

- Extend `internal/query/logical` with typed lexical/vector specs, natural-
  language or typed-vector query inputs, pinned inference profile/type bindings,
  graph scope, freshness/coverage/accuracy/partial-result policy, result
  projection, and provider/execution/coverage budgets.
- Extend `internal/query/physical` with graph scan/traverse, lexical access,
  exact/ANN/delta vector access, candidate intersect/union, entity aggregation,
  rerank, and Top-K plans.
- Extend `internal/query/execution` with bounded operators and one execution-wide
  tracker for candidates, term expansion, postings/index entries, graph work,
  vectors scored, intermediate/output rows, retained memory, workers, depth and
  deadline. Implement the accepted default/hard ceilings; zero never means
  unbounded, page size never substitutes for a work budget, and the effective
  value is the strictest hard/policy/profile/plan/transaction/caller limit.
- Extend the GQL grammar/AST/analysis/planning layers with one direct `SEARCH`
  clause per read statement, lexical/vector text or typed-vector input,
  structural index/version resolution, search alias, `TOP`, `SCORE`, `RANK`,
  `EVIDENCE`, relevance-first default ordering and side-effect-free Explain.
  `TOP` charges/bounds discovery candidates while `FETCH FIRST` bounds final
  output; direct statements have one retrieval path and use Search Profiles for
  multi-path fusion. Remove the local textual semantic fallback and reject
  retrieval-bearing mutations before execution.
- Add a daemon-local, non-persistent retained-byte-aware LRU plan-template cache:
  4,096 entries/64 MiB defaults, 65,536/512 MiB hard ceilings and fifteen-minute
  idle expiry. Key normalized AST/structured-plan digest, grammar/planner
  versions, parameter type signature including vector embedding-type identity
  and structural fingerprint, domain/schema, resolved immutable resource
  versions, access mode, security-population version and feature/resource-policy
  version. Exclude values, query text/vector bytes, principal/authorization/data
  revision, read views, credentials, provider output and local generation/
  readiness. Auto-parameterize non-structural scalar literals, require retrieval
  inputs to be parameters and resolve active pointers before lookup. Rebind and
  revalidate authorization/revocation, lifecycle, type compatibility, readiness,
  read views and budgets on every hit; do not negative-cache planning failures.
  Bind cursors to the fully resolved plan, not the cache slot, and expose only
  aggregate redacted hit/miss/eviction diagnostics.
- Add typed candidate sets whose identity domain, data snapshot, principal,
  authorization revision, and security-population identity cannot be mixed
  accidentally. Combining sets requires compatible contexts or explicit
  reauthorization.
- Generate Explain from the actual physical plan and Explain Analyze from the
  actual execution counters.
- Add rule-based graph-first, lexical-first, vector-first, exact/ANN, and query-
  embedding reuse selection. Include provider invocation/reuse cost without
  claiming cost-based optimization yet.
- Move pagination/cursor binding into the query/retrieval subsystem and bind
  tokens to request, plan/access path, data snapshot, catalog versions, ordering,
  principal, authorization revision, security-population identity, and
  continuation state. Natural-language continuation uses the bounded retained
  Phase 5 execution state and never invokes the provider again. Tokens are never
  proof of continuing authorization and contain no query text or raw vector.
- Keep daemon adapters responsible only for authentication, transaction/domain
  resolution, routing, protobuf mapping, and status mapping.
- Enforce the accepted defaults/hard ceilings: GQL 256 KiB/1 MiB; script
  1/4 MiB and 100/1,000 statements; 1,000/10,000 parameters and 8/32 MiB total;
  query text 64/256 KiB; retrieval paths 8/32; term expansions 1,000/10,000;
  postings/index entries 1/10 million; candidates 50,000/500,000; vectors
  100,000/500,000; graph starts 1,000/10,000; nodes 50,000/500,000; edges
  50,000/1,000,000; adjacency calls 10,000/100,000; intermediate rows
  50,000/500,000; output rows 10,000/100,000; retained memory 128/512 MiB;
  depth and workers 8/32; deadline 30/120 seconds. Coverage and provider budgets
  remain separate simultaneous limits. Mandatory-path exhaustion returns stable
  resource-specific `RESOURCE_EXHAUSTED` evidence (or `DEADLINE_EXCEEDED` for
  time); partial output requires explicit policy and cancellation releases
  retained memory and worker permits promptly.
- Preserve existing bounded read-your-writes for pure graph scans, filters,
  traversal, aggregation and mutation matching. Reject every lexical/text,
  semantic/vector, hybrid, Search Profile, typed-vector and retrieval-bearing
  GQL operation in every read-write transaction—even with an empty overlay—with
  `TRANSACTION_LOCAL_RETRIEVAL_UNSUPPORTED` before posting/index/vector access,
  query inference, budget mutation or graph mutation. Never substitute the base
  committed snapshot or partial results. Permit side-effect-free Explain only
  when it reports that execution requires a read-only transaction.

### SDKs

- Add typed GQL parameter builders for text, scalar and typed Float32 vectors;
  helpers for direct lexical/vector `SEARCH`, score/rank/evidence decoding,
  caller-lowered resource limits and stable resource-exhaustion inspection.

### Tests

- Logical and physical plan golden tests.
- Graph-first/vector-first and graph-first/lexical-first exact equivalence.
- Candidate identity-domain, data-snapshot, authorization-revision, and
  security-population mismatch rejection.
- Explain performs no graph/vector/posting/provider reads and marks a retrieval
  plan in a read-write transaction as non-executable without rejecting pure
  planning.
- Cursor rejects wrong request, plan, data snapshot, catalog version, principal,
  authorization revision, security population, or stale read view. Retained
  natural-language cursor state is memory-bounded, expires with its snapshot and
  never causes another provider attempt. Existing pure-graph read-write cursors
  also reject transaction/overlay changes.
- Empty and non-empty read-write transactions reject lexical, vector, semantic,
  hybrid, profile, caller-vector and GQL retrieval before any index/provider/
  budget access; retrieval-bearing mutations stage no mutation. Commit followed
  by a read-only transaction succeeds and observes the committed revision.
- Pure graph read-write queries continue to observe created, updated and deleted
  overlay nodes/edges under bounded scan/traversal budgets.
- Cancellation and every accepted default/hard budget limit, including strictest
  composition, execution-wide charging, retained-memory/worker release, stable
  resource reasons, explicit graph-cap truncation and no implicit partial result
  on server-default exhaustion.
- Direct GQL lexical/vector text/typed-vector goldens, active versus explicit
  version resolution, profile-form handoff, typed parameter failures, default
  relevance ordering, score/rank/evidence projection and removal of
  `SEMANTIC_SIMILAR`/textual fallback.
- Plan-cache hit/miss equivalence, structural versus value keying, literal auto-
  parameterization, no sensitive-value retention, active-version and policy
  invalidation, security reauthorization, readiness changes, planner-version
  flush, byte/entry LRU and idle expiry. Cache hits never bypass provider or
  execution budgets.
- Architecture test prevents query core imports of daemon/generated packages.
- Structured retrieval, direct GQL and profile execution map to the same
  authorized managed-inference or typed-vector no-provider operators.
- Console query controllers send typed scalar/text/vector parameters, preserve
  opaque revisions and structured failures, render explain/limits/evidence, and
  never persist query text/vector values. Compatibility mismatch hides all new
  query actions and fails closed.
- Lab runs grammar, typed-parameter, read-write rejection, resource-limit,
  cursor, cache-invalidation and removal-of-`SEMANTIC_SIMILAR` scenarios through
  both SDKs against exact contract revisions.

### Migration/reset

None. This is an execution-owner cutover. Each accepted request executes only
one physical plan.

### Operational checkpoint

Typed lexical and vector retrieval, legacy search translation, Console query/GQL
workflows and Lab scenarios use one planner/executor. Retrieval executes only in
read-only or implicit read snapshots initially; pure graph operations retain
their existing bounded read-write overlay.

## Phase 10 — Search Profiles, graph-assisted retrieval, and hybrid fusion

### Outcome

Deliver versioned reusable Search Profiles, graph-assisted refinement, common
result projection, evidence, and weighted RRF.

### `mycel-api`

- Add Search Profile definition/version lifecycle, validation, activation,
  usage, and operation-status RPCs.
- Add typed parameters, inference/query-vector bindings, versioned inference
  profiles, discovery paths, graph constraints/expansion, projection,
  refinement, fusion, policies, provider budgets, and execution/coverage
  budgets. Add the composed/hybrid variant to `ExecuteRetrieval` only in this
  phase, when the corresponding planner and executor are functional.
- Add `ExecuteSearchProfile` and `ExplainSearchProfile` using the same unified
  retrieval response/evidence and typed explain-precondition contracts as
  `ExecuteRetrieval` and `ExplainRetrieval`.
- Add the accepted GQL Search Profile form: `SEARCH <alias> USING PROFILE
  '<profile-id>' [VERSION '<version-id>'] PARAMETERS {...} AS <hit>`, resolving
  and pinning one immutable profile version and using the same score/rank/evidence
  and Explain contracts as direct retrieval.

### Daemon

- Compile profiles into the same logical plan used by typed retrieval and GQL.
- Pin definition, analyzer, index, ranking, embedding-space, and inference-
  profile versions. Activation rejects incompatible model/preprocessing/type
  combinations.
- Implement result projection from lexical document, embedding instance/set,
  and graph entity to a common authorized identity.
- Implement graph roles as mandatory constraint, optional discovery, and
  explicit expansion/refinement; never inherit container score automatically.
- Implement within-path deduplication, maximum semantic similarity per path as
  the initial aggregation, and weighted RRF with deterministic ties.
- Preserve authorized evidence for source path, original rank, raw score,
  matched terms, and graph traversal.
- Translate current hybrid `SearchService` requests into an equivalent transient
  logical profile so hybrid execution also has one owner.

### SDKs

- Add profile builders, typed parameter validation, execute/watch helpers,
  evidence decoding, and examples.

### Tests

- Profile lifecycle, stale activation plan, parameter type errors, pinned
  version incompatibility, natural-language query embedding, optional typed-
  vector bypass, one-query-vector reuse, provider denial/failure, and policy-
  permitted hybrid path degradation.
- RRF formula, absent-path behavior, weights, truncation, and deterministic ties.
- Common identity projection and deduplication.
- Graph constraints are mandatory; expansion adds candidates but no implicit
  score.
- Evidence authorization and redaction.
- Rare-significant-event, exact-identifier, multilingual, temporal, recent
  commit, and cross-topic fixtures.
- GQL, typed request, and profile forms compile to equivalent plans for shared
  cases.
- Go/Rust live-daemon profile execution.
- Console profile editors/execution views cover version pinning, typed
  parameters, explain, fusion/projection/provenance, path degradation and
  capability scopes while keeping natural-language input and generated vectors
  out of persistence and diagnostics.
- Lab profile scenarios cover managed-query embedding, budget/failure accounting,
  deterministic hybrid evidence and the pinned rare-event/multilingual datasets.

### Migration/reset

Existing hybrid requests require no data migration; they translate into the new
planner. Persisted profile definitions are new catalog data.

### Operational checkpoint

The replacement retrieval surface is feature-complete for lexical, vector,
custom hybrid, graph refinement, and reusable profiles through both SDKs,
Console and Lab acceptance scenarios.

## Phase 11 — Managed inference, generation cutover, and replacement qualification

### Outcome

Make the new inference control plane, generic derived-work contracts, and common
embedding publication path authoritative for both Mycel-managed and external
generation. Qualify the complete replacement while old RPC symbols still exist
only to enable an immediate safe removal in Phase 12.

### `mycel-api` and generated bindings

- Extend the existing `AdminRetrievalMaintenanceService` with managed generation,
  backfill and reconciliation start/retry/status operations using the same
  get/list/watch/cancel operation model established in Phase 5.
- Add `AdminRetrievalStorageService` inspect, digest-bound plan, confirmation-
  gated apply and get/list/watch/cancel operation contracts for authoritative,
  rebuildable-derived and ambiguous-legacy storage actions.
- Regenerate daemon/Go/Rust bindings before implementing or exposing the new
  methods.

### Daemon

- Route stale/missing discovery, authorized source reads, publication, and
  invalidation subscriptions through `DerivedDataService` and
  `EmbeddingService` for both managed and external workers.
- Replace semantic-specific dirty work/backfill with generic managed semantic
  maintenance that pins definition and inference-profile versions, runs as a
  dedicated service principal with explicit on-behalf-of scope, atomically
  reserves daemon-owned provider budgets and attempt identity, rechecks current
  revocation, records the provider-start fence and terminal sanitized evidence,
  invokes outside Raft apply and graph transactions, validates outputs, and
  publishes only after durable success plus source/upstream-freshness checks.
- Keep query embedding synchronous to the request deadline and stored-embedding
  generation asynchronous to graph commits. Verify graph saves never wait for
  AI or external workers.
- Enforce immutable generation mode per definition version. `MYCEL_MANAGED`
  admits only daemon generation, `EXTERNAL` never invokes a stored-generation
  provider, and `EITHER` allows either origin through one durable work epoch in
  which the first valid publication wins. Keep one origin per set, treat leases
  only as duplicate-work optimization, require an explicit regeneration epoch
  to supersede an already satisfied source snapshot, and preserve caller-supplied
  typed query vectors as the no-provider path.
- Separate the storage/index maintenance scheduler from inference/automation
  concurrency and provider budgets, while applying explicit shared host-resource
  admission where needed.
- Translate old semantic RPCs to the replacement execution owner where semantics
  are unambiguous; otherwise return an explicit replacement-required error. Do
  not release the transitional state as a compatibility promise.
- Implement and register replacement managed generation/backfill/reconciliation
  status, start, watch, cancel, and retry operations before removing old semantic
  maintenance APIs.
- Implement and register `AdminRetrievalStorageService` before cleanup: inspect
  is read-only; plans classify the complete inventory and consequences; apply
  requires the exact current digest, confirmation and all backup/quiescence/non-
  regenerable-data safeguards for authoritative actions. Unknown roots remain
  readiness blockers.
- Add architecture/runtime assertions that provider connectors are reachable
  only through the authorized inference subsystem and never from deterministic
  Raft apply, graph commit, index build, compaction, or raw storage packages.
- Qualify backup/restore, rolling restart, failover, managed maintenance,
  external publication, natural-language query embedding, typed-vector bypass,
  and both SDKs using only replacement APIs.

### SDKs

- Add managed generation/backfill/reconciliation start, retry, watch and cancel
  helpers plus retrieval-storage inspect/plan/apply/operation helpers generated
  from the Phase 11 contract; remove no legacy helper yet.

### Tests

- Managed/external generation-mode enforcement and races: one origin per set,
  first valid `EITHER` work-epoch publication wins, duplicate workers cannot
  supersede the same satisfied snapshot, source changes after read reject obsolete
  publication, explicit regeneration creates a new epoch, and the prior valid
  publication remains active on failure.
- Graph writes succeed while providers or external workers are absent, denied,
  rate limited, timed out, or failing.
- Invalidation subscription and managed-work restart, checkpoint, retention gap,
  reconciliation, and rebuild.
- Retrieval-storage classification, redaction, stale plan digest, confirmation,
  quiescence, backup/export and non-regenerable-data acknowledgement tests; no
  action silently deletes authoritative or ambiguous state.
- Atomic attempt admission/budget reservation and a durable provider-start fence
  precede every provider access; duplicate attempt identities return prior state
  without another provider effect; retries use new charged attempt identities;
  crash/timeout-after-start remains conservatively ambiguous; arbitrary metadata,
  raw errors and request content never enter evidence; ambiguous outcomes do not
  publish speculative data.
- No outbound provider call during graph commit, deterministic Raft apply,
  dependency invalidation, embedding publication, index build, compaction, or
  backup. Query and worker calls occur only through authorized inference paths.
- Three-node managed scenario: schema/inference profile -> source write -> stale
  discovery -> managed generation -> index catch-up -> natural-language and
  typed-vector/profile query -> leader change -> update/delete -> regenerate ->
  backup/restore.
- Three-node external scenario: schema -> source write -> stale discovery ->
  external publication -> index catch-up -> query -> leader change -> update ->
  republish -> backup/restore.
- Console tests cover common-operation reconnect/cancel and sanitized terminal
  errors for generation, reconciliation, retirement, rebuild and storage work;
  inspect is read-only, while plan/apply requires capability, exact digest and
  explicit consequence confirmation with no secret/raw-vector disclosure.
- Lab owns managed/external three-node, interrupted-operation, destructive
  Compose/k3d migration/reset and backup/restore scenarios with retained redacted
  evidence.

### Migration/reset

Generate a final inventory and conversion result for old semantic rules, work
items, inference profiles/endpoints/credentials/grants, provider budgets,
records, vector files, and callers. Require explicit operator confirmation for
ambiguous conversions before Phase 12 cleanup; preserve reusable inference
resources and sanitized usage/attempt evidence according to retention policy.

### Operational checkpoint

All required managed and external functionality passes through replacement APIs
and is operable through the exact-contract Console. Mycel Lab destructive and
long-running scenarios pass. No released client needs an old semantic endpoint
for the target architecture.

## Phase 12 — Remove obsolete APIs, components, and persisted formats

### Outcome

Remove the old semantic generation/search stack and transitional compatibility
fields immediately after replacement qualification. No deprecation period is
required.

### `mycel-api` removals

- Remove `SemanticService` after equivalent natural-language and typed-vector
  retrieval is available through `RetrievalService` and managed inference
  profiles.
- Remove `AdminSemanticService`, `AdminSemanticMaintenanceService`, and
  `AdminSemanticMigrationService` only after `AdminRetrievalMaintenanceService`
  and `AdminRetrievalStorageService` are registered and qualified.
- Remove old semantic generation-rule, dirty-work, rebuild, and legacy semantic-
  result messages after replacement definition, managed-maintenance, operation,
  and status contracts are live. Retain or revise generic inference profile,
  credential/grant, provider-budget, usage, and attempt contracts.
- Remove or rewrite the old `SearchService` after every supported operation is
  available through `RetrievalService`.
- Reserve deleted field numbers/names in messages that remain.
- Add deleted top-level symbols to `api/proto/REMOVED_SYMBOLS.md`; protobuf has
  no package-level reservation mechanism.
- Run and archive the intentional Buf breaking report against `develop`.

### Daemon removals

- Delete old daemon API adapters under `internal/daemon/api/admin/semantic_*`
  and `internal/daemon/api/client/semantic_*`.
- Delete legacy semantic generation-rule, backfill, dirty-work, semantic
  migration, provider-routing duplication, and compatibility code that has been
  replaced. Retain the generic authorized inference subsystem, connectors,
  credential grants, provider budgets, sanitized attempts, managed semantic
  maintenance, automation, and procedure integration.
- Remove `internal/daemon/app/semantic_async.go` and the graph-to-semantic dirty
  sink only after generic dependency invalidation and managed maintenance own
  the replacement path.
- Remove `SemanticIndex`, `SemanticIndexID`, `AdvancedEmbeddingRecord`,
  `SemanticIndexState`, transitional effective-ID helpers, and old vector-store
  interfaces/paths.
- Remove the old file-backed semantic index/vector implementation after the new
  authoritative vector store and index framework own all reads/writes.
- Remove the retired lexical serving implementation after new lexical cutover
  and rollback sign-off.
- Remove schema boolean shortcuts such as generic `Semantic` indexing when
  replaced by explicit definitions/indexes.
- Remove graph `Content`, `BlobRef`, and `Props` fields and all fallback reads
  after canonical graph migration coverage passes.
- Remove old Raft/WAL record handlers only after snapshot/restore no longer
  emits or requires them. Keep explicit unsupported-format detection.
- Add architecture tests that fail if removed names/packages reappear.

### SDK removals

- Remove old semantic/search generated bindings through regeneration.
- Replace Go `semantic.go` and obsolete search helpers/tests with retrieval,
  managed-inference, maintenance, and embedding helpers as appropriate.
- Replace Rust `semantic.rs` and obsolete hybrid/semantic wrappers/tests with
  the corresponding replacement helpers.
- Update READMEs, examples, compatibility metadata, changelogs, and minimum
  daemon/API commit declarations.

### Console removals

- Delete legacy Tauri semantic/search/maintenance commands, TypeScript semantic/
  lexical models, Semantic Rules/Vector Stores/Direct Semantic Search routes and
  old `semantic.*` capability/role assumptions after replacement features pass.
- Keep replacement code feature-owned under `src/features`; do not move new
  catalog/retrieval/storage behavior into `src/services/adminService.ts`.
- Update `.release/mycel-compatibility.json`, its validator, navigation and
  feature registry to the exact replacement Rust SDK/API/daemon contract. Fail
  closed on a runtime mismatch and remove the old v0.26 compatibility line.
- Preserve only target structured errors, opaque revisions, typed GQL parameters,
  operation models and sensitive-input protections. Do not commit generated
  bindings, `node_modules`, `dist` or `src-tauri/target`.

### Mycel Lab removals

- Delete legacy semantic suite code, templates, fixtures and SDK calls after each
  replacement scenario ID has current evidence.
- Update Go SDK pins, Compose/k3d images, provider emulator configuration,
  expected metrics and report provenance to the replacement contract. Reject
  floating/latest image or SDK identities for qualification runs.

### Migration/reset

The supported pre-production cutover is:

1. create and verify a backup/export of authoritative graph and new catalog/set
   data;
2. stop every node in the consistency domain;
3. run the retrieval storage preflight;
4. archive or explicitly delete old semantic and old lexical artifact roots;
5. start the new daemon, which refuses ambiguous old-format directories;
6. rebuild local indexes from authoritative data;
7. regenerate or republish any embeddings that were not migrated into new sets
   using the configured managed or external generation policy;
8. validate managed natural-language retrieval, typed-vector retrieval,
   maintenance, security exclusion, and backup/restore before deleting the
   archive.

A full development reset through the existing `make reset` path remains allowed.
Use the already registered `AdminRetrievalStorageService` and its CLI with read-
only `InspectRetrievalStorage`, digest-bound `PlanRetrievalStorageAction`,
confirmation-gated `ApplyRetrievalStorageAction`, and get/list/watch/cancel
operation methods. Classify every item as authoritative, rebuildable derived, or
ambiguous legacy state. Rebuildable artifacts are fenced/quarantined and rebuilt
without silent deletion. Ambiguous roots block readiness. An authoritative
embedding reset requires domain quiescence, a verified backup/export outside
development mode, explicit acknowledgement of externally generated data that
cannot be regenerated, and replicated deletion/tombstone transactions rather
than filesystem removal.

Rollback after authoritative data is written in the new format requires a
pre-cutover backup restore; there is no down-conversion to old semantic records.

### Tests

- All repositories compile with no removed generated symbols.
- Source scans find no transitional type names or deprecated graph fields.
- Startup refuses ambiguous old roots with `FAILED_PRECONDITION`, stable
  `MIGRATION_REQUIRED` storage-compatibility detail and an actionable inspect/
  plan/apply path; it never silently deletes them.
- Stale plan digest/confirmation rejection, clean reset, derived-only rebuild,
  targeted authoritative retrieval reset, graph-preserving upgrade, and restored
  backup scenarios.
- New APIs and SDKs pass with old services absent from reflection/service lists.
- Console source/navigation/capability scans find no old semantic/lexical route,
  command or type ownership; compatibility validation rejects the old line.
- Lab source/config scans find no old service/RPC/resource symbols and a fresh
  replacement scenario run, not archived legacy evidence, is required.

### Operational checkpoint

The daemon starts and serves only the target retrieval architecture. Graph,
catalog, embedding, lexical, vector, profile, query, backup, cluster, Console and
Lab acceptance operations remain functional.

## Phase 13 — Distributed hardening, benchmarks, and release evidence

### Outcome

Complete correctness, recovery, operational, and performance evidence for the
new architecture.

The accepted Phase 6 closure supersedes the older ANN assumptions in this
section: Phase 13 does not reopen HNSW, Vamana, IVF-Flat or IVF-PQ, emits no ANN
production claim and treats ANN-specific release fields as not applicable unless
a future architecture review explicitly authorizes new work. The detailed
active sequencing and approval boundary are recorded in the
[Phase 13 implementation plan](semantic-refactoring/phase-13-distributed-hardening-release-evidence-implementation-plan.md).

### Work

- Add bounded diagnostics and Prometheus metrics for authoritative data/security
  watermarks, snapshots, dependency freshness, journal consumers, index lag,
  base/searchable/durable/statistics revisions, coverage-budget failures,
  generation state, storage-maintenance budgets, inference authorization/
  denials, provider budgets/latency/rate limits, query embedding, fallback, and
  errors.
- Harden and qualify the already registered retrieval-maintenance rebuild,
  validate, compact, inspect, managed-generation, reconciliation and cancellation
  operations, preserving the distinction between replicated logical intent and
  node-local progress.
- Add backup manifest evidence for authoritative vector pools and rebuildable
  lexical/vector generation artifacts.
- Add integrity validation and conservative repair/rebuild procedures.
- Run the accepted versioned datasets: 100,000 x 1,536 exact vectors; 1,000,000 x
  768 ANN vectors at fixed filter selectivities; pinned BEIR/MS MARCO subsets;
  LDBC SF1/SF10; and a generic 100,000-entity Commonfolio-like hybrid workload.
- Preserve exhaustive reference implementations permanently.
- Add versioned benchmark manifests, generators, runner configuration and report
  schemas plus `test-retrieval-reference`, `benchmark-retrieval-engine` and
  `benchmark-retrieval-cluster` make targets; reports record commit, dataset,
  checksum, seed, resource/catalog versions, environment and cache state.
- Document operator upgrade, reset, rebuild, readiness, backup/restore, and
  rollback procedures.
- In `mycel-console`, add Playwright configuration, sanitized target-shaped
  fixtures, accessibility checks and live-contract smoke orchestration without
  introducing Console-only semantics.
- In `mycel-lab`, add exact-revision Compose/k3d configurations and a release
  evidence manifest linking daemon/API/Go SDK/Rust SDK/Console revisions,
  images, datasets, scenario IDs, runner profiles and redacted artifacts.

### Tests and qualification

- `go test -race` for commit, graph, derived, embedding, vector, index, lexical,
  query, inference, projection, and daemon API packages.
- Compose and k3d three-node validation, leader disruption, restart soak,
  retained-volume rejoin, empty-storage rejoin, snapshot installation, and
  system backup/restore.
- Journal retention exhaustion and rebuild.
- Interrupted vector compaction, lexical merge, index build, and MVCC GC.
- Long snapshot pressure and explicit expiry.
- Mixed read/write load and query cancellation.
- Run four accepted profiles: Linux AMD64/ARM64 correctness CI; dedicated AMD64
  AVX2 and ARM64/NEON engine runners with at least 16 cores, 64 GiB RAM and local
  NVMe; and a three-node 8-vCPU/32-GiB/250-GiB-SSD/10-Gbps cluster. Pin OS/kernel,
  Go/image/configuration, CPU/storage mode, dataset checksum and seed; disable
  swap/noisy-neighbor sharing for performance qualification.
- Run cold/warm concurrency 1/8/32 with two-minute warm-up, ten-minute measure and
  five repetitions. Record p50/p95/p99, throughput, CPU, heap/RSS/mapped memory,
  allocations, GC, page faults, I/O, storage, write amplification, index lag,
  build/merge impact, recall and plan-cache behavior. Correctness CI establishes
  no latency claim.
- Require 100% exact/reference, snapshot-complete and security-exclusion
  correctness; ANN recall@10 >=95%; and controlled warm engine p95 targets of
  lexical <20 ms, exact vector <50 ms, ANN discovery <50 ms and post-embedding
  hybrid <200 ms at the declared scope/concurrency. Flag two confirmed five-run
  comparisons with >10% p95 latency increase or throughput decrease (ignoring
  latency changes below 2 ms) or >15% memory/storage increase. Distributed runs
  also require no acknowledged-data loss, authorization leak or readiness/
  coverage violation. Report external-provider latency separately.
- Run Console Rust/Tauri live-daemon integration, React/controller tests and
  Playwright browser flows with exact compatibility/capability gating,
  accessibility and artifact-redaction assertions.
- Run Mycel Lab's replacement Compose/k3d reliability, destructive recovery and
  benchmark suites from clean provisioning and validate the evidence manifest;
  no archived legacy semantic run may satisfy a target scenario.

### Playwright qualification

`mycel-console` owns Playwright because it is the browser UI boundary. Cover
compatibility mismatch, effective-capability navigation/actions, catalog and
schema version lifecycle, write-only credentials, embedding-set publication,
exact/ANN/lexical/GQL/profile retrieval, revision/evidence/error rendering,
operation reconnect/cancel, and confirmation-gated storage plan/apply. Use the
feature transport seam with target-shaped sanitized fixtures for deterministic
browser cases; mocked transport alone is not release evidence. Critical flows
also run through the real Rust/Tauri command mapping against a disposable live
daemon/cluster, with at least a browser smoke lane backed by that live contract
on supported runners. Screenshots, traces, videos and reports must not contain
credentials, query/source text or raw vectors. Mycel Lab continues to own
Compose/k3d disruption, destructive recovery and long-running backend scenarios
rather than duplicating them in browser tests.

### Operational checkpoint

Release evidence proves authoritative atomicity, exact-reference correctness,
security exclusion, replica recovery, rebuildability of indexes, durability of
vectors, SDK interoperability, exact Console compatibility/operability, Mycel
Lab scenario provenance, and documented operational recovery.

## Design-section traceability

| Design section | Current paths and tests | Planned change | Phase |
| --- | --- | --- | --- |
| 1. Architecture and boundaries | `internal/daemon/app`, `internal/query`, `internal/search`, `internal/inference`; Console Tauri commands/features; Lab actors/suites | Enforce target dependency direction, thin daemon and Tauri adapters, controlled managed inference plus optional external generation, and Lab as acceptance rather than authority | 0, 3, 5, 9, 11-13 |
| 2. Transaction and durability | `internal/graph/storage/txn.go`, `internal/graph/service/raft*.go`, Raft/snapshot tests | One authoritative transaction substrate/commit log, hidden family records, atomic journal visibility, watermark, MVCC and consistent snapshots | 1, 2 |
| 3. Generic derived-data dependencies | Current semantic dirty work and schema indexing flags; semantic maintenance tests | Generic `DataRef`, provenance, reverse dependencies, transitive freshness and invalidation | 2, 4 |
| 4. Embedding catalog and schema | `internal/embedding/catalog`, `internal/embedding/domain`, `internal/schema`, `internal/inference`; parser/compiler tests | One global type authority, durable usage claims, definition versions, stable field IDs, immutable inference/profile/budget versions, managed/external generation policy, schema defaults and plans | 3 |
| 5. Embedding sets and publication | `AdvancedEmbeddingRecord` and semantic record tests | Immutable sets/instances, generations, finalize/publish/abort, source-preconditioned atomic pointer switch | 4 |
| 6. Authoritative vector storage | `internal/semantic/vectorstore`, file-store tests | Bounded direct-Raft Float32 pools/segments, resumable BUILDING sets, quotas/backpressure, location table, pinned handles, checksummed snapshots, compaction and backup | 4 |
| 7. Unified index management | `internal/projection`, semantic/lexical readiness tests, schema indexes | Shared logical index catalog, versions, local generations, scheduler, Flat/HNSW | 5, 6 |
| 8. Committed change journal | `internal/graph/journal`, async lexical/semantic tests, journal retention tests | Transaction-wide typed journal coordinated with authoritative commit and consumer rebuild | 1, 5, 7 |
| 9. Shared consistency contract | Semantic/search consistency helpers and tests | Independent freshness/coverage/accuracy, bounded complete coverage, explicit partial policy, missing-derived distinction, revision evidence and typed failures | 5, 8, 9 |
| 10. Vector query execution | `internal/semantic/search`, `internal/inference`, query semantic ports/planner tests | Managed query embedding or typed-vector input plus exact/ANN/delta/rerank/candidate operators in shared planner | 5, 6, 9 |
| 11. Graph-assisted semantic retrieval | Graph query access, hybrid fusion tests | Explicit graph constraint/discovery/expansion and detailed refinement | 9, 10 |
| 12. Lexical logical model/analyzers | `internal/search/lexical/analyzer`, parser tests | Versioned analyzer catalog and typed expressions | 3, 7 |
| 13. Lexical physical storage | `internal/search/lexical/storage`, compaction tests | Native field dictionaries, postings, positions, immutable segment format and manifests | 7 |
| 14. Lexical ranking/statistics | Current BM25/index tests | Reference BM25/BM25F, forward inventory, incremental revisioned statistics | 7, 8 |
| 15. Lexical snapshot consistency | Projection checkpoints and lexical service tests | Coherent base + delta + suppressions + stats read view | 8 |
| 16. Lexical query execution | Lexical service/index and query executor tests | Neutral lexical operators, DAAT then proven safe pruning, shared budgets | 8, 9 |
| 17. Hybrid/Search Profiles | `internal/search/hybrid/fusion.go`, hybrid API tests | Versioned profiles, result projection, graph refinement, RRF and evidence | 10 |
| 18. External API | Current semantic/search/inference protos, daemon/SDK tests, Console command/type/capability mappings | Accepted v1 catalog/data/retrieval/profile/inference-control/maintenance/storage APIs, compatibility response, capability registry, introspectable versions, common operations, `DomainRevision`, per-path evidence, structured errors, sensitive-input rules and removal of old services | 2-12 |
| 19. Benchmarking | Existing Go benchmarks, Console Jest tests and Lab cluster harnesses | Accepted AMD64/ARM64/three-node runner profiles, fixed vector/IR/LDBC/hybrid manifests, exact/recall targets, Console Playwright/live-contract qualification, Lab provenance, warm/cold concurrency matrix and relative release-regression gates | 0, 6-8, 13 |
| 20. Sequencing/open details | Existing projection and query implementation plans | This phased plan plus accepted architecture gates and explicit remaining implementation details | 0-13 |
| 21. Correctness invariants | Raft, readiness, authorization, search and recovery tests | Invariant-specific acceptance gates in every phase | All |
| 22. Agent workflow | Repository guidance, generation scripts, Makefiles, Console compatibility validator and Lab workflow checks | Six-repository API-first PR train, generated-code rules, exact compatibility/provenance, phase gates, reset and rollback evidence | All |
| 23. Revision contracts | Graph revisions/fences, access/session snapshots, idempotency tests | Entity/field/collection data revisions, separate current security revisions, minimum revisions, pinned snapshots, erasure semantics and commit-time validation | 1, 2, 5, 8, 9 |
| 24. Dependency contracts | No generic package; current semantic dirty/reliability tests | Generic dependency DAG, freshness and publication races | 2, 4 |
| 25. Embedding/API contracts | Semantic rules/records, inference resources and semantic API tests | Global type claims, definition/generation policy, versioned managed inference, authoritative attempts/budgets, set contracts and SDK lifecycle helpers | 3, 4, 5, 11 |
| 26. Vector/numerical contracts | File vector-store tests | Accepted Float32 format/conversion/normalization/scoring/tie contract, canonical exact kernels, mandatory ANN final rescoring, SIMD parity, compaction and durability | 4, 6 |
| 27. Index/journal contracts | Projection registry, graph journal, readiness tests | Shared catalog/generations/checkpoints/scheduler and typed logical journal | 1, 5, 6 |
| 28. Lexical physical contracts | Analyzer/index/storage packages and tests | Codecs, block iterators, segments, forward inventory, merge and fuzzing | 7 |
| 29. Corpus statistics/ranking | Current BM25 implementation/tests | Revision-compatible incremental stats, BM25F, security gate | 7, 8 |
| 30. Snapshot-complete read views | Current lexical/semantic consistency code | Shared data-snapshot/current-security read views with base + retained delta + bounded catch-up/fallback, historical retention and explicit coverage errors | 5, 8 |
| 31. Query/hybrid execution | `internal/query/*`, `internal/search/hybrid/*` tests | Shared physical operators, accepted GQL `SEARCH`/typed parameters, bounded plan cache, concrete resource defaults/ceilings, Explain, profile compilation/evidence, pure-graph overlays and explicit read-write retrieval rejection | 9, 10 |
| 32. Acceptance gates | Existing Make targets, Console Jest/build/compatibility checks and Lab cluster suites | Six-repository phase exits, Playwright/live-daemon checks, exact Lab evidence manifests, retained reports and removal scans | All |

## Test strategy by layer

### Unit and property tests

- lifecycle state machines and validation;
- revision/freshness algorithms;
- deterministic command encoding and idempotent apply;
- canonical Float32 conversion, normalization, metric, threshold, tie, exact
  Top-K and scalar/SIMD numerical references/tolerances;
- lexical analyzers/codecs/scorers/statistics;
- GQL `SEARCH` grammar/typing, plan-cache keying/invalidation/LRU, planner rules,
  candidate sets, cursors, fusion, and every concrete resource budget;
- SDK request builders and error mapping;
- Console feature models/controllers, opaque revision handling, capability gates,
  structured errors, operation reducers and sensitive-input lifecycle;
- Lab configuration/provenance validation and scenario state machines.

### Fuzz tests

- vector and lexical binary headers/sections/checksums;
- postings/position/varint decoding;
- query/profile parameter decoding;
- cursor and page-token parsing;
- journal and snapshot decoding;
- malformed protobuf values at adapter boundaries.

### Integration tests

- real local storage and process restart;
- graph/catalog/embedding atomic commit fault injection;
- live gRPC adapters with authentication and routing;
- generated Go and Rust clients against one daemon;
- Console Rust/Tauri command mappings against a live daemon plus React transport
  contract tests;
- Lab exact-revision actors against clean Compose/k3d environments;
- backup/restore and rebuild from authoritative data.

### Distributed tests

- three-node leader change and read routing;
- snapshot install and empty-storage rejoin;
- local generation absent/corrupt on promoted leader;
- journal lag/retention gap and rebuild;
- rolling restart across persisted-format boundaries;
- partition ownership and minimum-revision reads.

### Reference and differential tests

- exact Float32 search versus optimized exact and ANN rerank;
- exhaustive lexical matching/scoring versus DAAT/WAND variants;
- full statistics recomputation versus incremental updates;
- graph-first versus retrieval-first exact plans;
- direct typed plan versus equivalent Search Profile/GQL plan;
- old/new lexical shadow comparisons before cutover only.

### End-to-end tests

- use Go and Rust SDKs to create schema/catalog/inference resources, write graph
  sources, generate embedding sets through managed maintenance and external
  publication, build indexes, query natural-language and typed-vector retrieval
  and profiles, update/ordinary-delete/security-erase sources, observe
  invalidation, regenerate/republish, fail over, and restore from backup;
- use Mycel Lab for exact-provenance Compose/k3d destructive, disruption,
  backup/restore, long-running and benchmark scenarios;
- use Playwright in `mycel-console` for the browser boundary and require the
  complementary Rust/Tauri live-daemon contract lane; mocked UI transport alone
  is not release evidence.

## Validation commands

Run the smallest relevant target during development and the complete gate at
phase exit.

### `mycel-api`

```bash
make format
make test
make breaking BREAKING_AGAINST=<approved-develop-baseline>
```

Breaking output is expected only for an explicitly approved cutover tranche—
currently the Phase 9 QueryService/GQL parameter cutover and the Phase 12
obsolete-symbol removals—and must be archived and reviewed against the approved
`develop` baseline.

### `mycel`

```bash
make test
make docs-check
make test-integration-raft-subsystems
make test-integration-routing
make test-integration-client-admin
make test-integration-graph-consistency
```

After the Phase 13 harness lands, qualification also runs:

```bash
make test-retrieval-reference
make benchmark-retrieval-engine PROFILE=<amd64-avx2|arm64-neon>
make benchmark-retrieval-cluster PROFILE=three-node
```

At persistence, routing, or release gates also run, as applicable:

```bash
make test-compose-cluster
make test-k3s-cluster
make test-k3s-raft-disruption-smoke
make test-k3s-raft-disruption-edges
make test-k3s-system-backup-restore
```

Targeted race tests must include changed packages, for example:

```bash
go test -race ./internal/commit/... ./internal/derived/... \
  ./internal/embedding/... ./internal/vector/... ./internal/index/... \
  ./internal/search/... ./internal/query/... ./internal/inference/...
```

### `mycel-go-sdk`

```bash
MYCEL_API_ROOT=../mycel-api make generate
MYCEL_API_ROOT=../mycel-api make test
```

### `mycel-rust-sdk`

```bash
MYCEL_API_ROOT=../mycel-api make generate
make ci
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo doc --workspace --no-deps
```

### `mycel-console`

```bash
npm ci
npm run validate:mycel-compatibility
npm test -- --runInBand
npm run build
cargo test --manifest-path src-tauri/Cargo.toml
cargo clippy --manifest-path src-tauri/Cargo.toml --all-targets -- -D warnings
```

After the Phase 13 Playwright harness lands:

```bash
npm run test:e2e
npm run test:e2e:live
```

### `mycel-lab`

```bash
make test
make build
make check-docs
make check-workflows
```

After the replacement suites land, phase/release gates also run their pinned
scenario targets, for example:

```bash
make test-semantic-refactor-compose
make test-semantic-refactor-k3d
make benchmark-semantic-refactor
make validate-semantic-refactor-evidence
```

These target names are delivered with the Phase 13 harness and must reject
floating image/SDK identities or incomplete provenance.

## Rollback and recovery policy

- **Additive API/catalog phases:** code rollback is allowed if no new
  authoritative resource was created. Once new catalog data exists, prefer a
  forward fix or restore from backup.
- **Commit/MVCC/security/vector format phases:** there is no automatic down-
  conversion. Rollback requires a verified pre-upgrade backup and must not
  resurrect revoked authorization or security-erased data. Legacy hash-derived
  authorization tokens and cursors are invalid after the monotonic-revision
  migration.
- **Local index phases:** stop serving the generation, quarantine its rebuildable
  artifacts, and rebuild or restore the previous serving generation; delete the
  quarantine only through an explicit operator action.
- **Failed publication:** prior set/index/profile version remains active.
- **Journal gap:** mark affected consumers `rebuild_required`; never invent a
  checkpoint.
- **Corrupt authoritative vector storage:** fail closed and restore from backup;
  do not treat it as a cache miss.
- **Corrupt lexical/ANN artifacts:** quarantine and rebuild from authoritative
  graph/catalog/embedding state.
- **Ambiguous old-format startup:** refuse affected-domain readiness with stable
  `MIGRATION_REQUIRED` evidence and print the exact inspect/plan/apply or restore
  command.
- **Console rollback:** only deploy a Console whose exact Rust SDK/API/feature
  contract matches the target daemon. On mismatch, fail closed; never re-enable
  removed UI actions through method probing or compatibility shims. Browser
  persistence is not a recovery source for credentials, query text or vectors.
- **Lab rollback:** pin the previous complete six-repository/image manifest and
  rerun its scenarios. Do not combine artifacts from different manifests or use
  an old semantic pass as evidence for a forward contract.

## Completion criteria

The refactor is complete only when:

- graph, catalog, dependency, embedding metadata/vector, and journal effects are
  recoverably coordinated behind one visible commit watermark;
- embedding types have one DBMS-scoped authority with durable usage claims and
  coordinated retirement; definition versions, sets, and vectors use the new
  authoritative partition contracts;
- lexical and vector indexes are optional replica-local access paths with
  data-snapshot/current-security read views, homogeneous security populations,
  bounded complete-coverage behavior, and explicit historical-retention errors;
- typed lexical/vector/profile requests and the accepted GQL `SEARCH` forms
  compile through the shared planner; bounded plan caching preserves uncached
  semantics and every concrete query/retrieval resource ceiling is enforced;
- exact reference results remain invariant across flush, merge, compaction,
  restart, replay, and failover;
- managed workers and external workers can discover and publish derived data
  with commit-time source validation; natural-language query embedding and
  managed maintenance invoke providers only through authorized profiles,
  credential grants, budgets, durable sanitized attempts, and non-Raft side-
  effect boundaries;
- old semantic generation/search APIs, transitional types, semantic-specific
  provider-routing/maintenance duplication, semantic-index storage, legacy
  lexical serving code, and deprecated graph fields are removed while the
  generic inference subsystem remains supported;
- both SDKs expose only the replacement surface and pass live-daemon tests;
- Mycel Console pins the exact replacement Rust SDK/API/daemon contract, fails
  closed on incompatibility, uses feature-owned typed adapters/controllers,
  exposes effective-capability-gated catalog/retrieval/operation/storage flows,
  preserves structured errors/opaque revisions/sensitive-input rules, contains
  no legacy semantic UI ownership, and passes component, Tauri live-daemon and
  Playwright qualification;
- Mycel Lab pins exact daemon/API/SDK/Console/image/config identities, contains
  no legacy semantic scenarios, passes replacement Compose/k3d destructive and
  long-running acceptance, and publishes a complete redacted evidence manifest;
- backup/restore, cluster recovery, security exclusion, rebuild, and benchmark
  evidence are retained and documented; exact/reference, snapshot-complete,
  security-exclusion, readiness/coverage and acknowledged-data durability gates
  pass without exception;
- ANN recall, controlled-runner p95 and release-regression gates pass against the
  accepted baseline. Changing a performance threshold requires an explicit,
  measured amendment to the technical design baseline before release, never an
  ad hoc per-run waiver.
