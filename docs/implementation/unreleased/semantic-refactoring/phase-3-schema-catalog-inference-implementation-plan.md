# Phase 3 schema, catalog and inference implementation plan

Status: Complete — approved by [`phase-3-exit-review.md`](phase-3-exit-review.md)

Authority: [`docs/design/semantic-refactoring.md`](../../../design/semantic-refactoring.md), Technical Design Baseline 2.0, sections 3–6, 12, 22–24 and ADR-SR-003/004/008

## Outcome and boundaries

Phase 3 delivers replacement management APIs for revision-bound schema planning, the DBMS-scoped embedding-type catalog and durable usage claims, domain-owned embedding definitions, versioned analyzers and the managed inference control plane. Catalog resources are authoritative, versioned and recoverable through replay and snapshots. Existing semantic search, generation and maintenance remain operational through transitional adapters. Physical embedding sets, authoritative replacement vectors, physical retrieval indexes, `EmbeddingService`, `DerivedDataService` and replacement retrieval execution are not introduced in this phase.

The implementation is split into independently testable tranches. Public sequencing remains `mycel-api` → generated daemon bindings → daemon → Go SDK → Rust SDK → Console → Mycel Lab. Every tranche must leave existing graph, schema, inference and semantic behavior functional.

## Delivery tranches

### Tranche 3A — Public contracts and generated bindings

Additive target contracts under `mycel.admin.v1`:

- `embedding_type.proto`: immutable structural type contract, metadata updates, lifecycle, durable usage claims, reconciliation and operation-backed retirement/deletion;
- `embedding_definition.proto`: domain-owned definitions and immutable versions, stable source bindings, generation mode, exact type/profile/budget dependencies, lifecycle and bounded usage;
- `analyzer.proto`: logical analyzers, immutable pipeline versions, activation/lifecycle and bounded usage;
- `inference_catalog.proto`, `inference_profile.proto`, `inference_credential.proto`, `inference_authorization.proto`, `inference_budget.proto` and `inference_attempt.proto`: stable logical resources, immutable versions, write-only credential secret inputs, current revocation, deterministic routes, daemon-owned budgets/attempts and sanitized evidence;
- `schema.proto`: revision-bound `ValidateSchema`, `PlanSchema` and `ApplySchema`, stable entity/field identities, resolved defaults and dependency, ambiguity and destructive-change diagnostics.

Common contract rules:

- every versioned resource exposes typed parameters, exact resolved identities/fingerprints, lifecycle/readiness, validation diagnostics and bounded usage references;
- lifecycle writes accept opaque etag preconditions and idempotency keys where declared by the operation map;
- retirement/deletion and reconciliation return the common long-running operation envelope;
- credentials are write-only on create/rotate; no response contains plaintext or ciphertext secret material;
- capability ownership follows `capability-registry.json`; no target `IntelligenceAccess*` resource is added;
- existing legacy RPCs remain available during the transitional period.

Extend executable descriptor/operation checks and regenerate daemon, Go and Rust bindings without hand edits.

### Tranche 3B — Global embedding-type authority and usage claims

Packages:

- new `internal/catalog/model`
- new `internal/catalog/storage`
- new `internal/catalog/service`
- `internal/clustering/consensus`
- `internal/daemon/app`
- `internal/daemon/api/admin`

Implement one DBMS-scoped Raft authority for embedding types and claims:

- immutable structural fields: stable type ID, explicit `SpaceID`, dimensions, component format, metric and normalization/numerical contract;
- metadata-only etag updates;
- lifecycle `ACTIVE -> DEPRECATED -> RETIRED -> DELETED`, with reactivation only from `DEPRECATED` and permanent tombstones;
- idempotent claim state machine `RESERVED -> BOUND -> RELEASED`, plus unresolved/reconciliation evidence;
- deterministic reservation ordering against deprecation;
- partition fences and durable acknowledgements for retirement;
- deletion only with zero non-released or unresolved claims;
- complete WAL/Raft replay, snapshot/restore and fail-closed corruption behavior;
- idempotent built-in type seed migration through the normal registration path.

Claim creation never performs a remote catalog read during partition apply. The owning partition persists the claim ID and immutable type fingerprint in the root resource record.

### Tranche 3C — Domain catalogs, analyzers and local claim binding

Packages:

- new `internal/embedding/definition`
- new `internal/search/lexical/analyzer/catalog`
- `internal/graph/service`
- `internal/graph/storage`
- `internal/derived/dependency`
- `internal/daemon/api/admin`

Implement authoritative domain-owned resources in the partition transaction substrate:

- logical embedding definitions and immutable versions;
- generation mode fixed per version: `MYCEL_MANAGED`, `EXTERNAL` or `EITHER`;
- exact type ID/fingerprint, source selector/cardinality, stable field bindings, derivation dependencies, managed generation/query profile versions and budget-policy version;
- logical analyzers and immutable character-filter/tokenizer/token-filter pipeline versions;
- built-in standard, keyword, English, French and technical analyzer seed migrations;
- active-version pointers, lifecycle, readiness, validation diagnostics and bounded usage indexes;
- reverse dependency and affected-index maps compiled at activation;
- local claim binding protocol with durable `ABANDONED` and `DELETED` tombstones before global release;
- conservative reconciliation after ambiguous outcomes.

Definition sets/vectors beneath a claimed definition use local references and never create one global claim per instance.

### Tranche 3D — Revision-bound schema planning and atomic apply

Packages:

- `internal/schema/dsl`
- `internal/schema/model`
- `internal/schema/compile`
- `internal/schema/service`
- `internal/graph/service`
- `internal/daemon/api/admin`

Implement:

- validation against a selected current schema/catalog revision;
- side-effect-free plan creation with opaque plan ID, input revision/fingerprint and expiry;
- explicit stable entity/field IDs, field bindings, rename actions and dynamic-field promotion/backfill actions;
- resolved embedding/analyzer/profile/budget defaults and exact dependency fingerprints;
- dependency, ambiguity and destructive-change diagnostics;
- stale-plan rejection at apply;
- global claims issued before partition apply;
- one authoritative partition commit containing schema/catalog changes, definition versions, dependencies and active schema pointer;
- conservative unreleased claims after ambiguous commit outcomes;
- explicit migration blockers for ambiguous multi-type bindings and permissive-field dependencies.

Existing direct schema APIs remain operational as compatibility adapters over validation/planning/apply where their behavior can be preserved safely.

Implementation status: exact default resolution and apply-time fingerprint
revalidation, affected-index compilation, schema-issued definition/version claims,
atomic local `BOUND` evidence, durable `ABANDONED` cleanup, dynamic-field promotion,
and resumable embedding/dynamic backfill records are implemented. Managed schema
directives are fenced from direct compatibility writes. Backfill records now use
bounded owner/generation leases, heartbeats, retry fencing and idempotent progress;
a daemon worker reclaims expired work and executes dynamic-field canonicalization
through ordinary graph transactions. Automatic claim reconciliation repairs
`BOUND`/release acknowledgement loss and persists verified contradictions as
`UNRESOLVED`. Multi-node tests cover split system/partition leaders, lost bind/release
acknowledgements, durable unresolved retirement fences, leadership-loss checkpoint
fencing, crash after graph commit, lease reclaim, idempotent canonical node/edge
promotion, completion and restart. Tranche 3D is qualified for transition to 3E
under [`phase-3d-exit-qualification.md`](phase-3d-exit-qualification.md).
Schema-issued embedding backfills intentionally remain pending until the Phase 4
physical executor exists; destructive operational qualification remains separately
approval-bound.

### Tranche 3E — Managed inference control plane

Packages:

- `internal/inference/model`
- `internal/inference/storage`
- `internal/inference/service`
- `internal/inference/runtime`
- `internal/daemon/api/admin`
- transitional semantic inference adapters

Make `internal/inference` the sole authoritative provider control plane:

- stable endpoint/model/capability/price-definition/profile/budget-policy resources and immutable versions;
- exact embedding type/model/preprocessing/output-contract compatibility;
- deterministic configured route priority and failover policy;
- global type claims for directly type-bound profile versions;
- encrypted secret versions, write-only secret mutation inputs and metadata-only reads;
- revisioned credential grants and authorization policies with current revocation;
- immutable price-definition versions bound to exact capability versions, integer currency-micro rates and upward token-rate rounding;
- atomic attempt admission, authoritative estimated-cost calculation and budget reservation before provider access;
- known terminal usage recomputed through the pinned price version while unknown or ambiguous usage retains the conservative reservation;
- active budget references and nonterminal accounting fence price-version retirement;
- durable provider-start fence, duplicate-attempt suppression and conservative charging of ambiguous post-start outcomes;
- append-only sanitized attempt evidence without prompts, source text, secret material, provider bodies or raw vectors;
- replay/snapshot-stable authorization, budget and attempt state.

Endpoint or credential rotation may preserve a definition only when the pinned model, preprocessing and output contract is unchanged. A changed model or preprocessing contract requires a new profile version, embedding type and definition transition.

Implementation status: the replacement inference authority, exact resource/version
contracts, encrypted credentials, authorization revisions, price-bound budget
admission, provider-start fencing, duplicate suppression, conservative ambiguity,
sanitized attempt evidence, replay and snapshot support are implemented. A runtime
service now reconciles expired attempts only on the local system-Raft leader.
Multi-node evidence covers terminal-publication loss after one provider call,
duplicate suppression after failover, conservative ambiguous settlement,
deterministic configured failover, retry limits, terminal replay, reconnectable
watch cursors and restart persistence. Deterministic legacy endpoint,
non-embedding model and capability mappings create stable version-one replacement
resources; ambiguous embedding types, credentials, mutable aliases, old accounting
evidence and target conflicts fail closed before partial writes. Tranche 3E is
qualified for transition to 3F under
[`phase-3e-exit-qualification.md`](phase-3e-exit-qualification.md).

### Tranche 3F — SDKs, Console and Lab

Status: in progress. The API/descriptor audit is green against the Phase 3 target
service registry; no generated contract change was required. Go and Rust now
provide shared lifecycle/etag helpers, request-preserving pagination across the
replacement catalogs, schema plan handles, effective-capability views,
reconnectable inference-attempt and long-running-operation cursor models, and
write-only managed credential helpers with current status and deletion lifecycle
operations, plus replacement endpoint/model/capability/price-definition root and
catalog-version lifecycle helpers. The Phase 3 API intentionally exposes
usage claims through bounded pagination and returns operation cursors from owning
RPCs; it does not define a standalone claim-watch or common-operation-watch
service in this tranche. Console now has a capability-gated replacement control
plane overview, write-only create/rotate forms, active/disabled/revoked and
deletion controls, authoritative attempt diagnostics, and a managed schema
validate/plan/review/apply controller. The Rust SDK owns the
opaque schema-plan handle, while Tauri retains it server-side for the reviewed UI
plan and never accepts a generated fingerprint from TypeScript. Draft changes
invalidate the reviewed plan, destructive actions require explicit confirmation,
and apply remains capability gated. Lab has a non-destructive
client-operability/recovery/migration contract matrix. Console now also provides
complete embedding-type creation, metadata, deprecation/reactivation,
retirement/deletion operation, usage-claim inspection, and reconciliation
controls. Tauri fetches the current server resource before every optimistic
mutation, so TypeScript never receives or constructs an etag or structural
fingerprint. Console analyzer management now covers domain-scoped parent
creation, typed immutable index/search pipeline versions, activation,
deprecation/reactivation, retirement, deletion, diagnostics, and usage
references. Tauri fetches the current parent or version before every mutation and
injects the server-derived etag through Rust SDK helpers. Embedding-definition
management now also covers parent/version creation, exact
embedding-type claim identities, dynamic/stable source bindings, managed/query
profile and budget dependencies, parameter values, activation,
deprecation/reactivation, retirement, deletion, diagnostics, and usage references.
Managed inference-profile management now also covers parent/version creation,
server-copied immutable model preprocessing/output contracts, operation and usage
modes, exact route targets and credentials, privacy requirements, embedding-type
claims, budget dependencies, parameter definitions/defaults, activation,
deprecation/reactivation, retirement, deletion, diagnostics, dependencies, and
usage references. Tauri never accepts model fingerprints or profile etags from
TypeScript. Managed inference-budget management now also covers parent/version
creation, operation and workload-mode applicability, request/attempt/concurrency,
batching, token, duration, and integer-micros cost limits, exact price-version
dependencies, active-version selection, diagnostics, and scoped authoritative
usage. Managed credential-grant and authorization-policy management now covers
exact owner/workload scopes, operations, usage modes, actor/on-behalf-of
principals, profile/endpoint/model/capability version selectors, privacy and data
classes, token/request caps, priority, expiration, revocation, and policy
expiration. Restrictive policy creation and current authorization invalidation
require explicit review. Rust derives optimistic preconditions from freshly read
server resources; TypeScript receives neither etags nor opaque authorization
revision tokens. Managed credential lifecycle controls now include metadata-only
reads, write-only create/rotate, active/disabled/revoked transitions, and deletion
that erases retained secret versions. Tauri re-reads current metadata before each
optimistic mutation and TypeScript supplies no etag or authorization-revision
evidence. Go mutation helpers also re-read current metadata and reject
caller-supplied credential preconditions. Console clears secret form state
immediately, zeroes transient byte arrays, and requires explicit review for
status changes and deletion. Replacement inference catalog management now covers
root creation, immutable version creation, active selection, retirement,
dependencies, readiness, and diagnostics across endpoints, models, capabilities,
and price definitions. Go helpers fetch current roots or versions and reject
caller etags. Tauri performs the same fresh reads before Rust derives mandatory
preconditions. Model drafts carry only an exact server contract-source version
and editable provider metadata; Rust installs model kind, embedding-type evidence,
preprocessing/output contracts, and fingerprints. TypeScript receives no etags
or fingerprints, sensitive parameter values are scrubbed, and version, token
limit, and integer-micros values remain decimal strings. Lab now provides
allowlisted non-destructive drivers for `SR-CATALOG-001`,
`SR-CATALOG-RECOVERY-001`, `SR-INFERENCE-MIGRATION-001`, and
`SR-CLIENT-OPERABILITY-001`. The drivers bind exact source revisions, optionally
require clean trees, record command-output digests and completed checks, and fail
closed when forbidden artifact tokens appear. The clean-source reports and
cross-repository exit decision are recorded in
[`phase-3f-exit-qualification.md`](phase-3f-exit-qualification.md) and
[`phase-3-exit-review.md`](phase-3-exit-review.md).

Go and Rust SDKs:

- lifecycle helpers for types, definitions, analyzers and inference resources;
- opaque-etag preconditions;
- paginated list helpers;
- schema validate/plan/apply builders;
- usage-claim and common-operation watchers with reconnectable cursors;
- typed editor/introspection models and effective-capability checks;
- write-only credential create/rotate requests plus server-fenced status and deletion lifecycle helpers;
- replacement endpoint, model, capability, price-definition and catalog-version lifecycle helpers with server-fenced mutations.

Console:

- compatibility-pinned catalog, analyzer, schema-plan and inference management models/controllers;
- capability-gated mutations;
- dependency, usage, diagnostics and operation rendering;
- secret forms that clear the submitted secret immediately and never receive a stored secret value;
- thin Tauri adapters over Rust SDK mappings.

Mycel Lab:

- non-destructive contract fixtures for catalog lifecycle, claims, schema-plan conflicts, analyzer/profile versioning, sanitized attempts and operation resumption;
- exact repository/image provenance;
- destructive unavailable-partition and multi-node retirement scenarios remain approval-bound and are not run without `--confirm-destructive`.

## Storage and recovery invariants

- Public data revisions remain domain transaction revisions, never Raft indexes.
- The global catalog authority and each partition authority use deterministic apply with no provider or cross-authority calls.
- Every directly type-bound partition root stores the global claim ID and immutable type fingerprint.
- A local `ABANDONED` tombstone is durable before releasing a failed/orphaned reservation; a local `DELETED` tombstone is durable after all dependents are removed and before releasing a bound claim.
- Failed claim release leaks conservatively and blocks retirement/deletion.
- Snapshots preserve resource versions, active pointers, lifecycle state, claims, reconciliation state, tombstones, etags, idempotency results, operations, dependency indexes, authorization revisions, budgets and attempts at one complete committed watermark.
- Unknown or corrupt authoritative formats fail closed. Existing semantic/vector formats are not opened as replacement Phase 3 catalogs.
- No migration silently deletes user data or guesses an ambiguous type/model/preprocessing relationship.

## Migration

- Reparse existing GWL using Phase 2 stable entity/field identities.
- Inventory existing semantic generation rules, inference packages/endpoints/models/capabilities, profiles, credentials, grants, policies, budget state, attempt evidence and semantic indexes.
- Create deterministic version-one target resources only for unambiguous mappings and preserve reusable sanitized evidence.
- Create deterministic migration claims for every identified claim-owning root; keep type retirement/deletion disabled until reconciliation completes.
- Ambiguous roots, multi-type bindings, permissive-field dependencies and output-type/model/preprocessing relationships become explicit operator blockers.
- Existing semantic search and maintenance remain on the transitional stack until later replacement execution/storage phases are ready.

## Executable acceptance

### API and bindings

```sh
make -C mycel-api format
make -C mycel-api test
MYCEL_API_ROOT=../mycel-api ./mycel/scripts/generate-proto.sh
MYCEL_API_ROOT=../mycel-api ./mycel-go-sdk/scripts/generate-proto.sh
make -C mycel-rust-sdk generate
```

### Daemon focused suites

```sh
cd mycel
GOWORK=off go test ./internal/catalog/... ./internal/embedding/... ./internal/schema/... ./internal/search/lexical/analyzer/... ./internal/inference/... ./internal/daemon/api/admin ./internal/clustering/consensus
GOWORK=off make test
git diff --check
```

Required coverage includes:

- structural type immutability, metadata-only update and incompatible equal-dimension `SpaceID` rejection;
- seed migration idempotency/conflict reporting;
- claim/deprecation ordering, lost binding acknowledgement, delayed create after `ABANDONED`, orphan reconciliation, unavailable-partition retirement blocking, release failure and permanent tombstones;
- root-claim aggregation without per-set claims;
- definition/analyzer/profile lifecycle and usage fences;
- explicit model/preprocessing/output-contract compatibility and deterministic route priority;
- endpoint/credential rotation and current revocation;
- atomic attempt admission plus budget reservation, duplicate suppression, provider-start fencing and ambiguous outcomes;
- redacted attempt evidence;
- schema default selectivity, explicit rename preservation, no inferred delete-plus-add rename, dynamic-field promotion, ambiguity diagnostics and stale plan rejection;
- replay, restart and snapshot/restore for every authoritative Phase 3 state family;
- generated Go/Rust pagination, lifecycle, etag and operation cursor tests;
- Console capability/secret/schema-plan tests;
- Lab non-destructive Phase 3 contract evidence.

### Cross-repository

Run each repository's documented non-destructive test target after generated alignment. Serial `GOWORK=off make test` remains authoritative for Mycel. Do not run destructive Compose/k3d qualification without separate explicit approval, immutable image digests, dedicated artifact roots and cleanup intent.

## Exit criteria

- all Phase 3 target services are registered and usable through daemon, both SDKs and compatibility-pinned Console;
- embedding types and claims are owned by exactly one recoverable global authority;
- definitions, analyzers and schema application are authoritative in the owning partition and use exact immutable dependency fingerprints;
- stale plans and unsafe retire/delete operations fail explicitly;
- `internal/inference` is the sole managed provider control plane with write-only secrets, revisioned authorization, deterministic routing and atomic budget/attempt admission;
- built-in types/analyzers and unambiguous legacy resources migrate idempotently through normal paths;
- existing semantic search/maintenance remain functional;
- non-destructive validation is green and Phase 3 exit evidence is recorded before Phase 4 begins.
