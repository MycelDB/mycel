# Phase 10 Search Profiles, graph-assisted retrieval, and hybrid fusion implementation plan

Status: Implementation in progress — coordinated Phase 10 branches created

Branch: `refactor_retrieval_phase10`

Authority: Technical Design Baseline 2.1, ADR-SR-012/013,
[the semantic retrieval/storage refactoring roadmap](../semantic-retrieval-storage-refactoring-plan.md),
[the Phase 9 exit review](phase-9-exit-review.md), and every retained Phase 8
snapshot/security/cutover invariant.

## Objective

Deliver versioned reusable Search Profiles, composed lexical/vector retrieval,
explicit graph constraint/discovery/expansion roles, common authorized result
projection, within-path deduplication, maximum semantic similarity aggregation,
weighted reciprocal-rank fusion, and bounded provenance through the same neutral
planner, executor, resource tracker, cache, cursor and Explain path established
in Phase 9.

Phase 10 does not replace managed inference generation, remove legacy APIs or
formats, qualify a new ANN family, add learning-to-rank/external reranking, or
make production performance claims.

## Non-negotiable invariants

- Domain catalog mutations remain authoritative graph-domain transactions;
  physical index work stays replica-local and outside deterministic Raft apply.
- Every profile execution pins one immutable profile version, one data snapshot,
  exact immutable dependency versions and current authorization/security state.
- Profile activation rejects stale validation evidence, unresolved dependencies,
  incompatible embedding spaces/model/preprocessing contracts, non-active index
  versions, unsafe security populations and invalid lifecycle transitions.
- Read-write profile, composed/hybrid, graph-assisted and typed-vector retrieval
  rejects before retrieval, graph, provider, budget or mutation work.
- `EXACT` never performs ANN traversal. Flat/exact remains the only
  production-vetted vector family and `AUTO` resolves to exact.
- `SNAPSHOT_COMPLETE` never degrades to `INDEX_ONLY`; authorization, revocation,
  erasure and current security invalidation precede unsafe work or publication.
- All paths in one execution share one snapshot and compatible candidate-set
  context. Candidate sets with different principal, authorization revision,
  security population, snapshot or identity domain never combine implicitly.
- Graph constraints are mandatory. Discovery may add candidates. Expansion and
  projection never inherit container/source score automatically.
- Projection maps heterogeneous path results to one authorized logical entity
  identity before fusion. Evidence that cannot be safely projected is omitted or
  causes the required path to fail closed.
- Within-path duplicates collapse deterministically. Multiple semantic
  representations use maximum similarity initially; correlated evidence is not
  counted as independent paths.
- Weighted RRF is `sum(weight_i / (k + rank_i))`, rank starts at one, absent
  paths contribute zero, and stable result identity breaks final ties. Default
  `k` is 60. Raw lexical/vector scores are never directly summed.
- Path truncation, degradation, fallback, coverage and achieved accuracy remain
  explicit. Exact refinement does not upgrade approximate discovery to exact.
- Natural-language paths may reuse one query embedding only for identical pinned
  profile/type/preprocessing/parameters/principal/security/budget/input context.
  Typed vectors invoke no provider.
- Profile, plan-cache and continuation state contain no query text, vector bytes,
  credentials, provider bodies or unrestricted statistics.
- One execution-wide tracker charges each path and graph/fusion stage once.
  Profile limits can only lower server/policy/transaction limits; zero is never
  unbounded.
- Explain is bounded and side-effect-free. Immutable catalog metadata resolution
  is allowed; graph data, physical index, vector and provider execution is not.
- Generated protobuf, SDK, Tauri schema and ANTLR output are never hand-edited.

## Delivery order

1. `mycel-api`
2. `mycel`
3. `mycel-go-sdk`
4. `mycel-rust-sdk`
5. `mycel-console`
6. `mycel-lab`

Published branches advance only through additive commits.

## Phase 10A — Public Search Profile and composed retrieval contract

### Paths

- `mycel-api/api/proto/mycel/admin/v1/search_profile.proto`
- `mycel-api/api/proto/mycel/client/v1/retrieval.proto`
- `mycel-api/api/proto/mycel/client/v1/query.proto`
- `mycel-api/api/proto/mycel/common/v1/catalog.proto`
- `mycel-api/api/proto/mycel/common/v1/retrieval.proto`
- `mycel-api/docs/semantic-refactoring/`

### Contract

- add `AdminSearchProfileService` root/version lifecycle, validation-plan,
  activation, usage and operation-safe mutation contracts;
- add typed parameter definitions including immutable typed-vector contracts;
- add immutable lexical/vector path definitions, required/degradable behavior,
  graph roles, projection, weighted RRF, policies and lowered budgets;
- add composed retrieval to `RetrievalSpec` and profile execute/explain RPCs;
- add per-path and fused result evidence without exposing terms, source text,
  vectors, unrestricted counts or credentials;
- add GQL profile structural syntax to the documented extension;
- advance descriptor assertions and archive the Phase 10 API gap/breaking review.

### Gate

- `make format`, `make test`, and agreed Buf breaking review pass;
- no generated bindings are committed in `mycel-api`;
- services are not registered in the daemon until implementations are complete.

## Phase 10B — Authoritative profile catalog

### Paths

- `mycel/internal/search/profile/model/`
- `mycel/internal/search/profile/service/`
- `mycel/internal/schema/model/`
- `mycel/internal/graph/storage/`
- `mycel/internal/daemon/api/admin/`

### Contract

- roots and immutable versions live in the domain catalog transaction;
- stable IDs, etags, idempotency, lifecycle, active pointers and tombstones match
  existing catalog conventions;
- profile version creation resolves exact index, analyzer/ranking, embedding,
  inference-profile, budget-policy and security-population dependencies;
- validation produces bounded revision/fingerprint-bound activation evidence;
- activation revalidates the plan in the committing transaction and atomically
  deprecates the predecessor;
- usage and reverse dependencies fence retirement/deletion.

### Gate

- direct/WAL/Raft apply, replay, checkpoint and snapshot tests;
- stale etag/validation plan, idempotency conflict and lifecycle tests;
- incompatible type/profile/index/security dependency tests;
- split leader and restart-safe catalog tests where applicable.

## Phase 10C — Neutral profile compilation and plan-cache identity

### Paths

- `mycel/internal/query/logical/`
- `mycel/internal/query/binding/`
- `mycel/internal/query/physical/`
- `mycel/internal/query/engine/`
- `mycel/internal/search/profile/compile/`

### Contract

- profile resolution returns a transport-neutral immutable template;
- parameter binding validates required/default/type/vector identity and size;
- profile compilation emits direct retrieval paths, graph stages, projection,
  deduplication, semantic aggregation, fusion and final Top-K operators;
- cache keys include profile/version/structural fingerprint and every resolved
  dependency/version/security-policy identity, but not values;
- active profile pointers resolve before cache lookup;
- GQL, profile RPC and composed typed retrieval compile to equivalent physical
  plans for equivalent requests.

### Gate

- logical/physical goldens and equivalence tests;
- value-independent cache keying and active/dependency invalidation tests;
- read-write Explain precondition and execution rejection tests;
- no query-core import of daemon/generated/profile-service implementation code.

## Phase 10D — Common projection, graph roles and weighted RRF

### Paths

- `mycel/internal/query/execution/`
- `mycel/internal/search/hybrid/`
- `mycel/internal/search/profile/execution/`

### Contract

- arbitrary named paths use generic deterministic weighted RRF;
- absent paths contribute zero; required-path failure fails the execution;
  optional-path degradation requires explicit policy and appears in evidence;
- projection and dedup precede fusion;
- semantic duplicates retain maximum similarity per path;
- graph constraints filter mandatorily; graph discovery adds candidates;
  expansion/refinement is bounded and does not inherit score;
- provenance retains authorized source path, original rank/raw score, projection
  and traversal evidence.

### Gate

- formula, weights, default/invalid `k`, absent paths, truncation and stable ties;
- identity projection, duplicates, semantic max aggregation and correlated-source
  tests;
- mandatory constraint and no-score-inheritance tests;
- execution-wide resource and cancellation cleanup tests.

## Phase 10E — RetrievalService and GQL profile serving

### Paths

- `mycel/internal/daemon/api/client/retrieval_service.go`
- `mycel/internal/daemon/api/client/query_service.go`
- `mycel/internal/query/gql/`
- `mycel/internal/daemon/server/server.go`

### Contract

- register profile RPCs only after complete authorization, routing, execution,
  explain, cursor and status mapping exists;
- add `USING PROFILE ... PARAMETERS {...}` grammar/AST/analysis/normalization;
- resolve and pin active profile versions before preparation/cache lookup;
- retain Phase 9 typed score/rank/evidence and relevance-first ordering;
- translate legacy hybrid `SearchService` requests to transient neutral profiles,
  preserving one authoritative execution path;
- continuation rechecks current security and never reruns provider/candidate work.

### Gate

- daemon end-to-end direct/composed/profile/GQL equivalence;
- provider reuse and typed-vector no-provider tests;
- authorization change, snapshot expiry, profile/dependency change, cursor expiry,
  resource exhaustion and cancellation tests;
- legacy hybrid translation parity tests.

## Phase 10F — SDKs

### Paths

- `mycel-go-sdk/`
- `mycel-rust-sdk/crates/mycel-sdk/`

### Contract

- generated bindings through repository workflows;
- profile lifecycle/version/validation/activation helpers;
- typed parameter and vector builders;
- composed retrieval/profile execute/explain helpers;
- typed fused/path evidence and structured failure inspection;
- examples that keep query text/vector values out of logs and durable state.

### Gate

- full Go and Rust workspace tests;
- generated provenance and compatibility checks;
- live-daemon profile execution fixtures in Lab.

## Phase 10G — Console

### Paths

- `mycel-console/src-tauri/src/commands/`
- `mycel-console/src/features/retrieval/`
- `mycel-console/src/features/intelligence/`
- `mycel-console/src/services/`
- `mycel-console/src/types/`

### Contract

- generic profile root/version editor with validation/activation review;
- immutable dependency/version display and capability gating;
- typed parameter editor and read-only execute/explain default;
- fusion/projection/path/evidence/degradation rendering;
- query text and vectors remain ephemeral and are never logged or persisted;
- read-write retrieval mode remains explicit and non-executable.

### Gate

- Tauri tests, Jest/controller tests, production build and compatibility check;
- Playwright/live-daemon coverage when the existing harness supports it;
- no Console-only authority or validation semantics.

## Phase 10H — Lab qualification and exit

### Paths

- `mycel-lab/internal/reliability/phase10/`
- `mycel-lab/internal/reliability/spec/`
- `mycel-lab/tests/reliability/contracts/semantic-refactoring-phase-10-*.json`

### Scenarios

- lifecycle, validation plan and stale activation;
- typed parameters and vector identity;
- GQL/RPC/profile/composed plan equivalence;
- exact lexical/vector weighted RRF and deterministic evidence;
- mandatory graph constraints, discovery/expansion and projection;
- managed query embedding reuse, typed-vector bypass and provider failures;
- optional-path degradation and required-path fail-closed behavior;
- cursor/security/snapshot/dependency invalidation;
- SDK and Console contract coverage;
- rare-significant-event, exact-identifier, multilingual, temporal, recent-commit
  and cross-topic deterministic fixtures.

### Exit gate

- synchronized clean heads across all six repositories;
- serial `GOWORK=off make test`, docs, race, vet-aware and cross-platform checks;
- complete API/SDK/Rust/Console validation;
- clean-source Phase 10 Lab reports with redacted bounded artifacts;
- formal Phase 10 exit review.

## Initial source checkpoint

Phase 10 starts from the approved Phase 9 heads:

| Repository | Revision |
| --- | --- |
| `mycel-api` | `e53f2c360a759740413cacc99ad4af2280a8ba78` |
| `mycel` | `42fffb9bd116505b71f4e11976bad786709d11c2` |
| `mycel-go-sdk` | `4f84ec289b45c18b242070c778f8c9be8dfd0e16` |
| `mycel-rust-sdk` | `ade65cf2a81bf754d8a871e2842b5af0e6ba5934` |
| `mycel-console` | `3a87528d8136ff63c3903f29612acc484c9fb8e9` |
| `mycel-lab` | `4862612810a14cad05dad4aee7aedb6231aba810` |
