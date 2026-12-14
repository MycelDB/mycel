# Phase 9 shared retrieval planning and execution implementation plan

Status: Implementation in progress — Phase 9A–9H implemented; qualification and exit review pending

Branch: `refactor_retrieval_phase9`

Authority: Technical Design Baseline 2.1, ADR-SR-012,
[the semantic retrieval/storage refactoring roadmap](../semantic-retrieval-storage-refactoring-plan.md),
and [the approved Phase 8 exit review](phase-8-exit-review.md).

## Objective

Move graph, lexical, and vector retrieval into one transport-neutral logical
planner, physical planner, bounded executor, cursor owner, and Explain path.
Daemon adapters retain only authentication, transaction/domain resolution,
routing, protobuf mapping, and status mapping.

Phase 9 adds direct Mycel GQL `SEARCH` for one lexical or vector path. It does
not add Search Profiles, composed/hybrid fusion, graph-assisted refinement,
managed-inference replacement, obsolete-format removal, or a new ANN serving
family.

## Non-negotiable invariants

- Domain transactions and system Raft metadata remain authoritative.
- One request binds one data snapshot, immutable resource versions, current
  authorization/security context, and one fully resolved physical plan.
- Retrieval-bearing operations are rejected in every read-write transaction,
  including an empty overlay, before index/provider/budget/mutation work.
- Pure graph read-write scans, filters, traversal, aggregation, pagination and
  mutations retain bounded overlay visibility.
- Retrieval query text and vectors are typed parameters. Index and optional
  immutable version IDs are structural literals.
- Exact requests remain exhaustive-equivalent. `AUTO` remains exact while no ANN
  family is production-qualified.
- `SNAPSHOT_COMPLETE` never degrades to `INDEX_ONLY`; current security always
  overrides historical data.
- Page size and `FETCH FIRST` bound output, not discovery work. `TOP` bounds
  retrieval candidates. Zero never means an unbounded resource.
- One execution-wide tracker charges actual work once across every operator.
- Explain is side-effect-free and performs no graph data, physical-index,
  vector, or provider reads, mutation, or budget reservation. Immutable catalog
  metadata may be resolved to pin an omitted active version.
- Cache hits never prove authorization, lifecycle, readiness, snapshot, read
  view, provider permission, or budget availability.
- Tokens contain no query text, raw vector, credential, provider output, or
  unrestricted statistics and never prove continuing authorization.
- Generated protobuf, SDK, Tauri schema, and ANTLR output are never hand-edited.

## Delivery order

1. `mycel-api`
2. `mycel`
3. `mycel-go-sdk`
4. `mycel-rust-sdk`
5. `mycel-console`
6. `mycel-lab`

Published branches advance only through additive commits.

## Phase 9A — Public contract and generated bindings

Status: API contract landed; dependent bindings regenerated

### Contract

`mycel-api/api/proto/mycel/client/v1/query.proto` now:

- replaces GQL `map<string, google.protobuf.Value>` with
  `map<string, QueryParameterValue>`;
- reuses exact `TypedQueryVector` for typed Float32 vector parameters;
- adds caller-lowered `QueryResourceLimits` to execute/explain/script requests;
- adds typed score, rank, and authorization-safe evidence `QueryValue` branches;
- adds resource-limit/precondition/cache/version diagnostics;
- removes `SemanticSearchExpr` and reserves field 11/name `semantic`.

The explicitly approved Buf findings are archived in
`mycel-api/docs/semantic-refactoring/phase-9-buf-breaking-report.md`.

### Generated paths

- `mycel/internal/gen/`
- `mycel-go-sdk/gen/go/`
- `mycel-rust-sdk/crates/mycel/gen/rust/`
- `mycel-rust-sdk/third_party/mycel-api`

### Acceptance

- API `make test` passes;
- Buf reports only the archived intentional breaks;
- regeneration is reproducible and no generated file is edited manually.

## Phase 9B — Typed parameters, limits, diagnostics, and removed-symbol fence

### Daemon paths

- `internal/daemon/api/client/query_service.go`
- `internal/daemon/api/client/helpers.go`
- `internal/daemon/api/structured/`
- `internal/query/logical/`
- `internal/query/binding/`
- `internal/query/execution/budget.go`
- `internal/query/engine/`

### Work

- Decode scalar/structured values recursively and validate typed Float32 vector
  bytes, finite components, dimensions, normalization, and embedding-type
  identity without converting through JSON numbers.
- Enforce 1,000/10,000 parameter count and 8/32 MiB total parameter defaults/
  ceilings plus 64/256 KiB individual retrieval query-text limits.
- Resolve caller limits as the strictest hard/policy/plan/transaction/caller
  value and expose typed effective/usage evidence.
- Add retrieval paths, term expansions, postings/index entries, candidates,
  vectors, graph starts/nodes/edges/adjacency, intermediate/output rows, retained
  memory, workers, depth, and deadline to the execution-wide tracker.
- Map every limit to the stable Phase 9 error reason; deadline uses
  `DEADLINE_EXCEEDED`.
- Remove generated/adapter dependencies on `SemanticSearchExpr`; reject the
  removed GQL symbol as `GQL_SYMBOL_REMOVED` without textual fallback.
- Advance compatibility values only when the functional GQL path is enabled.

### Acceptance

- every default, hard ceiling, strictest-limit composition and zero-value rule;
- cancellation releases retained memory and worker permits;
- no parameter/query/vector value appears in diagnostics, tokens, cache keys or
  logs;
- existing pure-graph API behavior remains compatible apart from the approved
  typed-parameter source break.

## Phase 9C — Neutral retrieval logical model and typed candidate contexts

### Paths

- `internal/query/logical/model.go`
- `internal/query/logical/retrieval.go`
- `internal/retrieval/model/`
- `internal/retrieval/service/`
- `internal/search/lexical/runtime/`

### Work

- Add lexical/vector direct search specs with natural-language or typed-vector
  input, immutable index/version/type/profile bindings, graph scope,
  freshness/coverage/accuracy/partial policy, projection, limit and budgets.
- Add retrieval projection values for score, rank, and evidence.
- Add typed candidate contexts binding identity domain, data snapshot,
  principal, authorization revision, and security-population identity.
- Candidate intersect/union rejects incompatible contexts unless an explicit
  reauthorization step produces a new compatible set.
- Preserve canonical Float32 bytes and public Float64 score authority.

### Acceptance

- candidate context mismatch matrix;
- lexical/vector spec validation and immutable identity pinning;
- no daemon/generated imports from query core;
- structured retrieval and GQL can produce comparable logical plans.

## Phase 9D — Physical operators and rule planner

### Paths

- `internal/query/physical/model.go`
- `internal/query/physical/planner.go`
- `internal/query/physical/explain.go`
- `internal/query/engine/ports.go`
- `internal/query/engine/`

### Work

Add graph scan/traverse, lexical term/dictionary/posting/phrase/score/delta,
vector resolve/exact/delta/rerank, candidate intersect/union, entity aggregation,
and Top-K nodes to one immutable plan. Add rule-based graph-first,
lexical-first, vector-first, exact selection, and query-embedding reuse.

Planning uses immutable facts and estimates only. It performs no data/provider
access. Provider invocation/reuse cost is represented without claiming
cost-based optimization.

### Acceptance

- logical/physical goldens;
- graph-first versus retrieval-first exact equivalence;
- direct typed retrieval versus GQL physical-plan equivalence;
- actual Explain plan and execution preconditions, with zero access-port calls.

## Phase 9E — Mycel GQL SEARCH

### Paths

- `internal/query/gql/antlr/MycelGQL.g4`
- `internal/query/gql/ast/`
- `internal/query/gql/analysis/`
- `internal/query/gql/planning/`
- `internal/query/gql/compile.go`
- `internal/query/binding/`

ANTLR output is regenerated locally but not committed.

### Grammar

```text
MATCH ...
SEARCH <alias> USING LEXICAL|VECTOR INDEX '<id>'
  [VERSION '<version-id>']
  QUERY TEXT|VECTOR $parameter
  [TOP $parameter]
  AS <hit>
[WHERE ...]
RETURN ..., SCORE(<hit>), RANK(<hit>), EVIDENCE(<hit>)
```

### Work

- one direct search clause per read statement;
- lexical permits `QUERY TEXT`; vector permits `QUERY TEXT` or typed `VECTOR`;
- query and `TOP` inputs must be parameters;
- resource references are structural literals;
- omitted version resolves and pins the active immutable version before cache
  lookup;
- score/rank/evidence functions require the search alias;
- default ordering is relevance then stable identity;
- `TOP` and `FETCH FIRST` remain independent;
- SEARCH is illegal in mutations and non-executable in read-write transactions;
- `TEXT_CONTAINS` remains non-ranked;
- `SEMANTIC_SIMILAR` parses only to a stable removed-symbol error, never a plan.

### Acceptance

- grammar/AST/analysis/planning goldens for lexical, vector text, typed vector,
  active/explicit versions, projections, default/explicit ordering and failures;
- retrieval-bearing mutations stage no mutation;
- pure planning in read-write mode reports the read-only precondition;
- no Search Profile syntax is made executable before Phase 10.

## Phase 9F — Shared execution owner and adapters

### Paths

- `internal/query/execution/`
- `internal/query/engine/`
- `internal/daemon/api/client/query_service.go`
- `internal/daemon/api/client/retrieval_service.go`
- `internal/daemon/api/client/search_service.go`
- `internal/retrieval/service/`

### Work

- Execute graph, lexical and vector operators through one engine/tracker.
- Map typed `RetrievalService` requests to the same neutral logical plan used by
  direct GQL.
- Keep legacy lexical translation on the same native owner.
- Do not move hybrid fusion; Phase 10 owns hybrid/profile translation.
- Generate Explain Analyze counters from actual tracker usage.
- Recheck current authorization, security population, lifecycle and readiness
  immediately before unsafe work and publication.

### Acceptance

- typed lexical/vector and direct GQL equivalence;
- authorization/revocation/erasure races;
- exact scores, stable ties, pagination and snapshot expiry;
- base/delta/fallback coverage evidence retained;
- adapters contain no search algorithm.

## Phase 9G — Plan-template cache and unified cursors

### Paths

- new `internal/query/cache/`
- `internal/query/engine/`
- `internal/query/engine/cursor.go`
- `internal/retrieval/service/continuation.go`

### Work

- daemon-local retained-byte-aware LRU: 4,096 entries/64 MiB defaults,
  65,536/512 MiB hard ceilings, fifteen-minute idle expiry;
- key normalized AST/structured digest, grammar/planner versions, parameter type
  signature and vector type identity, structural fingerprint, domain/schema,
  resolved immutable versions, access mode, security-population structural
  version, and feature/resource-policy version;
- exclude values, query/vector bytes, principal, authorization/data revision,
  snapshots, credentials, provider output and local readiness/generation;
- no negative caching;
- rebind/revalidate all request-scoped authority and readiness on every hit;
- cursors bind the fully resolved plan, request, snapshot, catalog/resource
  versions, order, principal, authorization revision, security population, read
  view and continuation state;
- natural-language retained state is bounded and never reinvokes the provider.

### Acceptance

- hit/miss equivalence, structural/value keying and scalar literal
  auto-parameterization;
- active-version, schema, policy, security-population and planner-version misses;
- byte/entry LRU and idle expiry;
- no sensitive retention;
- cursor mismatch/expiry matrix and no provider reinvocation.

## Phase 9H — SDKs and Console

### SDK paths

- `mycel-go-sdk/`
- `mycel-rust-sdk/crates/mycel-sdk/`

Add typed scalar/text/vector parameter builders, direct lexical/vector SEARCH
helpers, score/rank/evidence decoding, caller-lowered limits, opaque cursor reuse,
and stable resource-exhaustion inspection.

### Console paths

- `mycel-console/src-tauri/src/commands/client_query.rs`
- `mycel-console/src/types/clientQuery.ts`
- `mycel-console/src/features/spaces/`
- compatibility validation and feature registry paths

Add typed query parameters without persisting text/vector values, direct SEARCH
execution, Explain, limits/evidence rendering and fail-closed compatibility
gating. Follow `docs/guidelines/react_coding_guidelines.md` before UI changes.

### Acceptance

- Go/Rust builder and decoding tests;
- Console unit tests, production build, Tauri tests and compatibility validation;
- no query text/vector persistence or diagnostic disclosure.

## Phase 9I — Lab qualification and exit

### Paths

- `mycel-lab/internal/reliability/phase9/`
- `mycel-lab/internal/reliability/spec/`
- `mycel-lab/tests/reliability/contracts/semantic-refactoring-phase-9-*.json`

### Scenarios

- grammar and typed parameters through both SDKs;
- direct lexical/vector exact equivalence;
- read-write rejection and pure-graph overlay retention;
- every resource default/hard ceiling and cancellation cleanup;
- cursor mismatch/expiry and natural-language no-reinvoke;
- cache invalidation and redaction;
- removal of `SEMANTIC_SIMILAR`;
- restart and three-node read/leader-change behavior.

### Exit gate

- synchronized clean heads across all six repositories;
- serial `GOWORK=off make test`;
- focused and broad race qualification;
- vet-aware, docs, workflow and cross-platform checks;
- API/SDK/Rust/Console complete validation;
- clean-source Phase 9 Lab reports with bounded redacted artifacts;
- formal Phase 9 exit review explicitly approving or rejecting Phase 10 entry.

## Initial source checkpoint

Phase 9 starts from the approved Phase 8 heads:

| Repository | Revision |
| --- | --- |
| `mycel-api` | `dc2af3d6283be34d9e8695c27cc61e033cc11efc` |
| `mycel` | `efe371bc20733ece38f0cd2c87c3308cad6a5020` |
| `mycel-go-sdk` | `a79661a41ee7e202dde7e4f939d122d644ba636e` |
| `mycel-rust-sdk` | `fd8ea8b2f44709fc2da46b5c08e15d50224f0b32` |
| `mycel-console` | `49c496519325792d0aedbd77fbe4930fea138ff7` |
| `mycel-lab` | `313ac4ca1695236e5ce28b14790a78619b333f43` |
