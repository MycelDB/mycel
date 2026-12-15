# Phase 9 shared retrieval planning and execution exit review

Status: Approved; Phase 9 implementation complete

Branch: `refactor_retrieval_phase9`

Authority: [Phase 9 implementation plan](phase-9-shared-retrieval-planning-execution-implementation-plan.md),
[Phase 8 exit review](phase-8-exit-review.md), Technical Design Baseline 2.1,
and ADR-SR-012/013.

## Decision

Phases 9A–9I are implemented and qualified. Graph, lexical, and exact-vector
retrieval now share transport-neutral planning, physical selection, bounded
execution, typed diagnostics, resource accounting, and cursor ownership. Direct
Mycel GQL supports one lexical or vector `SEARCH` path with typed query, vector,
and `TOP` parameters and structural immutable index references.

Phase 9 is approved. This decision does not authorize Search Profiles,
graph-assisted retrieval, replacement hybrid fusion, managed-inference
replacement, obsolete API/format removal, a new ANN production family, or a
Phase 13 production-performance claim.

## Delivered

- typed query parameters, canonical Float32 vector bytes, caller-lowered
  resource limits, typed score/rank/evidence values, and compatibility
  diagnostics;
- direct lexical and vector GQL `SEARCH`, one path per statement, structural
  index/version references, typed projections, and stable removed-symbol
  handling for `SEMANTIC_SIMILAR`;
- read-write retrieval execution rejection before retrieval, provider, budget,
  or mutation work, while Explain reports the read-only precondition;
- consumer-owned query-engine retrieval ports and daemon adapters for native
  exact lexical, exact vector, typed-vector, and managed text-to-vector paths;
- one execution-wide tracker for retrieval paths, expansions, postings/index
  entries, candidates, vectors, graph work, rows, retained memory, workers,
  depth, and deadlines;
- lexical runtime budget propagation and resource-specific fail-closed errors;
- active-ready immutable version resolution before executable planning, with
  structural and security-population identities included in plans and cache
  keys;
- bounded daemon-local retained-byte-aware plan-template LRU with scalar literal
  auto-parameterization and no query/vector/provider value retention;
- retrieval continuations bound to plan, snapshot, principal, auth session,
  read view, and bounded retained state, without provider reinvocation;
- Go SDK, Rust SDK, and Console typed parameters, vectors, limits, Explain,
  score/rank/evidence, and structured failure support;
- non-destructive Mycel Lab Phase 9 source contracts and clean-source
  qualification.

## Permanent contracts

- `mycel-api/docs/semantic-refactoring/phase-9-api-gap-audit.md`
- `mycel-api/docs/semantic-refactoring/phase-9-buf-breaking-report.md`
- `mycel-lab/tests/reliability/contracts/semantic-refactoring-phase-9-shared-retrieval-v1.json`
- planner identity `qrx12`
- GQL retrieval extension `search-v1`
- resource policy `query-resource-v1`

## Qualification

The qualification set included:

- serial `GOWORK=off make test` in `mycel`, including generated contract checks,
  daemon-only checks, public-surface checks, and `go test -p 1 ./...`;
- Mycel docs checks and diff checks;
- focused race tests for the plan cache, retrieval cursor state, resource
  budgets, version resolution, and daemon adapter paths;
- Linux amd64/arm64 cross-builds for the touched query, daemon adapter, and
  lexical runtime packages;
- Go SDK `make test` and reproducible generated bindings;
- Rust SDK workspace tests and formatting checks;
- Console full Jest suite, production TypeScript/Vite build, Tauri Rust tests,
  and compatibility validation;
- complete Mycel Lab tests;
- clean-source Phase 9 Lab `run-all --require-clean` with redaction.

The qualified synchronized heads were:

| Repository | Revision |
| --- | --- |
| `mycel-api` | `e53f2c360a759740413cacc99ad4af2280a8ba78` |
| `mycel` | `eb5dbea947b7906dccde590b05eb884173e3f902` |
| `mycel-go-sdk` | `4f84ec289b45c18b242070c778f8c9be8dfd0e16` |
| `mycel-rust-sdk` | `ade65cf2a81bf754d8a871e2842b5af0e6ba5934` |
| `mycel-console` | `3a87528d8136ff63c3903f29612acc484c9fb8e9` |
| `mycel-lab` | `4862612810a14cad05dad4aee7aedb6231aba810` |

Every clean-source report recorded `status=passed`, `sourceStable=true`, and
`redactionPassed=true`:

| Scenario | Artifact directory below `mycel-lab/artifacts/phase9-contract/` | Report SHA-256 |
| --- | --- | --- |
| `SR-GQL-SEARCH-001` | `sr-gql-search-001-20261214-220029.476247000` | `63d8603d8585c4b32521757eb7da5f7329ba48a2b4e27c13f6495ad2f3714b2f` |
| `SR-QUERY-CLIENTS-001` | `sr-query-clients-001-20261214-220032.258797000` | `2d1a95beb704a7bce32efbb637a10a8d4939a425a528479e33e0ce98198c3cef` |
| `SR-SHARED-QUERY-CORE-001` | `sr-shared-query-core-001-20261214-220035.057793000` | `03d9dee7775286c6286c0421b2319b23e726832b87c68859a8f43c0929452248` |
| `SR-SHARED-RETRIEVAL-QUALIFICATION-001` | `sr-shared-retrieval-qualification-001-20261214-220037.886137000` | `1667427ca26690f73b46587dbd4d9db0393460e94eac98dfbd24066d467f5948` |

These reports are source-contract and development evidence, not production
scale or latency evidence.

## Security and failure review

- query text, raw vectors, credentials, provider output, and unrestricted
  statistics are absent from diagnostics, cache keys, cursors, and evidence;
- current authorization/security and active-ready lifecycle checks remain
  authoritative before unsafe work and publication;
- incompatible candidate contexts, versions, security populations, snapshots,
  auth sessions, read views, or expired retained states fail closed;
- caller limits can only lower effective ceilings and explicit zero never means
  unbounded;
- cancellation releases execution reservations and newly created retained
  continuation state;
- natural-language pagination rechecks security and does not invoke the provider
  again;
- exact lexical and Flat vector results retain stable rank/entity ordering and
  exhaustive-equivalent semantics.

## Accepted unrelated validation exceptions

- Windows `myceld` compilation remains blocked by the pre-existing Unix-only
  `unix.Statfs_t`/`unix.Statfs` references in cluster restore code;
- full daemon `go vet` retains the previously recorded `stopServer` context-leak
  warning and unrelated warnings;
- Rust `cargo clippy --workspace --all-targets -- -D warnings` remains blocked by
  the existing `crates/mycel/build.rs` `unnecessary_map_or` finding;
- Console's separate Sonar gate retains the previously recorded duplication and
  `String.localeCompare` findings;
- one non-serial exploratory `go test ./internal/...` run experienced existing
  Raft timing failures; the authoritative serial `GOWORK=off make test` passed.

No exception applies to Phase 9 query typing, exactness, authorization,
resource accounting, plan caching, continuation binding, provider reuse, or
redaction.

## Boundaries retained

Flat/exact remains the only production-vetted vector family and `AUTO` resolves
to exact. Phase 9 does not add Search Profiles, graph assistance, replacement
hybrid fusion, managed-inference replacement, destructive qualification, or
obsolete API/format removal. Every Phase 8 snapshot, authorization, security,
exactness, cutover, recovery, and fail-closed invariant remains authoritative.

## Exit decision

Phase 9 is approved and complete. Any subsequent phase requires its own
coordinated additive branch, implementation plan, qualification evidence, and
exit decision. ANN production work remains closed pending a new architecture
review.
