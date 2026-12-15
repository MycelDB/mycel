# Phase 10 Search Profiles, graph-assisted retrieval and hybrid fusion exit review

Status: Approved; Phase 10 implementation complete

Branch: `refactor_retrieval_phase10`

Authority: [Phase 10 implementation plan](phase-10-search-profiles-hybrid-retrieval-implementation-plan.md),
[Phase 9 exit review](phase-9-exit-review.md), Technical Design Baseline 2.1,
and ADR-SR-012/013.

## Decision

Phases 10A–10H are implemented and qualified. MycelDB now exposes immutable
Search Profile roots and versions, revision/fingerprint-bound validation and
explicit lifecycle operations, exact lexical/vector composed retrieval,
graph-assisted projection, generic weighted reciprocal-rank fusion, GQL profile
search, shared execution and Explain, SDK helpers, and capability-gated Console
operations.

Phase 10 is approved. This decision does not authorize managed-inference
replacement, obsolete API/format removal, HNSW, Vamana, IVF-Flat or IVF-PQ
production advancement, destructive Compose/k3d qualification, or Phase 13
production-performance claims.

## Delivered

- additive `AdminSearchProfileService`, profile/composed retrieval, typed
  parameters/vectors, limits, capabilities, evidence and structured errors;
- authoritative domain-catalog profile mutations with
  `search.profile.catalog.change.v1`, stable identities, etags, idempotency,
  immutable versions, tombstones and restart-safe transaction recovery;
- exact dependency, graph-label, index, inference-route, budget and security
  pinning in structural fingerprints and sorted dependency identities;
- bounded daemon-local validation plans bound to revision, etag, version,
  fingerprint, dependency set, digest and expiry;
- explicit activation/reactivation/deprecation/retirement/deletion semantics,
  predecessor deprecation and fail-closed usage/reference fences;
- transport-neutral profile planning for query embedding, lexical/vector access,
  graph roles, projection, deduplication, weighted RRF and Top-K;
- generic named-path weighted RRF with normalized weights, default `k=60`,
  absent-path zero contribution, deterministic ties and per-path deduplication;
- graph constraints, discovery, expansion and refinement with bounded traversal,
  pinned labels, mandatory filtering and no source-score inheritance;
- shared `executeResolvedProfile` execution for profile RPC, composed retrieval
  and GQL profile search under one snapshot, principal and auth session;
- exact-only production vector execution: `AUTO` resolves exact and
  `APPROXIMATE` profile/composed definitions are rejected;
- required-path fail-closed behavior and optional degradation only with both
  path authorization and partial-result policy authorization;
- daemon-local profile continuations bound to profile/version/fingerprint,
  snapshot, principal, auth session and security, with current-security recheck
  and no candidate/provider rerun;
- bounded, redacted, side-effect-free Explain with no graph-data, index, vector,
  provider, mutation or budget execution;
- GQL `SEARCH ... USING PROFILE ... [VERSION ...] PARAMETERS {...} AS ...`,
  value-free cache identity and profile/composed/GQL plan equivalence;
- Go and Rust builders, pagers, GQL helpers, list helpers and lifecycle wrappers;
- Console profile execution/continuation/Explain, path/graph/fusion evidence,
  immutable version/dependency display, validation review and explicit lifecycle
  confirmations;
- non-destructive Mycel Lab Phase 10 contracts, source scenarios, deterministic
  reference-fixture coverage and redaction evidence.

## Permanent contracts

- `mycel-api/docs/semantic-refactoring/phase-10-api-gap-audit.md`
- `mycel-api/docs/semantic-refactoring/phase-10-buf-breaking-report.md`
- `mycel-lab/tests/reliability/contracts/semantic-refactoring-phase-10-search-profiles-v1.json`
- planner identity `qrx12`
- GQL retrieval extension `search-v1`
- resource policy `query-resource-v1`
- production vector family `FLAT_EXACT`

## Qualification

The qualification set included:

- API formatting, tests, semantic contract checks and Buf breaking review against
  `refactor_retrieval_phase9`;
- repeated serial `GOWORK=off make test` in `mycel`, including generated contract,
  daemon-only, public-surface and `go test -p 1 ./...` checks;
- focused race tests across profile, hybrid, query-engine and daemon-client
  packages;
- lexical, vector and graph-assisted profile/composed/GQL execution and physical
  plan-equivalence tests;
- profile catalog history/restart recovery, stale validation, dependency change,
  idempotency, lifecycle, continuation, authorization-change, degradation,
  exactness and cache-identity tests;
- Linux and Darwin daemon builds, architecture checks and reference fixtures;
- Go SDK full and race tests;
- Rust SDK workspace tests, formatting and `make ci`;
- Console full Jest suite (103 suites, 575 tests), production TypeScript/Vite
  build, Tauri Rust tests (84 tests), compatibility validation and diff checks;
- complete Mycel Lab tests and clean-source Phase 10 `run-all --require-clean`.

The qualified synchronized implementation heads were:

| Repository | Revision |
| --- | --- |
| `mycel-api` | `28b3745de044af1cfc69c84f4a91ee0a14b899dc` |
| `mycel` | `2b24f1b72c4cfad70c3be9fc5f47ec5c30ed37ef` |
| `mycel-go-sdk` | `daad5f2ef93f0c26dfbc106f1056d14e7124c285` |
| `mycel-rust-sdk` | `6f5b13a200a543fa4497e3f95a474a5c60a5f068` |
| `mycel-console` | `cbd9c37178ba7c5c19891f3b7c945898bbaf0ea7` |
| `mycel-lab` | `b6bc2523413a079a4553242dfdf6b91c5770b1e8` |

Every clean-source report recorded `status=passed`, `sourceStable=true`,
`redactionPassed=true` and `requireClean=true`:

| Scenario | Artifact directory below `mycel-lab/artifacts/phase10-contract/` | Report SHA-256 |
| --- | --- | --- |
| `SR-PROFILE-CATALOG-001` | `sr-profile-catalog-001-20261215-003832.204090000` | `b68b9e033c60963b25698c7d79ad38b6079841590170b43f52a594f86949477c` |
| `SR-PROFILE-CLIENTS-001` | `sr-profile-clients-001-20261215-003838.018658000` | `1af56e0564d2c95f706b1ed6dfd98f1c3d7300a73322199bdd068bfefb85a194` |
| `SR-PROFILE-EXECUTION-001` | `sr-profile-execution-001-20261215-003841.137017000` | `f085dafbefa7ee92ec6d74e888334073175273ccf5fd287358029c178be9fdfc` |
| `SR-PROFILE-QUALIFICATION-001` | `sr-profile-qualification-001-20261215-003846.215881000` | `a8f9d506a009198a506858cf5cfcd779394ee412b4a336b271d6a4f0d9b9fba8` |
| `SR-PROFILE-RESILIENCE-001` | `sr-profile-resilience-001-20261215-003847.285812000` | `47d4905915159551b4f1a5f7e014e271c37aafc857d7d4c1e27f1dd2991fa5d6` |

These reports are source-contract and development correctness evidence, not
production scale or latency evidence.

## Security and failure review

- query text, raw vectors, provider data, credentials and unrestricted values do
  not enter fingerprints, cursors, evidence, cache identities, diagnostics,
  logs or durable Console state;
- profile/composed read-write execution rejects before resolution, retrieval,
  graph, provider, budget or mutation work;
- one execution retains one data revision and current security context across
  every retrieval and graph path;
- authorization changes fail before publication and continuation security is
  rechecked without rerunning profile resolution, candidate work or providers;
- graph constraints are mandatory; discovery may add candidates; expansion,
  refinement and traversal projection do not inherit source scores;
- projection and per-path deduplication precede fusion and semantic duplicates
  retain the maximum score;
- optional degradation is restricted to classified degradable failures and
  requires both immutable path authorization and partial-result authorization;
- profile/composed caller limits only lower immutable ceilings and zero never
  means unbounded;
- Explain remains bounded, redacted and side-effect free.

## Accepted unrelated validation exceptions

- Windows `myceld` compilation remains blocked by the pre-existing Unix-only
  `unix.Statfs_t`/`unix.Statfs` references in cluster restore code;
- full daemon `go vet` retains the previously recorded `stopServer` context-leak
  warning and unrelated findings;
- Rust `cargo clippy --workspace --all-targets -- -D warnings` remains blocked by
  the existing `crates/mycel/build.rs` `unnecessary_map_or` finding;
- Console's separate Sonar gate retains the previously recorded duplication and
  `String.localeCompare` findings;
- one historical non-serial daemon test run experienced existing Raft timing
  failures; authoritative serial testing passes.

No exception applies to profile authority, immutable dependencies, exactness,
graph semantics, fusion, authorization, continuation binding, redaction or
explicit Console lifecycle review.

## Boundaries retained

Flat/exact remains the only production-vetted vector family and `AUTO` resolves
to exact. HNSW, Vamana, IVF-Flat and IVF-PQ remain closed pending a new
architecture review. Managed-inference replacement, obsolete API/format removal,
destructive Compose/k3d qualification and Phase 13 performance claims remain
deferred. Every Phase 8–9 snapshot, authorization, security, exactness,
continuation, cutover, recovery, cache and fail-closed invariant remains
authoritative.

## Exit decision

Phase 10 is approved and complete. Any subsequent phase requires its own
coordinated additive branch, implementation plan, qualification evidence and
exit decision. Published history remains additive and must not be rebased or
rewritten.
