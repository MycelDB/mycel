# Phase 6 approximate vector acceleration implementation plan

Status: Closed and deferred without a production ANN selection — HNSW and Vamana failed quality; IVF-PQ passed 100k and format checks but both augmented-L2 and spherical routing failed candidate-ledger-safe scale feasibility. Flat/exact remains the only production-vetted family, and any renewed ANN qualification requires a new architecture review

Authority: [`docs/design/semantic-refactoring.md`](../../../design/semantic-refactoring.md), Technical Design Baseline 2.1, sections 7, 9, 10, 18, 19, 27, 31 and 32, plus ADR-SR-005/006/007/009/010/011/012

Corrective tranches: [`phase-6h-hnsw-quality-scale-implementation-plan.md`](phase-6h-hnsw-quality-scale-implementation-plan.md), [`phase-6h8-global-navigation-feasibility-plan.md`](phase-6h8-global-navigation-feasibility-plan.md) and the accepted [`phase-6h8b-ann-family-design-review.md`](phase-6h8b-ann-family-design-review.md)

## Outcome and boundaries

Phase 6 implemented replica-local HNSW acceleration and adaptive Flat/HNSW
physical generations without changing authoritative vector data, logical index
identity, exact retrieval semantics or current-security finalization. The
qualification program later evaluated Vamana, IVF-Flat and IVF-PQ, but no ANN
family passed the complete fixed production gates. The production ANN objective
is closed and deferred under
[`phase-6-closure-review.md`](phase-6-closure-review.md).

`APPROXIMATE` and `AUTO` become functional and explicitly evidenced. `EXACT`
continues to score every eligible vector from authoritative little-endian
Float32 bytes and never invokes HNSW graph search or trusts an index-local
score. It may enumerate the checksummed identity section of a serving generation
to preserve exact `INDEX_ONLY` coverage. Every ANN candidate returned publicly
is rescored from authoritative Float32 before thresholding, ordering,
tie-breaking and evidence publication.

This phase does not add lexical retrieval, hybrid fusion, Search Profiles,
replacement GQL `SEARCH`, persistent cross-request query-vector caching,
quantized score authority, integrated filtered ANN or mixed-population ANN.
Those remain later phases. Native lexical replacement begins in Phase 7.

Public sequencing remains `mycel-api` → generated daemon bindings → daemon → Go
SDK → Rust SDK → Console → Mycel Lab. Generated protobuf and ANTLR output is
never hand-edited. Destructive Compose/k3d qualification remains separately
approval-bound.

## Current implementation audit

### Reusable Phase 5 foundations

- `internal/index/model` already models `FLAT` and `HNSW`, immutable permitted
  algorithm policy, stable generation identity and the complete physical
  generation lifecycle.
- `internal/index/service.BuildWorker` owns leader-fenced online snapshot,
  contiguous journal catch-up, rebuild, publication, readiness and predecessor
  retention outside Raft apply.
- `internal/index/storage` owns crash-safe private build directories, manifests,
  compare-and-swap active mappings, corruption quarantine, generation pinning
  and projection publication. It is currently Flat-specific.
- `internal/index/flat` provides the accepted identity-only `MYCLFLT1` format.
- `internal/embedding/storage` provides snapshot-pinned authoritative Float32
  reads and current erasure/security overlays.
- `internal/embedding/numerical` provides canonical metric scoring. It remains
  the only final public score authority.
- `internal/retrieval/service` provides exact search, delta search, authoritative
  reranking, aggregation, Top-K, coherent read views, independent coverage
  policy and execution-wide candidate/vector/byte budgets.
- `internal/retrieval/security` binds principal, session, domain, graph/security
  revisions and certified security-population evidence.
- Existing public contracts already declare `INDEX_ALGORITHM_HNSW` and accuracy
  policies `APPROXIMATE` and `AUTO`, while Phase 5 correctly rejects unsupported
  approximate execution.
- `internal/search/reference` and the committed Phase 5 exact benchmark remain
  permanent exact/reference gates.

### Gaps to close

- Index storage and build orchestration assume one Flat file and one Flat reader.
- No accepted HNSW construction configuration, physical format, graph builder,
  searcher, persistence validator or corruption fence exists.
- No ANN candidate operator, adaptive expansion, recall fixture or exact-versus-
  ANN comparison harness exists.
- Policy resolution currently maps `AUTO` to exact and rejects `APPROXIMATE`.
- Read views do not distinguish a compatible ANN base from exact pending/delta
  coverage or report achieved approximate accuracy.
- SDKs intentionally accept only exact accuracy; Console and Lab have no ANN
  evidence or recall surfaces.

## Current delivery state

- Tranche 6A is complete: the API gap audit, architecture gates, fixed-seed ANN
  reference manifest, exact Top-K digests and HNSW import boundary are committed.
- Tranche 6B is complete: the additive immutable HNSW construction contract is
  published and generated Go/Rust bindings are synchronized.
- Tranche 6C is complete in the daemon: deterministic bounded HNSW
  construction/search, hard candidate ceilings, security-aware traversal,
  file-backed vector search, the checksummed `MYCLHNW1` format, strict topology
  validation, crash-safe algorithm-aware storage and legacy Flat reopen coverage
  are committed.
- Tranche 6D supports explicit HNSW-only builds and injected adaptive Flat/HNSW
  policy with hysteresis, replacement rollback, predecessor retention, leader
  fencing, promoted-replica HNSW rebuild and a 512 MiB build-memory fence.
  The small-scale 25,000-entry promotion and 10,000-entry demotion crossover is
  recorded in `baselines/phase6-development-arm64.json` as a candidate policy.
  It is not enabled by default after the 1,000,000-vector, 768-dimensional run
  failed the recall gate. Cross-architecture release qualification and larger
  bounded construction remain outstanding.
- Tranche 6E is complete in the daemon: `APPROXIMATE` and `AUTO` resolve against
  serving generations, ANN discovery expands under execution-local effort,
  every candidate is authoritatively reranked, Flat and pending exact coverage
  combine with ANN for `SNAPSHOT_COMPLETE`, and requested/achieved accuracy is
  reported independently.
- Tranche 6F now fences corrupt active artifacts, rechecks security immediately
  before traversal and publication, excludes current erasure during traversal,
  keeps fine-grained populations on exact authorized-first paths, and has
  restart/promotion coverage. Controlled multi-node revocation and destructive
  recovery qualification remain outstanding.
- Tranche 6G is complete: Go/Rust typed policy and HNSW construction helpers,
  Console operability and four clean-source Mycel Lab scenarios are published.
- Tranche 6H recorded the required ARM64 1,000,000-vector, 768-dimensional run in
  `baselines/phase6-million-vector-arm64-attempt.json`. Latency passed, but
  recall@10 was `0/50` at effort 200. Corrective tranches 6H.1 through 6H.6 now
  provide fixed representative/stress ground truth, standardized diversified
  construction, bounded atomic segmented generations, bounded concurrent
  segmented ANN merge with authoritative reranking, and the completed 100,000 ×
  768 parameter selection. The selected opt-in candidate uses `M=16`, `M0=32`,
  `efConstruction=200`, 25,000-entry segments, diversified direct-metric
  navigation, effort 200 generally and effort 1,600 for inner product under the
  hard 500,000-candidate ceiling. Production adaptive defaults and Phase 6 exit
  approval remain disabled pending the one-million-vector finalist rerun, native
  AMD64 evidence and separately approved destructive recovery qualification.
- Tranche 6H.7 non-destructive source qualification is complete: segmented
  restart/search, missing/corrupt aggregate fencing, rejected-replacement
  predecessor preservation, promoted-replica rebuild after local loss,
  cancellation cleanup and race safety pass. Authorization revision,
  security-overlay revision and current entity visibility are now rechecked
  immediately before every authoritative ANN candidate read, so traversal-time
  revocation or erasure performs no affected vector scoring or publication.
- Tranche 6H.8 records the clean native ARM64 release-scale result in
  `baselines/phase6h8-million-vector-release-arm64.json`. The frozen finalist
  improved unfiltered stress recall to `0.839`, but failed the `0.95` recall,
  `50 ms` p95 and zero-truncation gates. Equal effort-1,600 fan-out across forty
  segments divided the unchanged 500,000-candidate ceiling into only 12,500
  candidates per segment; every non-exact cold search truncated. Production
  defaults remain disabled while deterministic progressive execution-wide
  budget allocation, exact-filter threshold requalification and file-backed
  navigation-cost reduction proceed. Immutable vector sections now use
  search-duration read-only mapping under a process-wide 512 MiB admission
  bound, with immediate `ReadAt` fallback when mapping admission is unavailable.
  The release runner now stops after cold gate failure instead of spending three
  additional hours on repeated load. A subsequent seven-strategy progressive
  fan-out diagnostic eliminated truncation but achieved at best `0.684`
  unfiltered recall and `89.199472 ms` p95 in separate strategies. Independent
  segment score routing is rejected. The approved 6H.8A feasibility design uses
  one logically global HNSW topology with compact deterministic navigation
  representations, bounded physical capture/build units and one execution-wide
  frontier; no projection dimension or encoding is preselected. Deterministic
  projected Float32/signed-int8 fixtures, exact-range/progressive-selection
  coverage oracles and a packed cross-range global builder/search source are
  committed without changing serving behavior or physical formats. The initial
  100,000-vector stress screen then rejected projected signed-int8, projected
  Float32 and the full-dimensional control. The final topology upper bounds also
  failed: the `M=16` upper-layer-beam control reached at best `0.695 / 0.668 /
  0.589 / 1.000` recall@10, while `M=32`, `M0=64`,
  `efConstruction=400` reached `0.946 / 0.903 / 0.857 / 1.000` at effort 1,600
  with `63.696625 ms` unfiltered p95. No candidate met the 0.98 advancement
  recall and 25 ms p95 gates. HNSW representative and million-vector runs remain
  blocked. Technical Design Baseline 2.1 then authorized source-only Vamana and
  IVF qualification. Both Vamana controls failed. The subsequent IVF-Flat
  routing upper bound reached recall@10 `0.998 / 0.999 / 0.986 / 1.000` by
  `nprobe=192`, with zero truncation and 99,443 maximum examined vectors, but
  full-dimensional p95 remained about 70–73 ms. IVF-Flat does not advance.
  Deterministic residual IVF-PQ then passed at `nprobe=160` with recall@10
  `0.988 / 0.992 / 0.987 / 1.000`, unfiltered p95 `12.148833 ms`, at most
  98,665 examined vectors, zero truncation and only `46,329,348` admitted bytes.
  Its million-vector projection is `147,129,348` bytes. Checksummed format and
  recovery work passed. Because the 256-list finalist examines almost the whole
  100k population, a compact-build scale-oriented list/probe screen is required
  before the million run to prove the hard 500,000-candidate ledger can remain
  untruncated at ten times the population. The first 1,024-list augmented-L2
  screen failed that projection: `nprobe=512` missed recall while examining
  95,789 vectors. One deterministic spherical inner-product routing control is
  authorized. It produced balanced lists but reached only `0.479 / 0.432 /
  0.384 / 1.000` recall at 25,328 examined vectors. IVF-PQ million-vector
  feasibility is therefore rejected without a dominated million run, and Phase
  6 returns to architecture review with every gate unchanged.

## Fixed implementation decisions

### Authority and score semantics

- HNSW files are rebuildable replica-local artifacts. They never become
  authoritative vector storage, public revision evidence or Raft state.
- The HNSW generation may contain a rebuildable Float32 search copy and graph
  adjacency needed for candidate discovery. Final thresholding, public scores,
  entity aggregation, tie-breaking and evidence always use authoritative vector
  bytes through `VectorRerank`.
- `EXACT` never performs HNSW graph search or trusts HNSW-local scores. It may
  enumerate the checksummed identity section for exact `INDEX_ONLY` coverage,
  while authoritative storage supplies every score. `APPROXIMATE` never claims
  exact accuracy. Exact refinement of ANN candidates does not upgrade discovery
  accuracy to exact.

### Security

- One HNSW generation is bound to exactly one certified homogeneous security
  population ID, version and membership-policy fingerprint.
- Mixed and fine-grained populations never enter ANN. `AUTO` uses the Phase 5
  bounded authorized-first exact path; an ANN-only request fails with
  `SECURITY_POPULATION_UNSUPPORTED`.
- Current erasure/revocation is checked before traversal and again before final
  publication. If an erased member cannot be excluded without traversing or
  scoring it, the generation is fenced and rebuilt; unrestricted ANN plus
  post-filtering is forbidden.
- ANN diagnostics and budgets never disclose unauthorized population counts.

### Physical format and lifecycle

- Mycel owns a versioned HNSW artifact format; third-party in-memory algorithms
  may be evaluated, but no external durable format or filesystem identity is a
  compatibility contract.
- The initial format name is `MYCLHNW1`. It contains bounded checksummed sections
  for immutable header/configuration, sorted logical embedding identities,
  rebuildable Float32 search vectors, node levels and bounded adjacency. It
  contains no source text, graph properties, credentials or local absolute path.
- Unknown versions fail closed. Corrupt artifacts are quarantined and fenced;
  exact fallback or explicit unavailability applies according to the request.
- Build, catch-up, validation, publication, adaptive transition and reclamation
  remain outside deterministic Raft apply and use shared maintenance admission.

### Construction and search configuration

- HNSW construction parameters are immutable index-version structure. Phase 6
  will add an additive public configuration message before daemon construction
  behavior is enabled.
- Initial accepted ranges are: maximum connections `M` 4–64 and construction
  effort `efConstruction` 16–4,096, with defaults 16 and 200. The committed
  reference recall gate and controlled ARM64 development baseline record recall,
  latency, allocation and storage evidence for these initial defaults.
- Query search effort is runtime tuning, bounded by execution budgets and not an
  index-version fingerprint. Adaptive expansion starts from a bounded effort and
  grows geometrically until enough authorized eligible candidates are found or
  the candidate/deadline budget is exhausted.
- Adaptive Flat/HNSW thresholds are local runtime policy, not logical index
  structure. Promotion and demotion create a new generation and use hysteresis.
  The 25,000-entry promotion and 10,000-entry demotion values remain a recorded
  small-scale candidate only. The daemon default stays disabled until the large
  high-dimensional recall gate passes; later controlled platform evidence may
  change local policy without changing an immutable logical index version.

### Coverage and recovery

- `INDEX_ONLY + APPROXIMATE` searches only a compatible ANN generation and never
  waits or exact-falls back.
- `WAIT_FOR_INDEX + APPROXIMATE` waits only for a compatible ANN generation
  within the bounded deadline and never exact-falls back.
- `SNAPSHOT_COMPLETE + APPROXIMATE` may combine ANN base discovery with exact
  retained/pending authoritative coverage through the selected snapshot. This
  proves coverage of changes, not ANN recall, and achieved accuracy remains
  approximate.
- Total ANN loss degrades to bounded exact fallback only when coverage/accuracy
  policy permits it; otherwise the request fails explicitly and schedules or
  exposes rebuild state.
- A failed adaptive replacement leaves the serving predecessor pinned and
  available. A promoted replica without a compatible local generation remains
  fenced.

## Delivery tranches

### Tranche 6A — Architecture closure, API audit and permanent references

Repositories:

- `mycel`
- `mycel-api` audit only

Deliver:

- this implementation plan and explicit Phase 6 boundary;
- descriptor/API audit proving existing algorithm and accuracy enums are usable,
  while identifying the additive immutable HNSW construction configuration
  required by Tranche 6B;
- deterministic fixed-seed ANN/reference dataset manifest with exact Top-K
  digests and filter selectivities under `internal/search/reference/testdata`;
- permanent exact-reference recall helpers that do not depend on the future
  HNSW implementation;
- baseline microbenchmark commands, controlled-runner metadata requirements and
  acceptance thresholds: 100% exact/reference/security correctness and
  recall@10 at least 95% on the accepted ANN dataset;
- import/architecture tests preventing HNSW packages from depending on daemon,
  graph service, inference, public API adapters or authoritative apply code.

No production approximate path is enabled in 6A.

### Tranche 6B — Public construction contract and generated bindings

Repositories:

- `mycel-api`
- generated daemon, Go SDK and Rust SDK bindings

Deliver an additive immutable HNSW construction message with `M` and
`efConstruction`, attach it to vector index configuration, document defaults and
hard ranges, and extend descriptor-shape/client-operability fixtures. Do not add
query text, raw vectors, local paths, client fingerprints or physical graph
locations. Publish API and generated bindings before daemon consumption.

### Tranche 6C — HNSW core and crash-safe `MYCLHNW1` storage

Packages:

- new `internal/index/hnsw`
- refactored `internal/index/storage`
- `internal/index/model`
- `internal/embedding/numerical`

Implement deterministic bounded construction, multi-level graph validation,
candidate discovery, immutable configuration fingerprints, checksummed section
format, corruption quarantine, pinning and crash-safe publication. Persistence
stores only rebuildable data. Tests cover malformed degrees/levels/IDs, duplicate
nodes, checksum/version failures, interrupted writes, replacement rollback and
portable metric behavior.

### Tranche 6D — Online HNSW build, catch-up and adaptive generations

Packages:

- `internal/index/service`
- `internal/projection`
- `internal/maintenance/scheduler`

Generalize the build worker and storage publication boundary by algorithm. Build
HNSW from one snapshot, replay contiguous changes, validate, publish and retain
the predecessor. Add local adaptive policy with benchmark-derived promotion and
demotion thresholds plus hysteresis. Changes in physical algorithm create a new
generation only. Leadership, journal gaps, restart and total local loss remain
fenced and rebuildable.

### Tranche 6E — Approximate read views and authoritative reranking

Packages:

- `internal/retrieval/model`
- `internal/retrieval/service`
- `internal/retrieval/security`
- `internal/query/physical`

Implement `VectorANNSearch`, adaptive candidate expansion, authoritative rerank,
`APPROXIMATE`/`AUTO` planning and achieved-accuracy evidence. Combine compatible
ANN base candidates with exact pending coverage for snapshot completeness.
Enforce execution-wide candidate/vector/byte/deadline budgets and deterministic
final ordering. `EXACT` remains byte-for-byte behaviorally isolated from HNSW.

### Tranche 6F — Security, erasure, corruption and recovery qualification

Prove homogeneous-population isolation, current erasure before traversal,
mid-query authorization changes, mixed/fine-grained exact fallback, ANN-only
fail-closed behavior, corrupt/missing artifact fencing, restart, leader promotion
and predecessor retention. Add race/static/architecture checks and no-sensitive-
evidence assertions.

### Tranche 6G — Daemon, SDK and Console operability

- Daemon execution/explain supports approximate and auto only after every
  dependency constructs successfully.
- Go and Rust SDKs add typed accuracy builders while preserving exact defaults,
  independent coverage and opaque continuations.
- Console distinguishes requested/achieved accuracy, algorithm generation,
  coverage fallback and recall limitations. It never promises per-query recall
  or exposes graph internals, raw vectors or daemon tokens.
- Lifecycle and maintenance changes retain explicit operator review.

### Tranche 6H — Mycel Lab, controlled benchmarks and exit review

Add clean-source ANN correctness/security/recovery/client scenarios, fixed-seed
recall@K evidence, ARM64/AMD64 scalar/kernel comparisons where runners exist and
controlled warm-engine latency/memory/storage reports. Hard exit gates are:

- exact/reference, snapshot-coverage and security exclusion correctness: 100%;
- ANN recall@10: at least 95%;
- controlled warm ANN discovery p95: below 50 ms at the accepted dataset scope;
- no acknowledged-data loss, authorization leak or readiness/coverage contract
  violation;
- generated bindings show no drift and all source/image revisions are pinned.

Phase 7 is authorized to begin under the Phase 6 closure review. This is a
sequencing decision, not a Phase 6 gate waiver: no ANN family is production
qualified, production adaptive defaults remain disabled, and further ANN work
requires a new architecture review.

## Validation commands

Initial 6A validation:

```text
cd mycel-api && make format && make test
cd mycel && GOWORK=off go test ./internal/search/reference ./internal/index/... \
  ./internal/retrieval/...
cd mycel && GOWORK=off make test
cd mycel && make docs-check
git diff --check
```

Later tranches extend this train with generated-binding checks, SDK/Console
validation, clean-source Lab scenarios and controlled benchmark reports. No
performance claim is accepted from an uncontrolled developer machine.
