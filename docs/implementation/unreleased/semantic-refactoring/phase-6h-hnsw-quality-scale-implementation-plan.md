# Phase 6H HNSW quality and scale corrective implementation plan

Status: HNSW corrective work exhausted without a stress-qualified finalist — Tranches 6H.1 through 6H.7 complete at their approved scope, but the native ARM64 million-vector finalist, progressive fan-out, compact packed-global candidates and final full-dimensional topology upper bounds all failed; Phase 6 now requires an explicit ANN-family design review while AMD64 and operational qualification remain blocked

Prepared: 2026-12-06

Authority: [`docs/design/semantic-refactoring.md`](../../../design/semantic-refactoring.md), Technical Design Baseline 2.0, especially sections 7, 9, 10, 18, 19, 27, 31 and 32, plus the accepted Phase 6 architecture gates

Parent plan: [`phase-6-approximate-vector-acceleration-implementation-plan.md`](phase-6-approximate-vector-acceleration-implementation-plan.md)

## Purpose

This plan corrects the graph-quality, construction-memory and qualification gaps
exposed by the clean-source 1,000,000-vector, 768-dimensional ARM64 benchmark.
The run met the warm latency gate but failed recall@10: effort 200 found `0/50`
exact Top-10 results and effort 4,096 found `3/50`. The recorded evidence is in
[`baselines/phase6-million-vector-arm64-attempt.json`](baselines/phase6-million-vector-arm64-attempt.json).

The corrective work has two equally important outcomes:

1. make Mycel's replica-local HNSW construction and search robust at large,
   high-dimensional populations; and
2. replace the current narrow benchmark with a representative, reproducible and
   clean-source qualification suite while retaining the random dataset as a
   mandatory stress case.

This work does not weaken exact retrieval, authoritative Float32 scoring,
security-population isolation, current erasure, coverage policy, maintenance
admission or fail-closed corruption behavior. Phase 7 remains gated on the
Phase 6 exit review.

## Current evidence and diagnosis

The current implementation remains correct for authoritative scoring and small
reference populations, but candidate discovery degrades sharply with scale:

| Population and dimensions | Search effort | Observed recall@10 |
|---|---:|---:|
| committed small reference | 200 | 99.38% |
| 100,000 × 768 diagnostic | 200 | 12% |
| 100,000 × 768 diagnostic | 4,096 | 66% |
| 1,000,000 × 768 clean-source gate | 200 | 0% |
| 1,000,000 × 768 clean-source gate | 4,096 | 6% |

The million-vector run also recorded:

- graph build: 59 minutes 44 seconds;
- artifact write: 26 minutes 42 seconds;
- artifact size: 3,164,526,701 bytes;
- build heap delta: 6,688,263,424 bytes;
- build system-memory delta: 9,854,101,344 bytes;
- cumulative build allocation: 195,763,699,360 bytes;
- warm ANN p95 at effort 200: 3.1685 ms;
- exhaustive exact-scan p95: 604.995375 ms.

The evidence establishes that latency and authoritative reranking are not the
blocking issue. The graph does not discover the true nearest candidates. The
likely causes are the simple nearest-candidate pruning rule, one `M` bound on
all levels, insufficient level-zero connectivity, non-diversified reciprocal
pruning, difficult unnormalized inner-product geometry and a monolithic build
shape that exceeds the accepted maintenance memory policy.

The deterministic exact Top-K helper is separately checked against the exhaustive
reference implementation. The failure must not be relabeled as a benchmark
calculation error or waived because the random dataset is synthetic.

## Invariants

The following requirements are non-negotiable throughout this tranche:

- Canonical little-endian Float32 vectors remain authoritative. HNSW search
  copies, transformed navigation values and topology remain replica-local and
  rebuildable.
- Every publicly returned ANN candidate is rescored from authoritative Float32
  bytes before thresholding, ordering, aggregation, tie-breaking or evidence.
- `EXACT` never executes HNSW graph search or trusts an HNSW-local score. It may
  enumerate checksummed identity sections for exact index coverage.
- One ANN generation contains one homogeneous security population. Mixed or
  fine-grained populations retain authorized-ID-first exact behavior or fail
  closed.
- Current erasure and security invalidation prevent unsafe traversal as well as
  scoring and publication.
- Search effort, segment sizing and adaptive thresholds remain replica-local
  bounded policy. Callers do not control unbounded `efSearch`.
- Construction parameters that determine immutable topology remain resolved and
  persisted before generation construction.
- Build, replay, publication, replacement and cleanup remain outside Raft apply
  and use shared maintenance admission.
- A partial, corrupt or incompatible multi-segment generation never becomes
  serving. Failed replacement leaves the predecessor serving and preserves pins.
- The existing 512 MiB maintenance build ceiling is not silently raised. The
  implementation must bound one admitted construction unit or introduce an
  explicitly reviewed operator policy; retrieval memory ceilings remain
  unchanged.
- Tokens, logs, manifests and benchmark reports contain no raw vectors, query
  text, source values, credentials, provider bodies or absolute local paths.

## Non-goals

This tranche does not introduce:

- authoritative vectors or scores inside HNSW artifacts;
- product-specific retrieval behavior;
- mixed-ACL ANN traversal;
- caller-controlled search effort;
- quantization as score authority;
- DiskANN, IVF or another ANN family;
- native lexical retrieval or hybrid fusion;
- automatic activation of benchmark candidates before all acceptance gates pass;
- destructive Compose or k3d execution without separate approval and
  `--confirm-destructive`.

## Architecture decisions to validate

### A. Level-zero capacity

Keep public `M` in the accepted range 4–64 as the upper-level connection bound.
Derive the initial level-zero capacity as `M0 = 2 × M`, capped at 128. `M0` is
not initially caller-configurable. It is a deterministic consequence of the
immutable `M` setting and must be persisted in the physical header and manifest.

The format validator must apply `M` above level zero and `M0` at level zero.
Changing these topology rules requires a new HNSW physical format version under
the existing Mycel HNSW format family. Existing version-1 artifacts remain
readable for compatibility and exact identity enumeration, but new builds use
the new version and may replace old generations safely.

### B. Diversified neighbor selection

Replace direct `candidates[:M]` selection with a deterministic bounded HNSW
neighbor-selection heuristic equivalent to the standard diversified/occlusion
rule:

- consider candidates in deterministic score and identity order;
- prefer a candidate when it adds a direction not already represented by a
  selected neighbor;
- optionally retain pruned candidates to fill remaining bounded capacity;
- apply deterministic tie-breaking;
- use the appropriate `M` or `M0` bound for the level;
- batch reciprocal updates where possible so pruning does not repeat avoidable
  pairwise scoring work.

Candidate extension and retained-pruned behavior must be separately benchmarked.
No heuristic is accepted solely because it improves one synthetic query set.

### C. Connectivity and reciprocal links

Construction should preserve useful reciprocal connectivity rather than repair
every node afterward with an arbitrary chain edge. The implementation must:

- maintain bounded reciprocal adjacency during insertion;
- preserve a deterministic connectivity backbone or perform targeted component
  repair only for unreachable components;
- avoid consuming one quality-neighbor slot on every node when no repair is
  needed;
- validate level-zero reachability before publication;
- reject self-links, duplicates, out-of-range neighbors and invalid level links;
- preserve cancellation cleanup and deterministic topology for equal inputs.

Targeted repair may use reserved level-zero capacity, but it must remain within
`M0` and must not weaken erasure-safe traversal.

### D. Metric-aware navigation

Authoritative scoring continues to use the requested metric. Replica-local graph
navigation may use a metric-specific representation if it preserves candidate
quality and never becomes public score authority.

The implementation will compare:

- squared L2 using direct vectors;
- cosine using normalized replica-local navigation vectors;
- inner product using direct dot-product navigation versus a bounded maximum
  inner-product-search transformation.

A MIPS transformation, if selected, must record its navigation mode and bounded
normalization value in the checksummed physical header. Query transformation is
execution-local. Segment-local candidates are always reranked with the original
authoritative metric, so transformed values are never returned publicly.

No metric-specific strategy is accepted until exact ground truth confirms recall
on both representative and stress datasets.

### E. Segmented physical HNSW generations

The initial scale design was one logical physical generation composed of
multiple immutable HNSW segments rather than one monolithic million-vector graph.
Initial tuning candidates were 25,000 and 50,000 entries per segment; 100,000 was
a comparison point, not an assumed default. Release-scale evidence later
rejected independent segment search. Segment bounds remain useful for capture,
construction input and file lifecycle, while the approved 6H.8A feasibility
work adds one logically global topology whose edges may cross those boundaries.

Segmentation requirements:

- deterministically order eligible embedding identities and divide them into
  bounded immutable ranges for one generation;
- stream authoritative vectors into one segment build at a time instead of
  materializing the entire population in a Go map;
- write one checksummed HNSW artifact per segment plus one checksummed aggregate
  generation manifest;
- bind every segment to the same logical version, data/build revision, metric,
  dimensions, construction configuration and security-population contract;
- publish the aggregate generation atomically only after every segment validates;
- treat a missing, corrupt or incompatible segment as a lost generation and
  fence the aggregate initially; partial serving is not allowed;
- retain and pin predecessor aggregates exactly as current single-file
  generations are retained;
- enumerate every segment identity section for exact index-backed coverage;
- search all required segments with bounded concurrency and one execution-wide
  candidate, memory and deadline budget;
- merge candidate identities across segments, then authoritatively rerank and
  apply current security before publication;
- never silently skip a segment because the budget is insufficient. Follow the
  existing explicit partial-result or failure policy.

Segment count and physical sizes are internal operational evidence and must not
leak unauthorized population statistics.

### F. Construction memory and representation

Refactor construction around bounded segment-local storage:

- use packed UUIDs and contiguous Float32 slabs or a bounded mmap-backed
  navigation source instead of one allocation per vector where practical;
- make graph nodes reference vector offsets rather than retaining duplicate
  full-dimensional slices;
- stream format output and digest computation;
- distinguish cumulative allocation from peak live heap, process RSS/system
  memory and scheduler-accounted working memory;
- sample and record peak build memory rather than relying only on before/after
  `runtime.MemStats` deltas;
- conservatively estimate segment memory before reading authoritative vectors;
- reject an oversized construction unit before vector materialization;
- remove temporary files and release snapshot pins on cancellation, leadership
  change, memory rejection or write failure.

The source snapshot and replay contract remains unchanged. Segmentation must not
create journal gaps or publish mixed revision boundaries.

## Benchmark and test redesign

### Dataset classes

Qualification will use four classes. All manifests contain fixed seeds or public
checksums, dimensions, metric, query identities, filter selectivities and exact
Top-K digests.

1. **Random high-dimensional stress** — retain the deterministic 1,000,000 × 768
   unnormalized inner-product dataset that exposed the failure.
2. **Normalized semantic geometry** — deterministic normalized vectors with
   controlled intrinsic dimension and query noise.
3. **Clustered semantic geometry** — deterministic generic entity/document
   embeddings with cluster imbalance, near-duplicates, outliers and distribution
   drift. It remains product-neutral.
4. **Public ANN corpus** — at least one license-approved ANN-Benchmarks-compatible
   corpus covering angular/cosine or L2 behavior. Downloads are checksum-pinned
   and pre-provisioned; qualification does not trust mutable network content.

A dataset may be classified as representative or stress only through a reviewed
manifest. The current random dataset remains a blocking Phase 6 gate unless an
explicit design-baseline amendment reclassifies it; this plan does not waive it.

### Test tiers

#### Tier 1: ordinary source regression

Run in normal `make test` without large artifacts:

- configuration and format bounds;
- deterministic topology and tie-breaking;
- `M`/`M0` degree validation;
- diversified-neighbor unit fixtures;
- connectivity and targeted-repair fixtures;
- all metrics and numerical edge cases;
- identity-only exact enumeration;
- corruption and unknown-version rejection;
- security, erasure and authorization traversal tests;
- authoritative reranking and exact behavior;
- multi-segment manifest, merge, budget and recovery tests;
- a small committed recall fixture with minimum recall@10 0.95.

#### Tier 2: controlled tuning

Environment-gated, clean-source runs at 100,000 × 768 evaluate parameter
combinations before an expensive million-vector run. The initial matrix covers:

- `M`: 16, 32 and 64;
- `M0`: `M` and `2M` during evaluation;
- `efConstruction`: 200, 400 and 800, with higher values only after evidence;
- search effort: 200, 400, 800, 1,600, 3,200 and 4,096;
- segment population: 25,000, 50,000 and 100,000;
- direct versus diversified selection;
- metric-specific navigation modes.

The runner should stop dominated configurations early. A configuration advances
to Tier 3 only if it reaches recall@10 at least 0.95 on its accepted tuning
manifests without exceeding the candidate, memory or latency gates.

#### Tier 3: release qualification

Run the accepted finalists at 1,000,000 × 768 and on the approved public corpus.
Use fixed exact Top-K ground truth for at least 100 queries; five-query recall is
not release evidence. Record warm and cold behavior, concurrency 1, 8 and 32,
two minutes of warm-up, ten minutes of measurement and five repetitions where
the Technical Design Baseline requires them.

The expensive test is never part of ordinary unit CI. The selected-finalist
runner is `TestControlledANNReleaseQualificationEvidence` and requires
`MYCEL_ANN_RELEASE_QUALIFICATION=1` plus an explicit
`MYCEL_ANN_RELEASE_ISOLATED_HOST=1` acknowledgement. It accepts only release-scale
contract datasets and freezes `M=16`, `M0=32`, `efConstruction=200`, 25,000-entry
segments, diversified direct-metric navigation, the 500,000-candidate ceiling,
the 2,048 exact-filter threshold and metric-specific effort 200/1,600. The
runner requires at least 32 GiB memory, 20 GiB free disk, a 12-hour test timeout,
a clean source tree and one-minute host load no greater than 0.25 per logical
CPU before dataset generation begins. It performs two minutes of warm-up and ten
minutes of measurement at concurrency 1, 8 and 32 for five repetitions, retains
bounded latency samples, records cold recall, build/memory/artifact evidence and
fails unless every selectivity reaches recall@10 0.95, no search truncates and
every concurrency-1 repetition remains below 50 ms p95. The historical
five-query monolithic runner is explicitly diagnostic-only and cannot qualify a
release.

### Evidence captured per run

Every controlled run records:

- exact repository revision and clean-tree state;
- GOOS, GOARCH, Go version, CPU, memory and filesystem capacity;
- dataset manifest/checksum, seed, query set and exact-ground-truth checksum;
- metric, dimensions, population, filter selectivity and segment count;
- physical format version, `M`, `M0`, `efConstruction` and internal search effort;
- build, validation and artifact-write durations;
- cumulative allocation, peak live heap, peak RSS/system memory and scheduler
  estimate;
- artifact and manifest bytes;
- candidates examined, truncation and budget disposition;
- ANN p50/p95/p99 and exact-reference latency;
- recall@1, recall@10 and, where applicable, recall@100;
- cold/warm state, concurrency, repetition and failure reason;
- redaction result and output digest.

Raw vectors, queries and local paths are never emitted.

## Adaptive-policy redesign

The 25,000-entry promotion and 10,000-entry demotion thresholds remain a recorded
small-scale candidate and stay disabled in daemon composition.

After graph and benchmark acceptance, adaptive policy may consider population,
dimensions, metric, local memory policy and qualified segment configuration. It
remains replica-local and excluded from immutable logical-version fingerprints.
The policy must use hysteresis and create a replacement generation.

`AUTO` may choose HNSW only inside a qualified envelope. Outside that envelope it
uses exact behavior or returns the existing explicit bounded failure according to
coverage and resource policy. `APPROXIMATE` never silently becomes exact when the
caller requires an ANN-only compatible generation.

No adaptive default is enabled until:

- all accepted representative datasets pass recall;
- the random stress gate passes or is explicitly reclassified by design review;
- segment construction satisfies maintenance memory admission;
- recovery and corruption tests pass;
- ARM64 and AMD64 controlled evidence is recorded.

## Delivery tranches

### 6H.1 Benchmark contract and ground truth

Implementation state: complete. Clean-source ARM64 evidence is recorded in
[`baselines/phase6h1-tuning-development-arm64.json`](baselines/phase6h1-tuning-development-arm64.json).

- Versioned random-inner-product stress, normalized-manifold representative and
  clustered-semantic representative manifests are frozen at tuning and release
  scales.
- Every release manifest uses 100 fixed queries and exact Top-100 ground truth
  across 100%, 10%, 1% and 0.1% deterministic filter selectivity.
- Exact identifiers, dataset digests, ground-truth file digests and exact Top-K
  digests are committed. The bounded heap helper is checked against exhaustive
  sorting for every generator family.
- The controlled tuning runner records clean-source revision, hardware, memory,
  disk, timeout, build, artifact, latency, candidates, truncation and recall
  evidence. Mycel Lab supplies bounded output, path redaction and report digests.
- The existing failed million-vector result remains historical evidence.

Exit: manifests and exact ground truth are independently reproducible, and the
100,000-vector tuning runner reports complete bounded evidence.

### 6H.2 Physical format and topology rules

Implementation state: complete. Clean-source evidence is recorded in
[`baselines/phase6h2-format-v2-validation.json`](baselines/phase6h2-format-v2-validation.json).

- `MYCLHNW1` format version 2 persists derived `M0 = 2 × M`, direct-metric
  navigation mode and deterministic segment identity/ordinal/count binding. It
  remains readable after standardized-construction metadata advanced new writes
  to version 3.
- Level zero validates against `M0`; upper levels continue to validate against
  `M`. Prefix/header version mismatches, unsupported navigation modes, malformed
  segment identities and unknown versions fail closed.
- Format version 1 remains readable for file-backed search and storage-manifest
  restart compatibility. New writes use version 2.
- Header, identity, vector and graph sections remain independently checksummed;
  the existing HNSW authority import fence remains intact.

Exit: round-trip, corruption, unknown-version, legacy-reopen and deterministic
format tests pass.

### 6H.3 Standardized HNSW construction

Implementation state: complete. Clean-source Tier-1 evidence is recorded in
[`baselines/phase6h3-standardized-construction-validation.json`](baselines/phase6h3-standardized-construction-validation.json).

- Deterministic diversified/occlusion selection is the physical default. It
  retains pruned candidates only to fill remaining bounded capacity, while the
  previous nearest-only mode remains available solely for controlled tuning.
- Level zero now constructs and reciprocally prunes against `M0`; upper levels
  remain bounded by `M`. Candidate extension is separately selectable and
  remains disabled by default pending the parameter matrix.
- The universal post-build chain is removed. Construction performs deterministic
  targeted repair only for unreachable level-zero components and protects the
  minimal repair links within `M0`.
- Internal navigation candidates cover direct metric, normalized cosine and a
  bounded augmented-L2 MIPS construction representation. Original metric scores
  remain the search result and authoritative reranking contract.
- Format version 3 persists selection mode, candidate-extension disposition,
  navigation mode and MIPS normalization. Versions 1 and 2 remain readable.
- Construction now accepts context cancellation through the worker path.
- The committed filtered Tier-1 fixture reached recall@10 `1.0000` (`960/960`),
  above the `0.95` gate. Determinism, degree, targeted-repair, cancellation,
  prior-format restart, race and exact/retrieval regressions pass.

Exit: Tier-1 recall remains at least 0.95, topology invariants pass, and no public
score or exact behavior changes.

### 6H.4 Segmented generation storage and build

Implementation state: complete. Clean-source ARM64 evidence is recorded in
[`baselines/phase6h4-segmented-storage-development-arm64.json`](baselines/phase6h4-segmented-storage-development-arm64.json).

- Segmented manifest version 2 binds deterministic segment filenames, ordinals,
  identity ranges, per-section checksums, common construction/security/revision
  contracts and aggregate checksums. Every segment validates before the private
  directory can be atomically activated.
- The worker deterministically sorts identities and captures authoritative vector
  bytes for one segment at a time at the same committed revision. The default
  construction unit is 25,000 entries; internal configuration is bounded at
  100,000 and remains subject to the unchanged 512 MiB admission ceiling.
- Segment construction uses an ownership-transferring vector path to avoid a
  duplicate full-dimensional canonical copy. An oversized segment is rejected
  before authoritative vector materialization.
- Cancellation, leadership change, mixed construction configuration, missing or
  corrupt segments and aggregate mismatch publish no partial generation. Failed
  replacement leaves the predecessor serving, and restart fences a corrupt
  aggregate rather than skipping one segment.
- Exact identity enumeration spans every segment. At the 6H.4 exit, segmented
  ANN search remained deliberately unavailable and failed closed; Phase 6H.5 now
  enables bounded aggregate search without changing exact behavior.
- The clean 25,000 × 768 inner-product construction gate measured peak heap
  `162,820,600` bytes and peak Go system memory `182,221,112` bytes, below the
  512 MiB ceiling. Build time was `6m35.669s`; cumulative allocation remained
  `7,044,598,256` bytes and is recorded rather than mislabeled as peak memory.

Exit: cancellation, crash, restart, predecessor, corruption and leadership tests
prove no partial serving and no leaked pins or temporary artifacts.

### 6H.5 Segmented ANN execution

Implementation state: complete. Clean-source contract evidence is recorded in
[`baselines/phase6h5-segmented-ann-execution-validation.json`](baselines/phase6h5-segmented-ann-execution-validation.json).

- Serving segmented generations expose every validated segment as one immutable
  search unit. Search uses a fixed maximum of eight concurrent workers rather
  than creating concurrency proportional to segment count.
- One deterministic execution-wide candidate allowance is divided across all
  required segments while reserving Flat and pending exact work. A segment that
  cannot receive any allowance marks the aggregate truncated; it is never
  silently omitted. Existing partial-result policy either returns explicit
  partial evidence or fails with the bounded resource error.
- Graph and file-backed search now accept request context. Cancellation and
  deadlines are checked during entry-point selection, upper-level navigation,
  level-zero expansion and result extraction.
- Segment-local identities are merged deterministically. Every unique identity
  is read and scored once from authoritative canonical Float32 bytes before
  thresholding, aggregation, ordering or evidence publication. Segment-local
  navigation scores remain non-authoritative.
- Read-view admission includes bounded ANN candidate and concurrent-search state
  under the unchanged 512 MiB execution-memory ceiling.
- Coverage combination, eligibility filters, exact identity enumeration,
  current-erasure exclusion, final security rechecks, continuations and
  fine-grained authorized-first exact behavior remain unchanged.
- Controlled eight-segment results match the exact authoritative Top-K reference.
  Concurrency, deadline cancellation, budget partial/error disposition and
  segmented erasure tests pass under the race detector.

Exit: achieved. `SR-ANN-EXECUTION-001` passed 17 checks from clean source with
bounded redacted output; segmented results match the exact candidate/rerank
reference and budget exhaustion follows the existing explicit partial/error
policy.

### 6H.6 Parameter selection and adaptive policy

Implementation state: complete at the 100,000-vector tuning-selection tier.
Clean-source ARM64 evidence is recorded in
[`baselines/phase6h6-parameter-selection-development-arm64.json`](baselines/phase6h6-parameter-selection-development-arm64.json).

- The selected physical finalist is `M=16`, `M0=32`,
  `efConstruction=200`, 25,000-entry segments, diversified selection,
  candidate extension disabled and direct-metric navigation.
- The selected runtime-policy candidate remains opt-in. It uses effort 200 for
  general/cosine search, effort 1,600 for inner product, a maximum effort of
  4,096, the existing hard 500,000-candidate ceiling and current-safe exact
  enumeration when a compatible HNSW-backed filtered population contains at
  most 2,048 identities.
- All selected stress and representative results pass recall@10 0.95, p95 below
  50 ms and zero truncation at their selected effort. Exact filtered enumeration
  remains budgeted, security-rechecked and authoritatively rescored; it reports
  achieved exact only because candidate discovery is complete for that bounded
  population.
- `M=32`, `M0=M`, `efConstruction=400`, nearest-only selection, candidate
  extension, augmented-L2 MIPS and 50,000-entry segments were rejected or
  dominated. `M=64`, `efConstruction=800` and 100,000-entry segments were
  stopped early after the lower-cost comparison established resource or quality
  dominance. The evidence file records every disposition.
- Qualification-only peak process memory includes the full 100,000-vector
  source corpus and all open segment readers. It does not replace the accepted
  daemon construction admission evidence: the one-at-a-time 25,000 × 768 build
  remains below the unchanged 512 MiB maintenance ceiling.
- The 25,000/10,000 adaptive hysteresis values remain benchmark candidates. They
  are not wired into daemon composition because million-vector, native AMD64 and
  recovery gates remain outstanding.
- Repeated latency measurements taken while unrelated host media analysis,
  filesystem indexing and virtualization work consumed CPU were retained as
  invalid controlled-performance attempts rather than relabeled as passes. The
  selected latency evidence comes from clean-source controlled runs; release
  qualification still requires the Tier-3 warm-up, repetitions and provenance.

Exit: achieved for Tier-2 parameter selection. `SR-ANN-MATRIX-001` passed ten
clean-source contract, topology, policy, recall, latency, no-truncation and
redaction checks against the pinned evidence. No production default is wired.
Only the selected finalist advances to the million-vector and cross-architecture
release gates.

### 6H.7 Recovery and operational qualification

Implementation state: non-destructive source qualification complete. Evidence is
recorded in
[`baselines/phase6h7-segmented-recovery-validation.json`](baselines/phase6h7-segmented-recovery-validation.json).

- Restart reopens and searches every segment of an atomic aggregate. Missing or
  corrupt segments fence and quarantine the whole aggregate; partial segment
  serving remains forbidden.
- A corrupt replacement fails validation before activation, leaves the
  segmented predecessor serving and preserves that predecessor across restart.
  Cancelled and crash-incomplete builds leave no serving partial state and are
  removed or quarantined.
- A promoted replica rebuilds a lost local segmented generation under a new
  leadership fence and publishes a distinct complete generation.
- ANN candidates now recheck authorization revision, security-overlay revision
  and current entity visibility immediately before each authoritative vector
  read. Traversal-time revocation or erasure therefore performs zero
  authoritative vector reads and publishes zero affected results.
- Adaptive hysteresis, replacement identities, the 512 MiB build fence and
  physical work outside authoritative apply remain unchanged. Focused race tests
  pass for HNSW, index storage, index service and retrieval service.
- `SR-ANN-RECOVERY-001` passed 14 clean-source checks with bounded redacted
  output and exact source/report/contract/log digests.
- Separately approved destructive Compose/k3d recovery remains unexecuted and
  still requires `--confirm-destructive`.

Exit: achieved for non-destructive source qualification. The operational portion
remains approval-bound and must pass before the Phase 6 exit review.

### 6H.8 Million-vector segmented fan-out correction

Implementation state: release-scale failure recorded; bounded corrective work in
progress. Evidence is recorded in
[`baselines/phase6h8-million-vector-release-arm64.json`](baselines/phase6h8-million-vector-release-arm64.json).

The selected 6H.6 finalist ran from clean source on a quiet native ARM64 AWS EC2
`m7g.4xlarge` host with 16 logical CPUs, 64 GiB memory and an encrypted 200 GiB
gp3 volume. The one-million-vector random inner-product stress contract used 100
fixed queries, exact Top-100 ground truth and deterministic 100%, 10%, 1% and
0.1% selectivities. Construction published forty complete 25,000-entry segments
and retained the unchanged `M=16`, `M0=32`, `efConstruction=200`, direct
metric, diversified-selection and 500,000-candidate contracts.

The finalist did not qualify:

- recall@10 was `0.839`, `0.816`, `0.748` and `1.000` by descending
  selectivity rather than at least `0.95` throughout;
- cold p95 was `136.665399 ms`, and all five concurrency-one release
  repetitions remained approximately `137.6–137.8 ms`, above the `50 ms` gate;
- all 300 non-exact cold searches truncated, while the exact 0.1% path did not;
- equal fan-out divided the hard execution-wide candidate ceiling into only
  12,500 candidates per segment and applied effort 1,600 independently to all
  forty graphs;
- the build took approximately 5 hours 7 minutes, the immutable aggregate was
  3,228,606,191 bytes, and the complete test took approximately 8 hours 15
  minutes.

This result disproves the release-scale suitability of the frozen 6H.6 runtime
finalist without weakening the physical topology evidence or authoritative score
semantics. Production adaptive defaults remain disabled. The hard 500,000
candidate ceiling and both 512 MiB admission ceilings remain unchanged.

The first corrective sequence completed fail-fast evidence, per-segment
instrumentation, progressive fan-out, 10,000-entry exact-threshold
requalification and bounded mapped-navigation profiling. It did not produce a
release candidate. A larger instance, a raised candidate ceiling, weaker gates
or silent segment omission remain rejected remediations.

File-backed navigation now attempts a read-only mapping of the immutable vector
section for each search. One process-wide 512 MiB admission bound limits active
mapped vector sections; searches that cannot obtain mapping admission immediately
retain the existing `ReadAt` path rather than waiting, exceeding the ceiling or
losing cancellation responsiveness. Mapping never changes artifact-local scores
into public score authority. A development-only 2,000 × 768 comparison on Apple
ARM64 measured approximately `1.59–1.61 ms/op` for bounded mapped search versus
`2.24–2.27 ms/op` for `ReadAt`; this is directional profiling evidence, not a
release latency claim.

A second clean native ARM64 diagnostic is recorded in
[`baselines/phase6h8-progressive-fanout-diagnostic-arm64.json`](baselines/phase6h8-progressive-fanout-diagnostic-arm64.json).
It built the million-vector aggregate once and evaluated seven deterministic
combinations of probe effort 64/128/200, deepening 8/12 segments and exact-filter
thresholds 2,048/10,000. Progressive execution eliminated all truncation, but no
strategy passed recall or latency:

- the two best-recall strategies deepened twelve segments after effort-200
  probes and reached only `0.684 / 0.633 / 0.625 / 1.000` recall; thresholds
  2,048 and 10,000 produced identical results;
- the best-latency strategy used effort-64 probes and eight deepened segments,
  but still recorded `89.199472 ms` p95 with recall only
  `0.399 / 0.383 / 0.363 / 1.000`;
- the deterministic 1% population exceeded 10,000 candidates, so the maximum
  accepted exact-filter threshold did not convert that filter to exact;
- all seven strategies preserved the 500,000-candidate ceiling and recorded zero
  truncation, proving that the remaining failure is quality/latency rather than
  silent budget exhaustion.

Independent-segment score routing is therefore rejected as the release
correction. The approved next checkpoint is
[`phase-6h8-global-navigation-feasibility-plan.md`](phase-6h8-global-navigation-feasibility-plan.md): one logically global HNSW topology, compact deterministic navigation
representations, bounded physical capture/build units and one execution-wide
frontier. The topology and any projected or quantized navigation values remain
replica-local, checksummed, atomically fenced, admission-bounded and
navigation-only until authoritative Float32 reranking.

The first 6H.8A implementation step now pins deterministic projected Float32
and signed-int8 navigation fixtures and adds bounded exact-range/progressive
selection coverage oracles to controlled evidence. They are qualification-only;
serving behavior and physical formats remain unchanged.

The qualification-only packed builder now streams strictly ordered identities
into contiguous IDs, levels, offsets, navigation codes and bounded adjacency,
and its single search source traverses cross-range edges under one candidate
ledger. Float32 and signed-int8 topology digests, all metrics, eligibility,
cancellation and hard-budget behavior are pinned in source tests. Serving and
physical formats remain unchanged.

The initial 100,000-vector stress screen rejected projected signed-int8,
projected Float32 and the full-dimensional Float32 control. The best compact
result reached only `0.667 / 0.516 / 0.368 / 1.000` recall@10 at effort 4,096;
the full-dimensional control reached `0.688 / 0.664 / 0.588 / 1.000` at effort
1,600 and cannot satisfy million-vector admission. A topology-equivalence test
rules out packed-array divergence from the existing object graph.

The final full-dimensional topology review also failed. An upper-layer beam of
64 with `M=16`, `M0=32`, `efConstruction=200` reached only `0.695 / 0.668 /
0.589 / 1.000` recall@10 at effort 1,600. The denser `M=32`, `M0=64`,
`efConstruction=400` upper bound improved to `0.946 / 0.903 / 0.857 / 1.000`,
but unfiltered p95 rose to `63.696625 ms`. No effort met the 0.98 advancement
recall and 25 ms p95 gates; the dense best-recall effort also failed the 50 ms
release gate. Zero truncation, candidate bounds and 100,000-vector memory
admission were preserved. The evidence is pinned in
[`baselines/phase6h8a-global-hnsw-topology-upper-bounds-arm64.json`](baselines/phase6h8a-global-hnsw-topology-upper-bounds-arm64.json).

Exit: not achieved. No HNSW candidate advances, representative HNSW runs are
stopped as dominated, and no repeated HNSW release test is authorized. Under
the unchanged gates, HNSW is rejected for the random high-dimensional
inner-product stress contract. The next review must compare a different ANN
family under an explicit Technical Design Baseline amendment.

## Acceptance gates

Phase 6H is complete only when all applicable gates pass:

- 100% exact/reference/security/corruption tests;
- recall@10 at least 0.95 on every accepted representative manifest;
- the random million-vector stress gate passes, or an explicit Technical Design
  Baseline amendment records a reviewed reclassification;
- warm ANN discovery p95 remains below 50 ms at the accepted release scope;
- every public candidate is authoritatively reranked;
- segment construction remains within the admitted memory ceiling and records
  measured peak memory;
- candidate, deadline and concurrency ceilings are never exceeded silently;
- no incomplete aggregate generation becomes serving;
- restart, corruption, leadership change and predecessor pinning preserve
  availability or fail explicitly;
- current erasure/revocation prevents traversal and publication;
- `EXACT`, fine-grained security and read-write preflight behavior remain
  unchanged;
- ARM64 and AMD64 controlled reports record exact clean-source provenance;
- Mycel Lab qualification passes redaction and bounded-output checks;
- adaptive production defaults remain disabled until the review explicitly
  accepts them.

## Rollout and rollback

- New topology and segment formats are replica-local and rebuildable. No
  authoritative-data migration is required.
- Build new-format generations beside the serving predecessor.
- Activate only after aggregate validation and existing readiness checks.
- Retain the predecessor for pins and immediate rollback.
- A failed, cancelled or fenced replacement leaves the predecessor serving.
- Disabling adaptive policy or the new builder requires no logical-version
  rollback; explicit incompatible HNSW-only requests fail clearly if no serving
  compatible generation exists.
- Version-1 artifacts remain readable until replacement and safe reclamation.

## Cross-repository impact

Initial work is daemon- and Lab-local. The existing public `M` and
`efConstruction` contract is sufficient if `M0` and segmentation remain derived
physical policy. If qualification requires a new caller-visible immutable
construction field, public sequencing resumes strictly as:

`mycel-api` → daemon → Go SDK → Rust SDK → Console → Mycel Lab.

Generated protobuf and SDK output must be regenerated from the published API
source and never hand-edited.

## Review checkpoints

1. **Dataset review** — approve representative/stress classifications, licenses,
   fixed queries and exact ground truth.
2. **Topology review** — approve `M0`, diversified selection, connectivity repair
   and format-version behavior.
3. **Segmentation review** — approve deterministic boundaries, atomic aggregate
   publication and memory accounting.
4. **Tuning review** — select configurations that advance from 100,000 to one
   million vectors.
5. **Policy review** — accept or reject adaptive thresholds; no automatic wiring
   before this decision.
6. **Exit review** — review ARM64, AMD64, security, recovery and Lab evidence
   before approving Phase 6 and beginning Phase 7.
