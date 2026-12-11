# Phase 6H.8A global HNSW navigation feasibility plan

Status: HNSW feasibility rejected for the random high-dimensional inner-product stress contract — projected, quantized, greedy full-dimensional, bounded upper-layer-beam and final dense-topology controls all missed the 0.98 advancement gate; representative HNSW runs, storage integration and another million-vector HNSW run remain blocked pending an explicit ANN-family design review

Prepared: 2026-12-09

Authority: [`docs/design/semantic-refactoring.md`](../../../design/semantic-refactoring.md), Technical Design Baseline 2.1, especially sections 6, 7, 9, 10, 18, 19, 27, 31 and 32, plus ADR-SR-005/006/007/011/012

Parent plans: [`phase-6-approximate-vector-acceleration-implementation-plan.md`](phase-6-approximate-vector-acceleration-implementation-plan.md) and [`phase-6h-hnsw-quality-scale-implementation-plan.md`](phase-6h-hnsw-quality-scale-implementation-plan.md)

Evidence: [`baselines/phase6h8-million-vector-release-arm64.json`](baselines/phase6h8-million-vector-release-arm64.json), [`baselines/phase6h8-progressive-fanout-diagnostic-arm64.json`](baselines/phase6h8-progressive-fanout-diagnostic-arm64.json), [`baselines/phase6h8a-global-navigation-feasibility-fixtures.json`](baselines/phase6h8a-global-navigation-feasibility-fixtures.json), [`baselines/phase6h8a-packed-global-navigation-source.json`](baselines/phase6h8a-packed-global-navigation-source.json), [`baselines/phase6h8a-global-navigation-100k-stress-matrix-arm64.json`](baselines/phase6h8a-global-navigation-100k-stress-matrix-arm64.json) and [`baselines/phase6h8a-global-hnsw-topology-upper-bounds-arm64.json`](baselines/phase6h8a-global-hnsw-topology-upper-bounds-arm64.json)

## Purpose

This checkpoint defines the next bounded corrective direction after both equal
fan-out and progressive independent-segment routing failed the native ARM64
million-vector stress gate. It authorizes implementation of a feasibility path,
not a production default.

The evaluated direction was one logically global HNSW navigation topology whose
edges may cross physical vector-capture boundaries. Authoritative vectors remain
in the existing canonical Float32 store. The global topology uses only
replica-local rebuildable navigation representations and produces candidate
identities that are authoritatively rescored before any public processing.

This checkpoint did not choose a projection dimension, encoding or search
effort in advance. The completed evidence selected none.

## Failure model being corrected

The current aggregate contains forty independent 25,000-entry HNSW graphs. The
million-vector evidence establishes two incompatible outcomes:

- searching every graph deeply exhausts the 500,000-candidate ceiling, truncates
  every non-exact cold search and exceeds the 50 ms p95 gate; and
- probing every graph and deepening only eight or twelve removes truncation, but
  the best unfiltered recall falls to 0.684 and the best p95 remains 89.199472
  ms in a different strategy.

Identity-ordered segments are not semantic partitions. On the random stress
population, the true global nearest neighbors are distributed across many
segments and shallow local maxima are not a reliable routing oracle. More probe
work approaches the rejected full-fan-out cost; less probe work loses the
segments containing the true Top-K.

The correction must therefore remove segment choice from the query hot path. A
single global frontier must allocate work according to graph connectivity and
query score rather than equal per-segment allowances or segment-level guesses.

## Evaluated feasibility architecture

### One logical graph

A serving global-navigation generation has one ordered node identity space, one
entry point, one hierarchy and adjacency that may cross every physical capture
or storage boundary. Query execution performs one HNSW search over that logical
graph and one execution-wide candidate budget.

Physical segmentation remains permitted for:

- bounded authoritative vector capture;
- temporary construction input;
- artifact writing and checksum calculation;
- restartable build checkpoints; and
- file lifecycle and recovery.

Physical segmentation must not create isolated search graphs in the selected
serving design. A segment ordinal is storage metadata, not a routing decision.

### Companion navigation artifact

The first serving integration, if feasibility passes, adds a checksummed global
navigation companion to the existing atomic generation aggregate. The companion
contains only rebuildable navigation data:

- generation, version, partition, revision, security-population and
  configuration bindings;
- sorted logical embedding identities and stable global node ordinals;
- the deterministic navigation-transform contract and encoding metadata;
- encoded navigation vectors and any required bounded scale values;
- node levels, one global entry point and global adjacency; and
- independent section and whole-artifact checksums.

The physical magic and exact byte layout are implementation-local details to be
fixed with format tests. The compatibility contract is fixed now:

- existing `MYCLHNW1` versions 1–3 remain readable;
- a generation requiring global navigation is not partially served through its
  old independent segments when the companion is missing, corrupt or
  incompatible;
- aggregate publication occurs only after every required segment and the global
  companion validate against one common contract;
- an invalid replacement leaves its predecessor serving;
- exact identity enumeration may use any validated complete identity section,
  but `EXACT` never performs graph navigation; and
- rollback removes or stops selecting the new physical generation without any
  authoritative-data migration.

A later accepted format may eliminate duplicated full-dimensional search copies
from HNSW segment artifacts. That storage reduction is not required for the
initial feasibility implementation and must not be combined with the first
serving change if it obscures rollback or compatibility evidence.

### Compact navigation representation

The feasibility matrix may evaluate deterministic projection and quantization
because navigation values are not score authority. Initial candidates are:

- full-dimensional Float32 navigation as a quality control where bounded;
- deterministic projected Float32 navigation at 64, 128, 192 and 256
  dimensions; and
- deterministic projected signed-int8 navigation at 128, 192 and 256
  dimensions with bounded persisted scale metadata.

Projection generation must be reproducible from immutable physical
configuration. It must use a canonical accumulation and rounding order so equal
inputs and configuration produce equal navigation bytes on AMD64 and ARM64. It
must not use source text, query text, credentials, wall-clock randomness or
replica-local secret state.

Integer navigation dot products use bounded exact integer accumulation before a
deterministic scale conversion. Architecture-specific NEON or AVX2 kernels may
accelerate navigation only when they match the portable navigation ordering and
candidate contract. They do not replace canonical authoritative scoring.

No projection or quantization candidate is selected unless exact Float32 ground
truth confirms the required recall on stress and representative datasets.

## Authority, accuracy and security invariants

The following remain unchanged:

- canonical little-endian Float32 bytes are the only vector authority;
- every public ANN candidate is reread and rescored through authoritative
  numerical code before thresholding, aggregation, ordering or publication;
- projected, quantized or graph-local scores are navigation evidence only and
  are never emitted as public scores;
- `EXACT` never performs HNSW search or claims projected navigation work;
- one generation contains one certified homogeneous security population;
- authorization, current security revision, revocation and erasure are enforced
  before unsafe traversal, before authoritative scoring and before publication;
- mixed or fine-grained populations stay on authorized-first exact behavior or
  fail closed;
- source values, raw vectors, query text, credentials, local paths and tokens do
  not enter diagnostics or artifacts; and
- global navigation remains replica-local, rebuildable and outside deterministic
  Raft apply.

The global search must retain context cancellation and deadline checks during
entry-point resolution, upper-layer descent, frontier expansion, candidate
extraction and authoritative reranking.

## Candidate and memory accounting

The existing hard ceilings are unchanged:

- at most 500,000 examined ANN candidates or scored vectors per execution;
- at most 512 MiB admitted construction working memory;
- at most 512 MiB admitted retrieval and mapped-navigation memory;
- at most 2 GiB vector bytes and 30 seconds wait; and
- at most eight ANN workers where parallel I/O or scoring is used.

One logical search owns one candidate ledger. It does not reserve a fixed share
per former segment. Repeated visits to one node must not bypass accounting; the
implementation should cache a node's navigation score within one execution when
that can be done inside the admitted memory bound.

The compact builder must avoid the current per-node vector and adjacency slice
overhead. It should use packed IDs, levels, bounded adjacency slots or offsets,
and an external or mapped navigation-vector source. Construction may stream at
most the configured capture chunk of authoritative vectors at a time, compute
navigation bytes, release the full-dimensional input, and then build against the
bounded navigation representation.

For one million nodes, 256-dimensional signed-int8 navigation is the upper
initial feasibility point. Its approximate raw working components are:

- 256,000,000 bytes of navigation codes;
- 4,000,000 bytes of per-vector scale values if required;
- 16,000,000 bytes of UUID identities;
- 128,000,000 bytes for fixed level-zero `M0=32` adjacency;
- approximately 5,000,000 bytes for expected upper-level adjacency at `M=16`;
- bounded levels, offsets, checksums and construction workspace.

These estimates do not constitute admission. Measured peak heap, mapped bytes,
RSS/system memory and scheduler-accounted memory must all be recorded. A
candidate is rejected before release-scale testing if it cannot remain within
the existing 512 MiB policies without excluding required accounting.

## Search execution

The selected serving path, if qualified, is:

1. resolve and validate one complete global-navigation generation;
2. transform the query into the generation's navigation representation;
3. execute one bounded global HNSW traversal under current security checks;
4. return only candidate identities and internal navigation evidence;
5. merge Flat and pending exact coverage under the existing coverage policy;
6. reread each surviving candidate from authoritative Float32 storage;
7. recheck current security and erasure;
8. apply the authoritative metric, threshold, entity aggregation and stable
   Top-K ordering; and
9. publish requested/achieved policy, candidate, truncation and revision
   evidence without navigation values or unauthorized population statistics.

Search may use bounded worker parallelism for vector scoring or I/O, but graph
frontier semantics and candidate accounting remain logically single and
deterministic. Mapping admission should schedule work so an admitted navigation
artifact is reused rather than intentionally forcing per-candidate `ReadAt`
fallback. Immediate bounded fallback remains required when mapping is genuinely
unavailable.

## Feasibility matrix

Before storage integration or another million-vector run, a controlled
100,000 × 768 matrix must compare:

- the current four independent 25,000-entry graphs;
- global full-dimensional navigation where the development admission permits;
- projected Float32 navigation at 64, 128, 192 and 256 dimensions;
- projected signed-int8 navigation at 128, 192 and 256 dimensions;
- search effort 200, 400, 800 and 1,600, with 3,200 or 4,096 only when a lower
  effort leaves sufficient candidate and latency headroom; and
- portable and architecture-specific navigation kernels where available.

The matrix must report:

- recall@1, recall@10 and recall@100 against fixed exact Top-100 ground truth;
- all four release selectivities;
- candidates examined, unique nodes scored and truncation;
- p50/p95/p99 discovery and authoritative-rerank latency;
- transform, build, artifact-write and validation duration;
- artifact and mapped-navigation bytes;
- peak heap, RSS/system memory and scheduler admission;
- deterministic artifact and result digests; and
- redaction and bounded-output results.

The harness must additionally report two diagnostic oracles:

- how many physical identity ranges contain each exact Top-10; and
- how many exact Top-10 ranges the rejected progressive selector chose.

These diagnostics explain the prior failure but do not become serving routing
metadata.

A candidate advances beyond 100,000 vectors only when:

- recall@10 is at least 0.98 at every selectivity, providing scale headroom above
  the unchanged 0.95 release gate;
- no search truncates;
- build and mapped-navigation admission remain within 512 MiB;
- candidate work and latency show substantial headroom rather than merely
  touching the 500,000 and 50 ms release ceilings;
- stress, manifold and clustered results do not show a metric-specific quality
  regression; and
- authoritative Top-K and security/reference tests remain exact.

Development-host latency is directional only. A finalist still requires clean
native ARM64 and AMD64 evidence.

## Rejection and fallback decisions

The following are not accepted corrections:

- raising the 500,000-candidate or 512 MiB ceilings;
- selecting a larger host as the quality fix;
- weakening recall, latency, zero-truncation or security gates;
- silently omitting a physical range;
- treating a centroid or small representative-only router as equivalent to one
  global topology on the random stress population;
- returning projected or quantized scores publicly;
- enabling production adaptive defaults from 100,000-vector evidence; or
- combining the first global-navigation serving change with unrelated adaptive,
  API or authoritative-storage migrations.

If no compact global candidate reaches the 100,000-vector advancement gates,
the million-vector release run remains blocked. The next review must choose
between a full-dimensional external/paged global builder, a different compact
navigation representation within HNSW, or an explicit Technical Design Baseline
amendment. It must not fall back to more independent-segment fan-out tuning.

## Implementation checkpoint

The first delivery step is complete without changing serving behavior:

- a deterministic signed-Hadamard projection candidate uses immutable
  configuration-derived signs and sampled coordinates, canonical Float64
  accumulation and one Float32 rounding step;
- a symmetric signed-int8 candidate uses a persisted Float32 scale, bounded
  `[-127, 127]` codes and exact integer dot accumulation before deterministic
  scale conversion;
- cross-architecture golden fixtures pin projection coordinates, signs,
  projected bytes, quantized bytes and scale;
- the controlled parameter matrix now reports bounded histograms of how many
  physical identity ranges contain each exact Top-10; and
- the rejected progressive diagnostic now reports how many exact Top-10 items
  and ranges its deepened segment set selected.

The second delivery step is also complete behind controlled tests only:

- a streaming builder accepts strictly ordered identities and immediately packs
  navigation values rather than retaining per-node vector slices;
- identities, levels, offsets and all level adjacency use contiguous arrays with
  fixed bounded `M0`/`M` slots and UInt32 global node ordinals;
- Float32 and signed-int8 navigation sources share one logically global graph,
  entry point, hierarchy and execution-wide search frontier;
- level-zero repair and validation preserve bounded reachability without
  creating isolated physical-range graphs;
- unit fixtures pin deterministic topology digests for both encodings and prove
  cross-range edges, all three metrics, eligibility, cancellation and the hard
  candidate budget; and
- the builder and search source remain unexported from the HNSW subsystem and
  have no storage, read-view, retrieval-policy or daemon composition path.

The third delivery source checkpoint is ready for controlled execution:

- an environment-gated runner builds one selected 100,000-entry global graph at
  a time and compares it with the frozen four-by-25,000 independent baseline;
- the approved Float32 and signed-int8 dimension sets and efforts are validated
  before build, while the candidate and 512 MiB ceilings remain fixed;
- recall@1, recall@10 and recall@100, transform/discovery/rerank latency,
  examined candidates, unique nodes, authoritative vectors scored, truncation,
  deterministic graph/result digests and memory admission are emitted as one
  bounded JSON record;
- the 0.1% population uses a qualification-only exact threshold of 256 while
  the 1% population remains on global ANN, preserving a filtered scale signal;
- an effort advances only with recall@10 at least 0.98 for every selectivity,
  zero truncation, p95 below 25 ms, fewer than 250,000 candidates and scored
  vectors per search, and admitted graph plus workspace below 512 MiB; and
- Mycel Lab scenario `SR-ANN-GLOBAL-MATRIX-001` records the initial
  256-dimensional signed-int8 stress candidate under clean-source and redaction
  checks.

The runner also reports unique nodes separately without weakening the existing
candidate ledger: repeated score operations remain charged against the hard
execution budget.

The first development ARM64 stress screen is complete and rejected every tested
candidate:

- 256-dimensional signed-int8 reached recall@10 of only `0.667 / 0.516 /
  0.368 / 1.000` at effort 4,096; unfiltered p95 was `25.788876 ms`;
- 256-dimensional projected Float32 reached only `0.427 / 0.299 / 0.198 /
  1.000` at effort 1,600, showing signed-int8 quantization was not the primary
  quality loss;
- the full-dimensional Float32 control improved to `0.688 / 0.664 / 0.588 /
  1.000` at effort 1,600, but unfiltered p95 was `40.655875 ms` and the
  representation cannot meet million-vector admission; and
- every run preserved zero truncation and the unchanged candidate ceiling.

A direct topology-equivalence test proves the packed Float32 graph has the same
entry point, levels and adjacency as the existing object graph under equal
configuration. The full-dimensional failure is therefore not explained by a
packing-specific topology defect. The single global `M=16`, `M0=32`,
`efConstruction=200` graph itself lacks sufficient random-inner-product
navigability at the bounded efforts, while oblivious 256-dimensional projection
adds further quality loss.

Smaller projections and representative datasets were not run because the
largest compact candidate already failed the stress gate by a wide margin. The
results and redaction-checked evidence are pinned in
[`baselines/phase6h8a-global-navigation-100k-stress-matrix-arm64.json`](baselines/phase6h8a-global-navigation-100k-stress-matrix-arm64.json).

The approved corrective review completed both topology upper bounds rather
than starting another representation sweep:

1. full-dimensional Float32 with `M=16`, `M0=32`, `efConstruction=200` and an
   upper-layer beam of 64 reached recall@10 of only `0.695 / 0.668 / 0.589 /
   1.000` at effort 1,600. Unfiltered p95 was `40.704666 ms`; and
2. the final full-dimensional `M=32`, `M0=64`, `efConstruction=400`,
   upper-layer-beam-64 control reached `0.946 / 0.903 / 0.857 / 1.000` at effort
   1,600, but unfiltered p95 was `63.696625 ms`.

Both controls preserved zero truncation, the 500,000-candidate ceiling and
100,000-vector working-memory admission. Neither produced a qualified effort.
The dense control missed the 0.98 advancement recall gate at every ANN-served
selectivity and exceeded even the 50 ms release latency gate at its best-recall
effort. Its effort-800 p95 was already `41.405042 ms` with unfiltered recall
only `0.784`, so greater effort is latency-dominated and was not run.

The upper beam remains qualification-only, capped at 128, and does not create
multiple entry points or serving policy. The full-dimensional controls are
quality upper bounds, not million-vector memory candidates. Because
full-dimensional Float32 navigation under the final tested HNSW density still fails,
further projection or quantization cannot be selected as the corrective quality
mechanism. HNSW is rejected for this stress contract under the unchanged gates.

These helpers are qualification-only. No serving reader, physical format or
production default selects them. Clean-source contract evidence for the first
checkpoint is pinned in
[`baselines/phase6h8a-global-navigation-feasibility-fixtures.json`](baselines/phase6h8a-global-navigation-feasibility-fixtures.json). The clean packed-builder/search-source checkpoint is pinned in
[`baselines/phase6h8a-packed-global-navigation-source.json`](baselines/phase6h8a-packed-global-navigation-source.json).

## Delivery sequence

1. **Complete:** add diagnostic segment-coverage oracles and deterministic
   projection/encoding unit fixtures without changing serving behavior.
2. **Complete:** add a packed global builder and search source behind controlled
   tests only.
3. **Stress screen complete and failed:** run and record the bounded 100,000-vector stress matrix; stop dominated smaller/representative runs after the 256-dimensional and full-dimensional controls miss the gate.
4. **Corrective review complete and failed:** the full-dimensional bounded upper-layer-beam and final denser-topology controls both missed the gate; no HNSW navigation dimension, encoding or topology advances.
5. **Replacement-family review advanced:** Technical Design Baseline 2.1 is accepted; Vamana failed, IVF-Flat passed routing but failed scan latency, and residual IVF-PQ passed every 100,000-vector advancement gate at `nprobe=160`.
6. **Complete:** define and validate the replacement candidate's checksummed `MYCLIVP1` companion format and recovery contract while preserving HNSW versions 1–3 and predecessor rollback.
7. **Augmented-L2 screen failed:** 1,024 lists still missed recall while examining 95.789% of the 100k population. Run one final deterministic spherical inner-product routing control.
8. Only if that control passes candidate-fraction, recall and latency gates, run one fresh cold native ARM64 million-vector stress qualification.
9. Only on success add opt-in retrieval integration, current-security traversal coverage and serving corruption/restart tests, followed by representative datasets, repeated ARM64, native AMD64 and approved operational qualification.

Each step must leave the existing source tests functional. Production `New()`
and adaptive policy remain conservative until the Phase 6 exit review.

## Cross-repository impact

The feasibility implementation is daemon-local initially. Mycel Lab changes are
required when the controlled matrix and release runner are extended. No public
API, Go SDK, Rust SDK or Console change is planned because projection, encoding,
global node ordinals and companion files are replica-local physical details.

If implementation later requires a caller-visible immutable construction field,
public sequencing resumes strictly as `mycel-api` → daemon → Go SDK → Rust SDK →
Console → Mycel Lab. Generated output is never hand-edited.

## Exit and rollback

This HNSW feasibility plan exits with a rejection: no tested bounded global
HNSW candidate passed the 100,000-vector advancement gate, so no HNSW finalist
is authorized for a cold million-vector rerun or serving integration. Phase 6
remains open. A replacement ANN family requires an explicit Technical Design
Baseline amendment and must pass the same 100,000-vector and cold million-vector
gates before adaptive production defaults can be considered.

Rollback is physical: stop selecting or building the new generation, retain or
reactivate the validated predecessor, and reclaim the failed companion only
after pins permit. No logical index version, authoritative vector or Raft
migration is reversed.
