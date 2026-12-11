# Phase 6H.8B ANN-family design review

Status: Proposed — HNSW is rejected for the random high-dimensional inner-product stress contract; Technical Design Baseline 2.0 remains authoritative until this review is accepted as an explicit amendment

Prepared: 2026-12-11

Authority: [`docs/design/semantic-refactoring.md`](../../../design/semantic-refactoring.md), Technical Design Baseline 2.0, plus the unchanged Phase 6 security, score-authority, coverage, memory, candidate and release gates

Predecessor: [`phase-6h8-global-navigation-feasibility-plan.md`](phase-6h8-global-navigation-feasibility-plan.md)

Evidence: [`baselines/phase6h8a-global-navigation-100k-stress-matrix-arm64.json`](baselines/phase6h8a-global-navigation-100k-stress-matrix-arm64.json) and [`baselines/phase6h8a-global-hnsw-topology-upper-bounds-arm64.json`](baselines/phase6h8a-global-hnsw-topology-upper-bounds-arm64.json)

## Decision required

Select the next qualification-only ANN family for large homogeneous vector
populations. Do not add another HNSW representation or search-effort sweep.

The recommended order is:

1. a deterministic Vamana/DiskANN-style single global graph as the primary
   candidate; and
2. IVF-PQ as the bounded comparator and fallback.

No replacement family becomes a serving default, public API contract or
physical format until it passes the 100,000-vector stress gate and its design is
accepted as a Technical Design Baseline amendment.

## Why HNSW no longer advances

The final 100,000 × 768 full-dimensional control used `M=32`, `M0=64`,
`efConstruction=400`, direct inner-product navigation and an upper-layer beam of
64. At effort 1,600 it reached recall@10 of `0.946 / 0.903 / 0.857 / 1.000`,
but unfiltered p95 was `63.696625 ms`. Effort 800 stayed below the release
latency ceiling but reached only `0.784 / 0.721 / 0.645 / 1.000` and already
missed the stricter 25 ms advancement latency gate.

Increasing HNSW effort is latency-dominated. Increasing density further raises
build cost, adjacency memory and traversal cost, while full-dimensional
million-vector navigation already exceeds admission. Projection and signed-int8
controls lost more recall. No bounded HNSW path demonstrated simultaneous
quality, latency and memory viability.

## Unchanged invariants

Every candidate family must preserve all existing contracts:

- canonical little-endian Float32 vectors and canonical numerical scoring remain
  authoritative;
- approximate codes, centroids, graph-local values and distances are navigation
  only;
- every public candidate is reread and authoritatively rescored before
  thresholding, aggregation, ordering or publication;
- `EXACT` never executes approximate traversal;
- one physical ANN generation contains one certified homogeneous security
  population and current revocation/erasure prevents unsafe traversal, scoring
  and publication;
- one search owns one execution-wide candidate ledger; repeated score work is
  charged and no physical range receives an independent hidden budget;
- candidates/scored vectors remain capped at 500,000, admitted construction and
  mapped-navigation work at 512 MiB, vector bytes at 2 GiB, wait at 30 seconds
  and ANN workers at eight;
- missing, corrupt or incompatible required artifacts fence the complete
  aggregate and leave the validated predecessor serving;
- physical state remains replica-local, rebuildable and outside deterministic
  Raft apply;
- deterministic bytes must be reproducible on ARM64 and AMD64 from immutable
  configuration using fixed accumulation, ordering and rounding; and
- diagnostics and artifacts contain no raw vectors, query text, source values,
  credentials, provider bodies, local paths or tokens.

## Primary candidate: Vamana/DiskANN-style graph

The primary diagnostic is one global bounded-degree Vamana graph over stable
node ordinals. The expected advantage over HNSW is a construction objective
that directly improves navigability through greedy-search candidate collection,
robust pruning and explicit graph connectivity rather than relying on a sparse
random hierarchy.

The first quality upper bound uses full-dimensional Float32 navigation at
100,000 vectors. It is qualification-only and need not satisfy million-vector
resident memory. It must test:

- degree `R` 32 and 64;
- construction/search list sizes `L` 100, 200 and 400, stopping dominated
  combinations early;
- deterministic robust-prune alpha values fixed by the review fixture;
- one deterministic medoid or equivalent entry point;
- direct metric-aware inner-product navigation;
- bounded reverse-edge insertion and deterministic tie-breaking;
- connectivity validation and targeted deterministic repair; and
- efforts that remain under the existing candidate and latency gates.

If no full-dimensional Vamana upper bound reaches recall@10 `0.98` at every
selectivity with zero truncation and p95 below `25 ms`, compressed Vamana and a
million-vector run remain blocked.

If the quality upper bound passes, evaluate deterministic compact navigation in
this order:

1. full-dimensional scalar quantization with a fixed, persisted encoding
   contract; then
2. deterministic product quantization or residual product quantization.

Codebooks require immutable training-population identity, deterministic sample
selection, initialization, assignment, accumulation, empty-cluster handling,
rounding and serialization. Architecture-specific kernels may accelerate only
when they preserve the portable ordering/candidate contract.

A million-vector candidate must include graph, compact codes, identities,
offsets, codebooks and admitted search workspace below 512 MiB. Authoritative
Float32 vectors remain external and are fetched only for bounded reranking.

## Comparator: IVF-PQ

IVF-PQ remains a required comparator because its resident memory and sequential
list access may be lower than a graph. The first controlled matrix must pin:

- deterministic coarse-centroid training and list assignment;
- `nlist` and bounded `nprobe` values selected from an approved finite matrix;
- deterministic PQ or residual-PQ codebooks;
- one global candidate ledger across all probed lists;
- eligibility-aware list scanning without disclosing unauthorized list or
  population statistics; and
- authoritative Float32 reranking of every surviving candidate.

The random stress population has weak cluster locality and filtered recall may
require probing many lists. IVF-PQ is rejected if reaching the recall gate
requires candidate work or latency near the hard ceilings, even when its memory
is lower.

## Selection matrix

The 100,000-vector stress review compares full-dimensional Vamana and IVF-PQ
before representative datasets. It records:

- recall@1, recall@10 and recall@100 for 100%, 10%, 1% and 0.1% selectivity;
- transform, routing/traversal, list/graph discovery, authoritative rerank and
  total p50/p95/p99;
- repeated operations, unique nodes or codes, candidates returned,
  authoritative vectors scored and truncation;
- build/training duration, total allocation, peak heap/system memory, admitted
  graph/code/workspace bytes and projected million-vector bytes;
- deterministic configuration, artifact and result digests;
- corruption, cancellation, security exclusion and erasure behavior; and
- clean-source provenance, bounded output and redaction.

The existing advancement gate remains recall@10 at least `0.98` at every
selectivity, zero truncation, admitted work at most 512 MiB, p95 below `25 ms`
and fewer than 250,000 candidates and scored vectors per search.

Stress-first screening stops a family after a decisive quality, latency or
memory failure. Representative manifold and clustered datasets run only after a
stress candidate advances.

## Proposed Technical Design Baseline amendment

Acceptance of this review would amend Baseline 2.0 only as follows:

- replace statements that large vector partitions use specifically HNSW with an
  approved-family policy permitting Flat plus one qualified replica-local ANN
  family per immutable logical-index version;
- require immutable ANN-family and family-specific construction configuration in
  the logical index version, while keeping runtime effort replica-local and
  bounded;
- generalize `VectorANNSearch`, read views, generation lifecycle, corruption
  fencing, recovery and evidence from HNSW-specific artifacts to an
  algorithm-tagged physical generation;
- retain `MYCLHNW1` versions 1–3 as readable predecessor formats with no
  authoritative-data migration; and
- keep all authority, security, coverage, exactness and release gates unchanged.

No API or SDK change is required for qualification-only work. A public change is
needed only if the selected ANN family must become caller-visible immutable
construction policy; public sequencing would then remain `mycel-api` → daemon →
Go SDK → Rust SDK → Console → Mycel Lab.

## Bounded delivery sequence

1. Review and accept or reject this proposed baseline amendment.
2. Add qualification-only deterministic full-dimensional Vamana construction,
   search and source tests; do not add storage or serving integration.
3. Run the bounded 100,000-vector stress upper-bound matrix.
4. If Vamana fails decisively, run the bounded IVF-PQ comparator; if both fail,
   return to architecture review rather than weakening gates.
5. If one family passes, evaluate compact navigation and projected
   million-vector admission.
6. Only then define a checksummed companion format, aggregate binding, recovery
   contract and opt-in retrieval integration.
7. Run cold native ARM64 million-vector stress evidence before representative,
   repeated ARM64, AMD64 or destructive operational qualification.

## Current authorization boundary

This document authorizes design review and source-only qualification work only
after the baseline amendment is accepted. It does not authorize a serving
reader, physical-format selection, production adaptive default, representative
run, cloud resource, million-vector run or destructive qualification.
