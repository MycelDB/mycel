# Phase 6H.8B ANN-family design review

Status: Phase 6H.8B exhausted without a million-vector finalist — Vamana failed the 100k gate; IVF-PQ passed 100k latency/recall and format checks, but augmented-L2 routing required 95.789% of the population and spherical routing reached only 0.479 recall at 25.3% work, so no cold million-vector run or serving advancement is authorized

Prepared: 2026-12-11

Authority: [`docs/design/semantic-refactoring.md`](../../../design/semantic-refactoring.md), Technical Design Baseline 2.1 and ADR-SR-013, plus the unchanged Phase 6 security, score-authority, coverage, memory, candidate and release gates

Predecessor: [`phase-6h8-global-navigation-feasibility-plan.md`](phase-6h8-global-navigation-feasibility-plan.md)

Evidence: [`baselines/phase6h8a-global-navigation-100k-stress-matrix-arm64.json`](baselines/phase6h8a-global-navigation-100k-stress-matrix-arm64.json), [`baselines/phase6h8a-global-hnsw-topology-upper-bounds-arm64.json`](baselines/phase6h8a-global-hnsw-topology-upper-bounds-arm64.json) and [`baselines/phase6h8b-vamana-100k-stress-upper-bounds-arm64.json`](baselines/phase6h8b-vamana-100k-stress-upper-bounds-arm64.json)

## Decision required

Select the next qualification-only ANN family for large homogeneous vector
populations. Do not add another HNSW representation or search-effort sweep.

The recommended order is:

1. a deterministic Vamana/DiskANN-style single global graph as the primary
   candidate; and
2. IVF-PQ as the bounded comparator and fallback.

No replacement family becomes a serving default, public API contract or
physical format until it passes the 100,000-vector stress gate and receives a
separate serving-integration review.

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
require probing many lists. The first IVF diagnostic therefore retains
full-dimensional Float32 vectors inside lists and exact navigation scores. This
is a routing-quality upper bound, not a memory candidate. PQ training is permitted only if this upper bound proves that coarse routing
can pass recall with bounded candidate work and zero truncation. Full-dimensional
scan latency is measured separately because compact codes are intended to remove
that exact cost. IVF is rejected before PQ if routing recall or candidate work
fails, or after PQ if the compact scan still misses any unchanged gate.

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

## Accepted Technical Design Baseline amendment

Technical Design Baseline 2.1 amends Baseline 2.0 only as follows:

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

1. **Complete:** accept the bounded Technical Design Baseline 2.1 amendment.
2. **Complete:** add qualification-only deterministic full-dimensional Vamana
   construction, search and source tests without storage or serving integration.
3. **Initial upper bound complete and failed:** `R=64`, construction `L=200`,
   alpha `1.2` and two passes reached at best `0.924 / 0.883 / 0.843 / 1.000`
   recall@10 at search effort 1,600.
4. **Final Vamana upper bound complete and failed:** construction `L=400`
   reached `0.938 / 0.910 / 0.875 / 1.000` at effort 1,600 with
   `54.756416 ms` unfiltered p95. Effort 400 met the 25 ms latency gate but
   reached only `0.574 / 0.484 / 0.390 / 1.000`. Compressed Vamana and further
   graph sweeps are blocked.
5. **Complete; routing passed and full-dimensional latency failed:** IVF-Flat
   with 256 lists reached recall@10 `0.998 / 0.999 / 0.986 / 1.000` by
   `nprobe=192`, with zero truncation and at most 99,443 examined vectors, but
   p95 was `72.657041 / 70.226625 / 70.193625 / 0.074917 ms`. This proves
   routing quality while rejecting full-dimensional IVF-Flat advancement.
6. **Complete and passed:** residual IVF-PQ with 96 subquantizers and candidate
   limit 3,200 qualified at `nprobe=160`, `192` and `224`. The lowest qualified
   effort reached recall@10 `0.988 / 0.992 / 0.987 / 1.000`, unfiltered p95
   `12.148833 ms`, at most 98,665 examined vectors and zero truncation.
7. **Complete and passed:** the million-vector resident graph plus admitted
   workspace projects to `147,129,348` bytes, below 512 MiB.
8. **Complete and passed:** define and validate the checksummed `MYCLIVP1`
   companion format, aggregate binding and fail-closed recovery contract without
   serving integration.
9. **Augmented-L2 scale screen complete and failed:** 1,024 lists at
   `nprobe=512` reached only `0.964 / 0.971 / 0.977 / 1.000` recall while
   examining up to 95,789 of 100,000 vectors. This cannot satisfy the
   million-vector hard ledger by linear projection.
10. **Complete and failed:** deterministic spherical inner-product routing made
    list populations balanced, but at `nprobe=256` examined 25,328 vectors and
    reached only `0.479 / 0.432 / 0.384 / 1.000` recall. Quality tracked probe
    fraction rather than semantic locality.
11. **Blocked:** no cold million-vector, serving, representative, repeated ARM64,
    AMD64 or destructive operational qualification is authorized. Return to an
    explicit ANN architecture review without weakening any gate.

## Source checkpoint

`internal/index/vamana` now contains a qualification-only packed Float32 graph:

- strictly ordered stable UUID identities and contiguous vectors, norms,
  adjacency, degree and mandatory-connectivity arrays;
- deterministic medoid selection, construction permutation, bounded random
  initialization, greedy candidate collection and two-pass robust pruning;
- bounded batch reverse-edge insertion and one protected deterministic cycle so
  every node remains reachable from the single entry point;
- direct inner-product, cosine and squared-L2 navigation, current-authorization
  exclusion before traversal/scoring, eligibility filtering, cancellation and
  one execution-wide hard candidate ledger;
- pre-reservation and post-build 512 MiB qualification admission; and
- deterministic topology digests plus bounded configuration, reachability,
  authorization, eligibility, cancellation and candidate-budget tests.

Search workspaces are reused through a concurrency-safe pool so repeated
qualification searches do not allocate a population-sized visited array on the
measured hot path. This optimization does not change graph topology, candidate
ordering, accounting or serving behavior.

The environment-gated Vamana matrix runner records clean provenance, exact
Top-100 recall@1/10/100 at every selectivity, discovery/rerank latency, examined
and unique candidates, authoritative vectors scored, truncation, build/memory
measurements and deterministic graph/result digests. It publishes only bounded
JSON evidence and never vectors or query values.

`internal/index/ivf` adds the qualification-only routing upper bound:

- deterministic bounded-sample coarse-centroid training with fixed initialization,
  Float64 accumulation, one Float32 serialization step and explicit empty-list
  recovery;
- augmented-L2 routing for inner product, preserving exact inner-product order
  before coarse approximation;
- in-place deterministic list packing so full-dimensional navigation scans are
  contiguous without a second population-sized vector copy;
- exact Float32 navigation scoring inside selected lists, one execution-wide
  candidate ledger, authorization before scoring, eligibility filtering,
  cancellation and deterministic identity tie-breaking;
- fixed 512 MiB admission and explicit rejection of the full-dimensional
  million-vector form; and
- a controlled matrix over `nprobe` that records list populations, routing
  recall, contiguous-scan latency, candidate work, authoritative reranking and
  deterministic centroid/list/result digests.

The controlled 100,000-vector run is pinned in
`baselines/phase6h8b-ivf-flat-100k-stress-upper-bound-arm64.json`. It found
strongly imbalanced MIPS lists, but `nprobe=192` still passed recall@10 at every
selectivity with zero truncation and fewer than 100,000 examined vectors. Its
roughly 70–73 ms p95 full-dimensional scans failed the latency gate.

This IVF-Flat representation remains a routing upper bound, not a serving
candidate. The evidence now authorizes deterministic compact PQ qualification
because routing quality and candidate work passed; it does not authorize a
format, million-vector run or serving integration.

The source-only IVF-PQ checkpoint adds deterministic residual product
quantization over that exact coarse-routing contract:

- 256 codewords per subquantizer, deterministic bounded-sample initialization,
  Float64 accumulation and one Float32 codebook serialization step;
- deterministic empty-codeword recovery, byte codes and immutable codebook/code
  digests;
- ADC inner-product navigation that adds coarse-centroid and residual-code
  contributions, while every published candidate is still reranked from
  authoritative Float32 vectors;
- authorization before candidate charging or approximate scoring, bounded
  eligibility filtering, cancellation and one execution-wide candidate ledger;
- final resident-memory and million-vector projections under the unchanged
  512 MiB admission ceiling; and
- a controlled `nprobe` matrix recording coarse/PQ build time, recall, latency,
  candidate work, memory and deterministic result provenance.

The passing evidence is pinned in
`baselines/phase6h8b-ivf-pq-100k-stress-advancement-arm64.json`. `nprobe=160`
is the provisional lowest-effort finalist; it is runtime qualification policy,
not immutable logical-index structure. The immutable candidate structure is the
256-list augmented-L2 coarse routing contract plus 96 residual-PQ byte codes,
with authoritative Float32 reranking.

The qualification-only `MYCLIVP1` version-1 companion format serializes an
explicit little-endian header, immutable construction fields, aggregate binding,
list offsets, identities, routing centroids, codebooks and byte codes followed
by one SHA-256 trailer. Writes use a same-directory temporary file, file sync,
atomic rename and directory sync. The reader validates exact lengths, version,
flags, binding, shape, finite values, list ordering, identity uniqueness,
checksum and transient/final memory admission before returning a complete graph;
missing, truncated, corrupt, incompatible or unexpected files fail closed. The
passing recovery evidence is pinned in
`baselines/phase6h8b-ivf-pq-format-validation.json`. This format is not connected
to serving readers or manifests yet.

A compact deterministic builder now reproduces the two-stage 100k graph digest
without retaining a second full-dimensional vector population. It trains coarse
centroids and residual codebooks from bounded samples, streams assignment and
encoding into packed identities and byte codes, and admits the projected
million-vector construction below 512 MiB. This removes the construction-memory
blocker but does not itself prove million-vector candidate work or latency.

The first compact scale screen is pinned in
`baselines/phase6h8b-ivf-pq-1024-list-scale-screen-arm64.json`. Increasing the
augmented-L2 coarse vocabulary from 256 to 1,024 lists did not create usable
routing selectivity: at 512 probes it still scanned 95.789% of the population
and missed recall. The final deterministic spherical inner-product control
retained residual-PQ codes, authoritative Float32 reranking, security filtering
and every existing gate. Its evidence is pinned in
`baselines/phase6h8b-ivf-pq-spherical-scale-upper-bound-arm64.json`; balanced
lists did not create semantic locality, and recall remained far below the gate
at candidate-ledger-safe probe fractions.

## Current authorization boundary

This review authorizes no further Vamana or IVF construction, routing,
quantization, format, million-vector or serving work. The qualification-only
source and `MYCLIVP1` tests remain as reproducible evidence, not a selected
physical family. Any next ANN candidate requires a new explicit architecture
review. Production defaults, representative data, AMD64, cloud provisioning and
destructive qualification remain blocked.
