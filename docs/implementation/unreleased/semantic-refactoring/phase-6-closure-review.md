# Phase 6 closure review

Status: Approved for closure and deferment without a production ANN selection;
Phase 7 is authorized to begin

Authority: [Technical Design Baseline 2.1](../../../design/semantic-refactoring.md),
[ADR-SR-013 and the Phase 6 closure decision](architecture-decision-register.md),
and the unchanged Phase 6 correctness, security, recall, latency, candidate,
memory, recovery and provenance gates

## Decision

Phase 6 is closed as an exhausted qualification program rather than approved as
a production ANN release.

- Flat/exact is the only production-vetted vector index family.
- `EXACT` continues to use authoritative little-endian IEEE-754 Float32 bytes and
  never executes ANN traversal or trusts artifact-local scores.
- `AUTO` resolves to exact until an ANN family passes the complete unchanged
  qualification path.
- HNSW remains explicitly configurable for informed experimental use, but has
  no production guarantee for recall, latency, scale, recovery or upgrade
  compatibility.
- Vamana, IVF-Flat and IVF-PQ remain qualification-only implementations and are
  not connected to production serving.
- Production adaptive defaults and the benchmark-only 25,000/10,000 crossover
  remain disabled.
- No family registry, generalized schema abstraction or capability mechanism is
  introduced solely to express this status.
- Further ANN construction, routing, quantization, format or serving work
  requires a new architecture review.

This decision preserves all failed gates. It does not relabel Phase 6 as a
successful production ANN exit and does not authorize a dominated cold
million-vector run.

## Reviewed integration state

The coordinated semantic-refactoring work is merged into `develop` in dependency
order:

| Repository | `develop` merge |
|---|---|
| `mycel-api` | `31329bafe55579da9e4870b4b10cad33ef377ce2` |
| `mycel` | `4b9988b62bfb504a4882efeafcc2562466c7f2a3` |
| `mycel-go-sdk` | `82e35bb2472467031b53915555bd6aa7c8cb512b` |
| `mycel-rust-sdk` | `f1ded3169da4ff73014fdaaa9355706c15a7b4d1` |
| `mycel-console` | `09ab9d8f1628fec9d599e086634de3e97cf25996` |
| `mycel-lab` | `9e4d2e59bccfa262350980cea81da079f8c1d15a` |

All six post-merge `develop` CI runs passed. No destructive Compose, k3d,
backup/restore or cold million-vector qualification was performed during the
integration.

## Production result retained from Phases 0–5

The closure keeps the complete hardened exact stack:

- authoritative transaction, MVCC, revision and security-overlay ownership;
- immutable embedding definitions and authoritative vector storage;
- replicated logical index/version state with replica-local rebuildable physical
  generations;
- crash-safe Flat generations and exact snapshot/security-bound retrieval;
- managed query embeddings, continuations, independent freshness/coverage/
  accuracy policies and explicit fallback evidence;
- current authorization, visibility, revocation, erasure and security-overlay
  checks before scoring or publication;
- hard candidate, vector-byte, memory, wait and worker ceilings;
- daemon, Go SDK, Rust SDK, Console and Mycel Lab support.

Canonical Float32 bytes remain the public score authority. Every approximate
candidate that can enter shared retrieval is authoritatively rescored before
thresholding, aggregation, ordering or publication.

## Qualification evidence

### HNSW

HNSW construction, storage, search, recovery and security behavior were
implemented and hardened, including deterministic builds, `MYCLHNW1` versions
1–3, bounded memory, corruption fencing, segmented and logically global
navigation controls, authoritative reranking and cancellation.

The fixed stress contract was not met:

- the segmented million-vector ARM64 run produced recall
  `0.839 / 0.816 / 0.748 / 1.000`, cold p95 `136.665399 ms`, and truncation on
  all 300 non-exact searches;
- progressive segmented strategies removed truncation but did not meet recall
  and latency together;
- the dense global control reached recall
  `0.946 / 0.903 / 0.857 / 1.000` with unfiltered p95 `63.696625 ms`.

Evidence:

- `baselines/phase6h8-million-vector-release-arm64.json`
- `baselines/phase6h8-progressive-fanout-diagnostic-arm64.json`
- `baselines/phase6h8a-global-hnsw-topology-upper-bounds-arm64.json`

### Vamana

Deterministic full-dimensional controls failed the fixed 100,000-vector
advancement gate. The stronger construction control reached at best recall
`0.938 / 0.910 / 0.875 / 1.000` with p95 `54.756416 ms`; the latency-qualified
effort had materially lower recall.

Evidence:

- `baselines/phase6h8b-vamana-100k-stress-upper-bounds-arm64.json`

### IVF-Flat

IVF-Flat demonstrated strong routing recall but failed the latency gate because
selected lists still required full-dimensional authoritative scans. At
`nprobe=192`, recall was `0.998 / 0.999 / 0.986 / 1.000`, while the non-exact
p95 values were approximately 70–73 ms.

Evidence:

- `baselines/phase6h8b-ivf-flat-100k-stress-upper-bound-arm64.json`

### IVF-PQ

Residual IVF-PQ passed the 100,000-vector advancement gate and checksummed
qualification-only format validation, but did not produce a candidate-ledger-safe
million-vector routing strategy:

- the 256-list control reached recall `0.988 / 0.992 / 0.987 / 1.000` with
  unfiltered p95 `12.148833 ms` and 3,200 authoritative reranks;
- the 1,024-list augmented-L2 scale screen still examined 95.789% of the
  population and did not qualify;
- spherical routing balanced lists but reached only `0.479` unfiltered recall at
  25.3% work.

The `MYCLIVP1` format remains qualification evidence and is not connected to
serving readers or manifests.

Evidence:

- `baselines/phase6h8b-ivf-pq-100k-stress-advancement-arm64.json`
- `baselines/phase6h8b-ivf-pq-format-validation.json`
- `baselines/phase6h8b-ivf-pq-1024-list-scale-screen-arm64.json`
- `baselines/phase6h8b-ivf-pq-spherical-scale-upper-bound-arm64.json`

## Invariants carried forward

Phase 7 and later work must preserve the following Phase 6 outcomes:

1. Unsupported algorithm requests never silently change algorithms.
2. Missing, corrupt, incompatible or unexpected required artifacts fence the
   complete aggregate; partial serving is forbidden.
3. Authorization, visibility, revocation, erasure and current security overlays
   are checked before unsafe traversal, scoring or publication.
4. Physical generations remain replica-local and rebuildable; logical indexes
   and immutable versions remain replicated state.
5. Exact behavior remains isolated from ANN traversal.
6. Repeated scoring consumes the hard execution candidate ledger.
7. The hard ceilings remain 500,000 candidates/scored vectors, 512 MiB
   construction/navigation admission, 2 GiB authoritative vector bytes,
   30 seconds wait and at most eight ANN workers.
8. No additional HNSW, Vamana or IVF work proceeds without explicit architecture
   review.

## Phase 7 authorization

Phase 7 may begin because the native lexical core depends on the completed
transaction, catalog, stable-field, projection, index-lifecycle and exact
retrieval foundations from Phases 0–5. It does not depend on selecting a
production ANN family.

Phase 7 must remain side-by-side with the current lexical serving path. It may
add target typed lexical contracts, analyzers, reference ranking, codecs,
segments, forward inventories, statistics, merge and offline/shadow validation,
but it must not perform the Phase 8 serving cutover early.

The active coordinated branch is `refactor_retrieval_phase7` in all six
repositories.

## Closure checklist

- [x] Flat/exact production support is documented.
- [x] HNSW experimental status is documented.
- [x] Vamana and IVF variants are qualification-only.
- [x] No ANN family is selected.
- [x] Production adaptive defaults remain disabled.
- [x] Failed recall, latency, candidate and scale gates remain unchanged.
- [x] No dominated cold million-vector run is authorized.
- [x] Further ANN work requires a new architecture review.
- [x] Phase 7 is authorized without claiming a Phase 6 production ANN exit.
