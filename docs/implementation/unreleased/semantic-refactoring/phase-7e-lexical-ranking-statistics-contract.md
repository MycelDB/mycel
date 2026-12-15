# Phase 7E lexical ranking and statistics contract

Status: Implemented on `refactor_retrieval_phase7`

Authority: [Phase 7 implementation plan](phase-7-native-lexical-core-implementation-plan.md),
[Phase 7D target segment contract](phase-7d-lexical-target-segment-contract.md),
and ADR-SR-013.

## Boundary

Phase 7E implements exact, non-serving evaluation over immutable target
snapshots. It does not add a lexical branch to `RetrievalService`, change
legacy `SearchService`, or publish a serving readiness pointer.

Implementation packages:

- `internal/search/lexical/statistics`
- `internal/search/lexical/ranking`
- `internal/search/reference/testdata/lexical_target_contract_v1.json`

## Statistics

The accumulator maintains exact live-document, document-length, field-length,
global term DF/TF, field term DF/TF, posting, position and offset statistics.
A document contribution is derived from its validated forward inventory.

Add, update, delete and population-move behavior is defined as subtracting the
old contribution and adding the new contribution. Incremental state must equal
full recomputation byte-for-byte after canonical ordering. Updates never need
source reanalysis.

Statistics are compatible only when all of these bindings match:

- domain identity;
- index structural fingerprint;
- document-plan fingerprint;
- security-population identity and immutable version;
- membership-policy fingerprint;
- source revision.

Mixed or uncertified security populations fail closed. Statistics and document
counts are not emitted in unauthorized diagnostics.

## Evaluation

Supported expression nodes are TERM, FIELD, KEYWORD, PHRASE, AND, OR and NOT.
NOT is evaluated only relative to an explicit eligible stable-document
universe. FIELD uses stable lexical field identity. KEYWORD consumes the term
produced by the pinned compatible analyzer contract.

PHRASE evaluation requires positions and cannot cross field or repeated-value
boundaries. Missing required positions fail closed. Full target reopen validates every
required stream; after that validation, ordinary term and Boolean query
evaluation does not consume occurrence positions, while PHRASE does.

Every candidate is first restricted to the supplied eligible stable-document
identities. Phase 7E provides no serving authorization shortcut and does not
interpret an absent eligible universe as unrestricted access.

## BM25

For corpus size `N`, union document frequency `df`, term frequency `tf`,
document length `dl`, average document length `avgdl`, `k1 > 0`, and
`0 <= b <= 1`:

```text
idf = ln(1 + (N - df + 0.5) / (df + 0.5))
score = idf * tf * (k1 + 1) /
        (tf + k1 * (1 - b + b * dl / avgdl))
```

Duplicate scoring clauses with the same term and field scope are canonicalized
to one score contribution; repeated terms in a PHRASE still retain their exact
positional semantics. Zero-frequency clauses contribute zero. Empty or
incompatible corpora fail closed rather than manufacturing statistics.

## BM25F

BM25F computes one union DF across configured fields. For each configured field
`f`, stable field weight `w_f`, field term frequency `tf_f`, field length
`dl_f`, and average field length `avgdl_f`:

```text
weighted_tf = sum_f(w_f * tf_f /
                    (1 - b + b * dl_f / avgdl_f))
score = idf * (k1 + 1) * weighted_tf / (k1 + weighted_tf)
```

Fields absent from a document contribute zero. Unconfigured fields do not
contribute to BM25F term frequency. Field weights must be finite and
nonnegative, and at least one configured field must contribute.

## Ordering and invariance

Results are ordered by descending exact score and then canonical stable UUID
bytes ascending. Physical segment order, flush boundaries, segment-local
document IDs, reopen and source-free merge must not change:

- the matching set;
- matched term/field evidence;
- corpus statistics;
- BM25 or BM25F scores;
- deterministic ordering.

## Permanent evidence

`lexical_target_contract_v1.json` pins BM25 and BM25F scores, phrase/field/value
boundaries, repeated terms, and statistics deltas. Package tests additionally
cover mixed-population rejection, missing-position failure, segmentation
invariance and incremental-versus-full recomputation.
