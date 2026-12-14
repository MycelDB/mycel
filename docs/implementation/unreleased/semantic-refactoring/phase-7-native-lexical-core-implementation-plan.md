# Phase 7 native lexical core and physical format implementation plan

Status: Implementation complete through Phases 7A–7H; exit approval is
required before Phase 8 serving work

Branch: `refactor_retrieval_phase7` in `mycel-api`, `mycel`, `mycel-go-sdk`,
`mycel-rust-sdk`, `mycel-console` and `mycel-lab`

Authority: [Technical Design Baseline 2.1](../../../design/semantic-refactoring.md),
especially sections 12–16 and 28–32;
[`semantic-retrieval-storage-refactoring-plan.md`](../semantic-retrieval-storage-refactoring-plan.md);
and the [Phase 6 closure review](phase-6-closure-review.md)

## Outcome

Build the target native lexical analysis, logical-document, dictionary,
postings, position/offset, forward-inventory, corpus-statistics, ranking,
immutable-segment and merge foundations behind the existing lexical serving
path.

Phase 7 ends with a deterministic, crash-safe, replica-local target lexical
generation that can be built, reopened, validated, merged and compared against
permanent exhaustive references offline and in bounded side-effect-free shadow
runs. The current lexical engine remains the serving authority until Phase 8.

## Implementation checkpoint

- Phase 7A freezes target root `search/lexical-target/`, magic `MYCLLEX1`,
  format version 1, section identities, checksums, limits, iterator semantics,
  publication order and corruption/incompatibility classification in
  [`phase-7a-lexical-target-format-contract.md`](phase-7a-lexical-target-format-contract.md)
  and a machine-readable permanent fixture.
- Phase 7B publishes the additive typed expression, ranking, lexical membership
  and immutable index-version contracts across API, daemon, SDKs, Console and
  Lab without a retrieval execution branch.
- Phase 7C compiles immutable analyzer catalog versions into a deterministic
  runtime for standard, keyword, English, French and technical pipelines. It
  also builds UUID-identified logical documents from canonical stable fields or
  the accepted permissive wildcard identity without using legacy `Content`,
  `Props` or display paths. The exact runtime and logical-document contract is
  recorded in
  [`phase-7c-lexical-analyzer-document-contract.md`](phase-7c-lexical-analyzer-document-contract.md).
- Phase 7D implements deterministic reference/production codecs, immutable
  checksummed `MYCLLEX1` target files, strict reopen validation, posting
  iterators and isolated atomic file publication. The exact implementation
  boundary is recorded in
  [`phase-7d-lexical-target-segment-contract.md`](phase-7d-lexical-target-segment-contract.md).
- Phase 7E implements exact statistics, structured evaluation and BM25/BM25F;
  see [`phase-7e-lexical-ranking-statistics-contract.md`](phase-7e-lexical-ranking-statistics-contract.md).
- Phase 7F implements non-serving encrypted generation manifests, buffering,
  merge, pinning, reclamation and recovery; see
  [`phase-7f-lexical-generation-recovery-contract.md`](phase-7f-lexical-generation-recovery-contract.md).
- Phases 7G–7H add scheduler-bounded snapshot/replay builds, bounded redacted
  shadow comparison and Lab qualification. Clean-source and development-native
  benchmark evidence is recorded in
  [`baselines/phase7h-native-lexical-development-arm64.json`](baselines/phase7h-native-lexical-development-arm64.json),
  and the exit boundary is recorded in
  [`phase-7-exit-review.md`](phase-7-exit-review.md).
- No lexical retrieval execution, legacy serving cutover or target serving
  readiness is enabled by these completed tranches.

## Non-goals

Phase 7 does not:

- add the lexical branch to `RetrievalService.ExecuteRetrieval` or
  `ExplainRetrieval`;
- cut legacy `SearchService` traffic over to the target engine;
- implement snapshot-complete lexical read views, query-local catch-up or
  historical lexical serving;
- implement GQL `SEARCH`, shared retrieval planning, Search Profiles or hybrid
  fusion;
- remove the current lexical format, endpoints, routes or maintenance controls;
- add WAND/Block-Max serving optimizations before exhaustive and DAAT
  equivalence is permanent;
- reopen HNSW, Vamana, IVF-Flat or IVF-PQ work;
- run destructive Compose or k3d scenarios without explicit approval.

## Invariants

1. Authoritative graph and catalog state remains Raft-owned. Lexical files,
   statistics and manifests are replica-local, rebuildable projections.
2. Physical construction, flush, merge and reclamation remain outside
   deterministic Raft apply.
3. The existing lexical serving path remains functional throughout Phase 7.
4. Target artifacts use a new format identity and root. Existing lexical files
   are not opened, rewritten or deleted as target artifacts.
5. A manifest references only fsynced, checksum-validated immutable files.
6. Corrupt, missing, incompatible or unexpected target artifacts fail closed and
   require rebuild; they never become partial serving evidence.
7. Stable field identities, analyzer versions, index versions, security
   population identity/version/fingerprint and source revisions are explicit
   inputs to target generation compatibility.
8. Phrase semantics never cross field boundaries. Positions and offsets have
   explicit units and overflow checks.
9. Physical flush or merge cannot change matching, corpus statistics, BM25/
   BM25F scores or deterministic ordering for an unchanged logical corpus and
   scoring context.
10. Shared corpus statistics are built only for a certified homogeneous
    security population. Mixed/fine-grained populations are not shadowed through
    unrestricted shared statistics.
11. Generated protobuf, SDK and ANTLR output is never hand-edited.
12. No performance claim is accepted without fixed data, source provenance,
    architecture, configuration and bounded output.

## Public delivery order

Every public contract tranche follows:

1. `mycel-api` source protobuf and descriptor assertions;
2. generated daemon bindings and daemon domain types;
3. Go SDK generated bindings and typed builders;
4. Rust SDK generated bindings and typed builders;
5. Console configuration models/controllers;
6. Mycel Lab contract and qualification fixtures.

Lexical execution helpers remain unavailable until Phase 8 adds the functional
serving branch.

## Current implementation inventory

### Reusable daemon foundations

- `internal/search/lexical/analyzer/analyzer.go` provides deterministic Unicode
  letter/digit tokenization, lowercase normalization, positions and byte
  offsets. It is a fixed legacy analyzer rather than the target versioned
  pipeline runtime.
- `internal/search/lexical/query/query.go` models TERM, PHRASE, AND, OR and NOT.
- `internal/search/lexical/parser/parser.go` provides a legacy textual parser and
  rejects wildcard, fuzzy, fielded and range syntax.
- `internal/search/lexical/index/index.go` builds in-memory segment data and
  implements exhaustive term/Boolean/phrase matching plus BM25 scoring and
  deterministic score/identity ordering.
- `internal/search/lexical/storage` provides immutable directory-based v1
  segments, sorted term metadata, delta/unsigned-varint postings and positions,
  checksums, atomic segment publication, a manifest and a conservative
  compaction-selection hook.
- `internal/search/lexical/service` consumes committed graph changes, builds and
  reopens local artifacts, publishes common projection readiness and remains the
  current lexical serving owner.
- `internal/search/reference/testdata/retrieval_reference_v1.json` contains
  permanent BM25, BM25F, lexical matching, numerical and ordering fixtures.
- `internal/search/reference/testdata/lexical_target_contract_v1.json` pins the
  initial stable-field, field-restriction, keyword, phrase-boundary, repeated-
  term, BM25F union-DF and corruption-classification target contracts.
- The Phase 3 analyzer catalog already persists immutable index/search pipeline
  versions, dependencies, structural fingerprints, lifecycle and readiness.
- The Phase 5 unified index catalog already models logical index versions,
  partitions, security-population binding and replica-local generation state.
- The maintenance scheduler, projection registry, graph journal, stable field
  identities, schema dependencies, security overlays and artifact-manifest
  infrastructure are reusable.

### Reusable API/client foundations

- `mycel.admin.v1.AdminAnalyzerService` owns immutable analyzer pipelines.
- `mycel.admin.v1.AdminIndexService` already declares lexical index kind but its
  version configuration and membership are vector-oriented.
- `mycel.client.v1.RetrievalService` is intentionally vector-only.
- Common retrieval evidence already distinguishes lexical access paths and a
  statistics revision without advertising lexical execution early.
- Existing legacy `SearchService` lexical messages remain the serving
  compatibility surface until Phase 8.

### Remaining boundary after Phase 7

The target core now supplies the format, analyzers, exact ranking, statistics,
generation lifecycle, orchestration and shadow comparison described above. The
remaining gap is intentionally a serving gap: Phase 8 must provide
snapshot-complete authorized read views and an approved legacy-to-target
cutover. The current service remains serving authority until then.

## Architecture decisions to freeze in Phase 7A

Before target-format implementation, Phase 7A records and tests:

- protobuf file decomposition and field numbers for typed lexical expression,
  ranking and index configuration contracts;
- lexical projection identity, source selectors, stable field identity and the
  catch-all permissive-field identity;
- analyzer implementation identifiers, parameter contracts, Unicode/version
  policy, position increments and offset units;
- exact keyword normalization/case policy;
- logical document identity and owner/source revision mapping;
- target segment magic, byte order, version, integer widths, maximum section and
  segment sizes, checksum scope and alignment;
- section directory/footer and mandatory/optional section rules;
- posting block size selected from deterministic 64/128/256 controls;
- iterator initial, exhausted, error and `Advance` behavior;
- forward-inventory representation and incremental statistics update rules;
- BM25/BM25F repeated-term, empty-corpus, absent-field and tie semantics;
- mutable-buffer admission, freeze thresholds and scheduler resource class;
- manifest publication, pinning, orphan cleanup and conditional merge switch;
- target root isolation from the current serving root;
- bounded shadow eligibility and redaction policy.

No unresolved encoding choice may be silently chosen inside later implementation
tranches.

## Target package and storage boundary

The target implementation remains under `internal/search/lexical`, reusing
existing ownership where practical. New target contracts must be separable from
legacy serving adapters. Expected ownership is:

```text
internal/search/lexical/analyzer/   versioned pipeline compilation and runtime
internal/search/lexical/document/   stable logical documents and field mapping
internal/search/lexical/codec/      reference and production codecs/iterators
internal/search/lexical/segment/    target immutable segment reader/writer
internal/search/lexical/statistics/ forward inventory and corpus statistics
internal/search/lexical/ranking/    exhaustive BM25/BM25F references
internal/search/lexical/merge/      buffering, merge, manifests and recovery
internal/search/lexical/target/     build/reopen/validate immutable segments
internal/search/lexical/orchestration/ certified snapshot/replay target builds
internal/search/lexical/shadow/     bounded redacted exact comparison
```

The exact package split may be simplified where it keeps dependencies acyclic.
Daemon adapters remain under `internal/daemon/api`; physical packages must not
import daemon or generated protobuf packages.

Target artifacts are written beneath a distinct root such as
`search/lexical-target/` until Phase 8 selects the final serving root. The exact
root and target format identity are frozen in 7A. Phase 7 never mutates or
removes `search/lexical/` legacy artifacts.

## Tranches

### Phase 7A — Closure handoff, inventory and contract/format freeze

Repositories: `mycel`, then `mycel-api` for the accepted additive contract.

Work:

- approve the Phase 6 closure review and refresh roadmap status;
- capture the current lexical package/API/storage/serving inventory;
- add target architecture import-boundary assertions;
- freeze the public lexical expression, ranking and index-configuration shape;
- freeze the target logical-document and binary-format contracts;
- extend deterministic reference fixtures for stable fields, field restriction,
  keyword, phrase boundaries, BM25F union DF, repeated terms and corruption;
- record baseline allocations, bytes and latency for the legacy reference path
  without making a production claim. Completed by
  [`baselines/phase7a-legacy-lexical-development-arm64.json`](baselines/phase7a-legacy-lexical-development-arm64.json).

Exit:

- all open decisions above are explicit;
- no serving behavior changes;
- source and docs validation pass.

### Phase 7B — Additive API and client configuration contracts

Repositories: `mycel-api` → generated daemon bindings → Go SDK → Rust SDK →
Console fixtures → Lab contract assertions.

Work:

- add typed lexical expression messages for TERM, AND, OR, NOT, PHRASE, FIELD
  and KEYWORD;
- add BM25/BM25F ranking configuration with stable field IDs and validated
  nonnegative field weights;
- add lexical logical-document/projection and immutable lexical index-version
  configuration to `AdminIndexService` contracts;
- preserve the vector index configuration and existing field numbers;
- do not add the lexical branch to `RetrievalSpec`;
- add descriptor-shape and target-operation assertions;
- regenerate committed Go/Rust bindings through repository scripts;
- add SDK builders/validators for configuration only;
- add Console typed models for index configuration without an execution route.

Exit:

- API, generated bindings and SDKs are synchronized;
- existing clients remain source-compatible;
- no lexical execution RPC is advertised.

### Phase 7C — Versioned analyzers and stable logical documents

Repository: `mycel`.

Work:

- compile persisted analyzer catalog versions into deterministic runtime
  pipelines;
- implement standard, keyword, English, French and technical built-ins;
- define the multilingual language-handling policy explicitly before enabling a
  multilingual built-in;
- preserve complete technical identifiers while emitting deterministic
  constituents with correct positions/offsets;
- compile schema stable field IDs and accepted permissive wildcard projections
  into logical lexical documents;
- remove legacy `Content`/`Props` fallback from the target builder while leaving
  the legacy serving builder unchanged;
- support multiple representations of one source field with distinct projection
  identities;
- reject incompatible analyzer/index field contracts before physical build.

Exit:

- analyzer token/position/offset goldens pass;
- deterministic analyzer and logical-document digests pass across repeated runs;
- malformed parameters and incompatible catalog state fail closed;
- target logical documents contain no full source text beyond bounded build
  buffers.

### Phase 7D — Reference codecs and immutable target segments

Repository: `mycel`.

Status: Implemented; see
[`phase-7d-lexical-target-segment-contract.md`](phase-7d-lexical-target-segment-contract.md).

Work:

- implement uncompressed reference dictionary/posting/position/offset codecs;
- implement field-aware sorted dictionaries and delta + unsigned-varint
  production postings;
- separate posting, position and optional offset streams;
- add independently decodable posting blocks with safe-bound ingredients;
- implement `Next` and `Advance(target)` iterators;
- implement one checksummed immutable target segment with explicit section
  directory/footer and strict bounds validation;
- store document owner/source mapping, stable field lengths and forward term
  inventory without duplicating authoritative text;
- write private temporary files, fsync contents and directory, validate, then
  atomically publish;
- add read-only mapping with bounded admission and ordinary read fallback if
  mapping is used.

Exit:

- deterministic bytes and digest tests pass;
- reference and production codec results are identical;
- malformed/truncated/overflow/corrupt fuzz cases never panic or overread;
- cancellation cleans unpublished files;
- permissions and artifact redaction checks pass.

### Phase 7E — Corpus statistics and exact BM25/BM25F ranking

Repository: `mycel`.

Status: Implemented; see
[`phase-7e-lexical-ranking-statistics-contract.md`](phase-7e-lexical-ranking-statistics-contract.md).

Work:

- implement live document, per-field document/length, term DF/TF, per-field
  DF/TF and union DF statistics;
- use forward inventories to subtract old contributions and add replacements;
- implement permanent exhaustive BM25 and BM25F references;
- implement TERM, FIELD, KEYWORD, Boolean and PHRASE evaluation against target
  iterators;
- preserve deterministic score-descending, stable-identity ordering;
- decode positions only for operators that require them;
- ensure field/segment distribution and physical flush do not change scores;
- bind statistics to analyzer/index/security-population compatibility.

Exit:

- exact matching and scores pass all permanent fixtures;
- incremental statistics equal full recomputation after add/update/delete/move;
- mixed-population statistics are rejected;
- no unauthorized counts or statistics enter diagnostics.

### Phase 7F — Mutable buffering, flush, merge and recovery

Repository: `mycel`.

Status: Implemented; see
[`phase-7f-lexical-generation-recovery-contract.md`](phase-7f-lexical-generation-recovery-contract.md).

Work:

- add bounded mutable dictionaries/postings/statistics buffers;
- freeze by admitted memory/document/time/lag thresholds;
- publish coherent target manifests referencing validated immutable segments and
  statistics;
- implement revision-bound ordinary deletion overlays needed for target offline
  historical equivalence tests;
- implement size-tiered merge by dictionary/posting/forward-inventory remapping
  without source reanalysis;
- pin old manifests/readers and reclaim only after release;
- reconcile concurrent updates/deletions before conditional manifest switch;
- recover by discarding unpublished files and replaying the committed journal;
- fence corrupt or history-incompatible generations for rebuild.

Exit:

- flush and merge preserve exact results, scores and statistics;
- old readers remain valid through replacement publication;
- crash injection at every publication boundary is safe;
- replay is idempotent and checkpoints never exceed durable state;
- race tests pass.

### Phase 7G — Target build orchestration and bounded shadow comparison

Repositories: `mycel` and `mycel-lab`.

Status: Implemented as a non-serving target path.

Work:

- integrate target builds with logical index versions, projection identity,
  security population and the maintenance scheduler;
- keep target generations non-serving and distinguish their readiness from the
  legacy serving projection;
- feed the target builder from certified snapshots plus committed journal replay;
- run only side-effect-free bounded shadow comparisons on deterministic data;
- compare matching, score, ordering, analyzer evidence, statistics and target
  generation digests;
- stop shadow work on mismatch, cancellation, resource exhaustion or security
  incompatibility;
- produce bounded/redacted clean-source Lab reports.

Exit:

- target build/reopen/recovery succeeds without serving cutover;
- legacy requests are unchanged;
- deterministic reference comparisons are 100%;
- output and provenance checks pass.

### Phase 7H — Cross-repository qualification and exit review

Repositories: all six in public dependency order.

Status: Implemented; final approval remains governed by
[`phase-7-exit-review.md`](phase-7-exit-review.md).

Work:

- complete API/daemon/SDK/Console/Lab contract synchronization;
- run unit, fuzz, race, static, docs and architecture checks;
- run controlled codec, build, reopen, exact-reference and many-small-partition
  benchmarks on available native architectures;
- record p50/p95/p99, throughput, allocations, bytes decoded, mapped/RSS memory,
  storage and merge amplification without claiming Phase 13 release performance;
- validate source provenance, bounded output and redaction;
- write the Phase 7 exit review and explicit Phase 8 serving-cutover boundary.

Exit:

- target lexical artifacts are deterministic, bounded, crash-safe and exact;
- the current lexical path still serves all requests;
- no typed lexical retrieval execution is advertised;
- Phase 8 may begin only after the Phase 7 exit review is approved.

## API contract requirements

The additive Phase 7 contract must satisfy all of the following:

- expressions are structured messages, not an engine-specific query string;
- NOT is defined relative to an explicit eligible universe at execution time;
- FIELD uses stable field identity rather than display path;
- KEYWORD has explicit normalization/case semantics;
- PHRASE carries ordered analyzed values or a source value plus a pinned search
  analyzer contract; it cannot silently cross fields;
- ranking parameters validate `k1 > 0`, `0 <= b <= 1` and nonnegative field
  weights;
- index-time analyzer and source projection versions are immutable index-version
  structure;
- search-time compatible ranking parameters do not force a rebuild;
- lexical index membership and vector embedding membership remain distinct;
- generated SDK numeric representations remain safe across JavaScript and
  language boundaries;
- no raw source text, tokens or sensitive statistics are placed in opaque
  evidence, continuations or diagnostics.

## Physical format requirements

The target format freeze must specify:

- unique magic and independent format version;
- little-endian fixed-width headers plus bounded unsigned-varint payloads where
  selected;
- maximum file, section, document, field, term, posting and position counts;
- stable logical document identity and segment-local `uint32` document IDs;
- stable field ID plus normalized term dictionary keys;
- independent document table, field metadata, dictionary, postings, positions,
  optional offsets, forward inventory, statistics and section directory/footer;
- checksum algorithm, coverage and validation order;
- section offset/length overflow and overlap rejection;
- deterministic ordering of every serialized map/set;
- immutable files and atomic durable manifest publication;
- mandatory permissions and optional encryption/AAD rules;
- cancellation and orphan cleanup behavior;
- compatibility failure distinct from corruption failure.

## Reference and test matrix

Permanent exact fixtures, beginning with
`internal/search/reference/testdata/lexical_target_contract_v1.json`, cover:

- standard, keyword, English, French and technical analysis;
- Unicode normalization, empty tokens, long identifiers and offset boundaries;
- stable fields, permissive wildcard projection and multiple representations;
- term, field, keyword, AND, OR, NOT and phrase matching;
- phrase boundaries between fields and overlapping analyzer tokens;
- BM25/BM25F formulas, repeated terms, empty corpus, absent fields, zero
  frequencies and union DF;
- deterministic score ties and stable result identity;
- add/update/delete/partition move statistics deltas;
- flush, reopen, merge, concurrent mutation and pinned reader behavior;
- every codec round trip and malformed/truncated/overflow input;
- corruption, missing sections, incompatible version and checksum mismatch;
- cancellation, memory admission and scheduler fairness;
- security-population mismatch and no-sensitive-diagnostics behavior;
- many small partitions and empty logical partitions.

## Validation commands

Documentation and initial inventory:

```text
cd mycel && make docs-check
git diff --check
```

API tranche:

```text
cd mycel-api && make format && make test
cd mycel && GOWORK=off make generate-proto
cd mycel && GOWORK=off make test
cd mycel-go-sdk && GOWORK=off make generate && GOWORK=off make test
cd mycel-rust-sdk && make generate && make test
```

Daemon lexical tranches:

```text
cd mycel && GOWORK=off go test ./internal/search/lexical/...
cd mycel && GOWORK=off go test -race ./internal/search/lexical/...
cd mycel && GOWORK=off go test ./internal/search/reference ./internal/index/... \
  ./internal/projection/...
cd mycel && GOWORK=off make test
cd mycel && make docs-check
git diff --check
```

Console configuration tranches:

```text
cd mycel-console && npm test -- --runInBand
cd mycel-console && npm run build
cd mycel-console && cargo test --manifest-path src-tauri/Cargo.toml
git diff --check
```

Lab non-destructive qualification:

```text
cd mycel-lab && GOWORK=off make test
cd mycel-lab && GOWORK=off make phase7-contracts
git diff --check
```

Destructive Compose/k3d commands remain approval-bound and are not part of the
ordinary Phase 7 validation train.

## Phase 7 exit gates

Phase 7 closes only when:

- API/generated binding drift is zero;
- analyzer and logical-document output is deterministic;
- target segment bytes and digests are deterministic;
- codec round-trip and malformed-input/fuzz coverage passes;
- exact matching, BM25 and BM25F reference correctness is 100%;
- incremental statistics equal full recomputation;
- flush, merge, reopen and recovery preserve exact results and scores;
- corrupt/incompatible artifacts fail closed and rebuild safely;
- memory, file-size, document-count and worker admission are bounded;
- race/static/architecture checks pass;
- clean-source provenance, output bounds and redaction checks pass;
- the existing lexical serving path remains authoritative and behaviorally
  unchanged;
- no Phase 8 lexical execution surface is advertised early;
- the Phase 7 exit review approves the target format and Phase 8 cutover plan.

## Risks and controls

- **Accidental early cutover:** target roots and readiness are isolated; no
  serving pointer or retrieval branch is added in Phase 7.
- **Analyzer drift:** versions pin implementation/Unicode policy and deterministic
  fixtures.
- **Statistics leakage:** shared statistics require certified homogeneous
  security population evidence.
- **Merge score drift:** merges remap physical IDs only and compare against
  unchanged exhaustive references.
- **Artifact ambiguity:** unique magic/root/version and strict startup
  classification prevent legacy/target misinterpretation.
- **Unbounded indexing:** scheduler admission, freeze limits, cancellation and
  explicit hard ceilings apply before allocation/work.
- **Scope expansion into ANN or hybrid:** Phase 6 closure and Phase 7 non-goals
  require separate architecture approval for either change.

## Immediate next action

Complete clean-source Phase 7 qualification and approve the
[`phase-7-exit-review.md`](phase-7-exit-review.md). Begin Phase 8 only after that
approval. Keep target artifacts disconnected from legacy serving and
`RetrievalService` until the Phase 8 serving-read-view and cutover contracts are
accepted.
