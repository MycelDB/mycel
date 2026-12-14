# Phase 7 native lexical core exit review

Status: Implementation complete; approval required before Phase 8 serving work

Branch: `refactor_retrieval_phase7`

Authority: [Phase 7 implementation plan](phase-7-native-lexical-core-implementation-plan.md),
[Phase 7E ranking/statistics contract](phase-7e-lexical-ranking-statistics-contract.md),
[Phase 7F generation/recovery contract](phase-7f-lexical-generation-recovery-contract.md),
and ADR-SR-013.

## Decision

Phases 7A–7H are implemented as a side-by-side, non-serving native lexical
core. This review does not authorize serving cutover. The legacy lexical engine
and `SearchService` remain authoritative until Phase 8 adds snapshot-complete
read views, authorization-safe planning and an explicitly approved cutover.

## Delivered

- frozen isolated `search/lexical-target/`, `MYCLLEX1` and `MYCLLXF1` format;
- versioned deterministic analyzers and stable node/edge logical documents;
- reference and production codecs plus immutable checksummed target segments;
- source-free immutable snapshot rewrite and merge;
- exact TERM, FIELD, KEYWORD, PHRASE, AND, OR and NOT evaluation;
- exact BM25 and BM25F with score-descending/stable-UUID ordering;
- incremental statistics with forward-inventory add/update/delete behavior;
- bounded mutable buffering and deterministic size-tier selection;
- conditional generation manifests, reader pinning, safe reclamation and
  crash-safe recovery;
- configured at-rest envelope encryption before manifest reference;
- scheduler-bounded builds from certified snapshots plus committed replay;
- bounded, redacted, stop-on-first-mismatch shadow comparison;
- Mycel Lab non-destructive Phase 7 source-qualification scenarios.

## Permanent contracts

- `lexical_format_contract_v1.json`
- `lexical_analyzer_document_contract_v1.json`
- `lexical_target_contract_v1.json`
- `lexical_phase7e7g_contract_v1.json`
- `target_segment_v1.json`
- Lab `semantic-refactoring-phase-7-lexical-configuration-v1.json`

The permanent ranking fixture pins BM25/BM25F scores and statistics deltas. The
Phase 7E–7G fixture pins generation, encryption, orchestration and shadow limits.

## Qualification

Required checks include:

- serial `GOWORK=off make test`;
- lexical package and architecture race tests;
- `go vet`, docs checks and `git diff --check`;
- target and codec fuzzing;
- Linux and 386 compile checks for platform-sensitive code;
- controlled target build/reopen and exact-ranking benchmarks;
- Mycel Lab `phase7 run-all` clean-source reports with bounded output and
  redaction scans.

Development benchmark and clean-source evidence is recorded in
[`baselines/phase7h-native-lexical-development-arm64.json`](baselines/phase7h-native-lexical-development-arm64.json)
and makes no Phase 13 production-performance claim.

## Security and failure review

- shared statistics require a certified homogeneous security population;
- explicit eligible stable-document identities are required for NOT and shadow
  evaluation;
- no raw source values, query text, analyzed terms, local paths, secrets or
  unrestricted statistics are emitted in shadow reports;
- missing, corrupt, incompatible, unauthenticated or unexpected required
  artifacts fence the complete generation;
- encrypted deployments reject plaintext target artifacts;
- old readers retain complete pinned generations until release;
- startup removes unpublished artifacts and never selects a partial generation.

## Serving boundary retained

Phase 7 adds no lexical branch in `RetrievalService.ExecuteRetrieval`, no target
reader in legacy `SearchService`, no GQL `SEARCH`, no shared retrieval planner,
no Search Profile and no hybrid fusion. `INDEX_ALGORITHM_LEXICAL_NATIVE` remains
a control-plane/generation identity only.

## Deferred to Phase 8

- snapshot-complete lexical read views;
- query-local catch-up and source-revision serving fences;
- authorization/visibility/security-overlay integration in the serving planner;
- public lexical retrieval request/response execution contracts;
- controlled legacy-to-target cutover, rollback and compatibility handling.

## Exit recommendation

Approve Phase 7 only if the required clean-source qualification reports pass and
all six repository branches remain synchronized. After approval, Phase 8 may
begin. No ANN work is reopened by this decision.
