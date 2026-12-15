# Phase 12 obsolete semantic surface removal implementation plan

Status: Complete and approved for qualified public/client surface removal; persisted-format destruction, operational cutover and release metadata advancement remain deferred

Branch: `refactor_retrieval_phase12`

Authority: [semantic retrieval/storage refactoring plan](../semantic-retrieval-storage-refactoring-plan.md),
[Phase 11 exit review](phase-11-exit-review.md), Technical Design Baseline 2.1,
and ADR-SR-012/013. Exit approval is recorded in
[Phase 12 exit review](phase-12-exit-review.md).

## Objective

Remove public and client-owned semantic/search/intelligence-access compatibility
surfaces whose replacements were qualified through Phase 11. Preserve every
persisted-format, migration, backup, quiescence and destructive-cutover boundary
that Phase 11 explicitly left closed.

Phase 12 is intentionally breaking and pre-production. The operator approved
starting the coordinated removal phase. Published phase branches still advance
only through additive commits and are never rebased or rewritten.

## Non-negotiable boundaries

- remove only a compatibility surface with an explicitly qualified replacement;
- do not enable ambiguous legacy archive or authoritative embedding reset;
- do not delete, rewrite, reclassify or silently open ambiguous persisted state;
- do not remove legacy format readers or record handlers required to detect,
  report, snapshot, restore or safely fence old state;
- startup must continue to fail closed on unsupported or ambiguous storage;
- graph commits and deterministic Raft apply never invoke providers;
- old writes and replacement writes must never execute together;
- retain generic inference catalogs, credentials, grants, authorization,
  budgets, attempts, automation and procedure integration;
- retain authoritative graph, catalog, embedding and transaction state;
- generated protobuf, SDK and Tauri schema output is regenerated, never edited;
- destructive Compose/k3d, retained-volume migration, archive and reset work is
  not executed without separate approval and `--confirm-destructive`.

## Qualified replacement matrix

| Removed compatibility surface | Qualified replacement |
| --- | --- |
| Client `SemanticService` | `RetrievalService` direct vector/composed retrieval and Search Profiles |
| Client `SearchService` | `RetrievalService` lexical/vector/composed execution and Explain |
| `AdminSemanticService` generation rules | embedding definitions, inference profiles, indexes and Search Profiles |
| `AdminSemanticMaintenanceService` | `AdminRetrievalMaintenanceService` plus inference attempt/budget services |
| `AdminSemanticMigrationService` | read-only retrieval-storage inventory/planning; destructive migration remains closed |
| `AdminLexicalMaintenanceService` | `AdminRetrievalMaintenanceService` inspection/rebuild/compaction |
| `AdminIntelligenceAccess*` services | inference profile, credential, authorization, budget and attempt services |
| Domain `semantic_mode` shortcut | explicit embedding definition/index/profile resources and capabilities |
| Go/Rust direct semantic and legacy search helpers | retrieval, Search Profile, query and maintenance helpers |
| Console Semantic Rules/direct semantic/legacy lexical commands and routes | inference/definition/index/profile/retrieval/retrieval-storage features |
| Lab legacy semantic RPC callers | Phase 4–11 replacement contract scenarios |

This matrix authorizes source and public-contract removal only. It does not
qualify filesystem archive, authoritative reset, old-record deletion or
in-place data conversion.

## Phase 12A — Removal ledger and API contract

### Work

- add `api/proto/REMOVED_SYMBOLS.md` with every deleted service, RPC, message,
  enum and top-level compatibility file;
- remove client `semantic.proto` and `search.proto`;
- remove admin `semantic.proto`, `semantic_maintenance.proto`,
  `semantic_migration.proto`, `lexical_maintenance.proto` and
  `intelligence_access.proto`;
- remove common `intelligence_access.proto` after remaining generic inference
  messages use replacement inference enums;
- remove `Domain.semantic_mode` and its enum, reserving deleted field numbers
  and names in retained messages;
- update operation maps, descriptor contracts, audits and source checks with a
  final Phase 12 absence assertion;
- archive an intentional Buf breaking report against
  `refactor_retrieval_phase11`.

### Gate

- API format, lint and semantic contract checks pass;
- intentional Buf breakage is limited to the checked removal ledger;
- no target descriptor exposes removed services or forbidden `Semantic*` or
  `IntelligenceAccess*` top-level symbols.

## Phase 12B — Generated bindings and daemon public cutover

### Work

- regenerate daemon bindings from the Phase 12 API;
- unregister and delete removed daemon API adapters and adapter-only tests;
- remove old client/admin service construction and token derivation;
- remove compatibility-only semantic/search request translation;
- retain internal semantic persistence and recovery code still required to
  detect or fence legacy state;
- add reflection/service-list and architecture tests proving removed public
  services cannot reappear;
- preserve stable `MIGRATION_REQUIRED`/storage compatibility diagnostics for old
  roots.

### Gate

- daemon starts with target services only;
- all replacement retrieval, profile, generation, maintenance and storage tests
  pass;
- source scans contain no removed generated service symbols outside the removal
  ledger, historical plans or explicit legacy-format detectors.

## Phase 12C — Go SDK

### Work

- regenerate Go bindings;
- remove semantic/search/intelligence-access service clients and helpers;
- remove compatibility trigger fixtures/tests tied only to deleted messages;
- remove domain semantic-mode helpers;
- update client construction, README, examples, changelog and compatibility
  metadata to the exact Phase 12 contract.

### Gate

- `make test` and focused race tests pass;
- exported API and generated descriptors contain no removed symbols.

## Phase 12D — Rust SDK

### Work

- advance `third_party/mycel-api` to the Phase 12 API commit and run
  `make generate`;
- remove `semantic.rs`, legacy search clients/wrappers and deleted admin clients;
- remove compatibility tests/fixtures tied only to deleted messages;
- update exports, README, changelog and compatibility metadata.

### Gate

- formatting, `make ci`, workspace tests and generated provenance pass;
- no removed service client is constructible.

## Phase 12E — Console

### Work

- remove Tauri `semantic.rs`, `semantic_maintenance.rs` and legacy `lexical.rs`
  commands;
- remove Semantic Rules and direct semantic/legacy lexical routes, navigation,
  feature registration, models, service wrappers and tests;
- retain embedding-set Vector Stores because it is a replacement
  `EmbeddingService` surface, not the retired semantic vector store;
- remove `semantic.*` role/capability assumptions and use only target
  capabilities;
- keep replacement behavior feature-owned and shrink rather than expand
  `src/services/adminService.ts`;
- prepare exact compatibility metadata advancement after coordinated Phase 12
  exit approval; implementation branches retain the last qualified v0.26 line.

### Gate

- full Jest, production build and Tauri tests pass;
- source/navigation/capability scans contain no removed route, command or role;
- no sensitive or opaque daemon evidence crosses the existing Tauri boundary.

## Phase 12F — Lab and absence qualification

### Work

- remove executable legacy semantic RPC actors, suites and configuration only
  where a Phase 4–11 replacement scenario owns current evidence;
- retain immutable historical artifacts and schemas when required for audit,
  but exclude them from active scenario catalogs and source absence scans;
- add non-destructive Phase 12 scenarios for descriptor, daemon reflection,
  SDK, Console and Lab source absence;
- pin exact Phase 12 repository revisions and bounded redacted reports.

### Gate

- no active scenario invokes a removed service/RPC;
- all six repositories pass clean-source absence scans and replacement smoke
  tests;
- historical evidence cannot satisfy a Phase 12 replacement scenario.

## Deferred persisted-format tranche

The following work remains closed until separately approved operational evidence
exists:

- ambiguous legacy root archive or deletion;
- authoritative embedding reset;
- removal of legacy semantic/vector file readers needed for inspection or
  startup fencing;
- removal of old Raft/WAL/snapshot records still required to restore and detect
  old state;
- graph `Content`, `BlobRef` and `Props` removal without completed canonical
  migration coverage;
- destructive retained-volume, backup/restore and cutover qualification.

Phase 12 exit review must distinguish completed public/source removal from this
persisted-format boundary. Compatibility metadata may advance only after the
exact replacement clients and daemon service set are synchronized.

## Delivery order

1. `mycel-api`
2. `mycel`
3. `mycel-go-sdk`
4. `mycel-rust-sdk`
5. `mycel-console`
6. `mycel-lab`

## Exit evidence

- checked removal ledger and intentional breaking report;
- exact synchronized repository heads;
- daemon reflection and architecture absence tests;
- SDK generated/provenance and exported-surface checks;
- Console route/command/capability absence tests;
- Lab clean-source Phase 12 reports with bounded redacted artifacts;
- explicit list of persisted-format work still blocked by approval-bound
  operational qualification.
