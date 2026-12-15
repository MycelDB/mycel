# Phase 12 obsolete semantic surface removal exit review

Status: Approved for qualified public and client surface removal; persisted-format destruction, operational cutover and release metadata advancement remain deferred

Branch: `refactor_retrieval_phase12`

Authority: [Phase 12 implementation plan](phase-12-obsolete-semantic-surface-removal-implementation-plan.md),
[Phase 11 exit review](phase-11-exit-review.md), Technical Design Baseline 2.1,
and ADR-SR-012/013.

## Decision

Phases 12A–12F are implemented and qualified for the approved non-destructive
removal scope. The obsolete semantic, search, lexical-maintenance,
semantic-maintenance/migration and intelligence-access public services are absent
from the API, daemon registration, Go SDK, Rust SDK and Console. Replacement
Retrieval, Query/GQL `SEARCH`, Search Profile, managed inference,
retrieval-maintenance and guarded retrieval-storage surfaces remain available.
Archives containing non-default removed domain semantic modes fail before
restore with explicit migration guidance.

Phase 12 is approved. This decision does not authorize deletion of legacy
format readers or record handlers, ambiguous legacy archive, authoritative
embedding reset, retained-volume migration, destructive Compose/k3d cutover,
release compatibility metadata advancement, ANN production advancement or
Phase 13 production-performance claims.

## Delivered

- removed client `SemanticService` and `SearchService` descriptors and source
  files;
- removed `AdminSemanticService`, `AdminSemanticMaintenanceService`,
  `AdminSemanticMigrationService`, `AdminLexicalMaintenanceService` and all
  `AdminIntelligenceAccess*` descriptors and source files;
- removed public `Domain.semantic_mode`, reserved its deleted field number and
  name, and retained the persisted-format boundary in the checked removal
  ledger;
- added `api/proto/REMOVED_SYMBOLS.md`, the Phase 12 API removal audit,
  intentional Buf-breaking report and descriptor/top-level-symbol absence
  checks;
- regenerated daemon bindings and removed obsolete service registration,
  adapters, compatibility translation, CLI commands and generation aliases;
- added daemon descriptor-registry, gRPC service-list, CLI-shape and source
  absence tests;
- retained internal semantic persistence, snapshot, restore, migration and
  startup-fencing code required to inspect or reject old state;
- added fail-closed restore validation for non-default removed semantic modes,
  including guidance to recreate equivalent embedding definitions, indexes and
  Search Profiles before restore;
- removed Go SDK Search/Semantic clients, obsolete Admin client fields, direct
  helpers, trigger fixtures and generated service files without aliases or
  request translation;
- removed Rust SDK Search/Semantic and obsolete Admin clients, regenerated from
  the exact Phase 12 API submodule and added replacement-client compilation
  evidence;
- removed Console semantic-rule, direct semantic search, legacy lexical search,
  semantic-maintenance and intelligence-access compatibility routes, renderer
  types, service wrappers and Tauri commands;
- retained Console embedding-set, index, Retrieval, Search Profile, managed
  inference, retrieval-maintenance and guarded retrieval-storage workflows;
- removed Console `semantic.*` role/capability assumptions and added target
  capability normalization for replacement resources;
- added exact Console removed-path, route, command, service-wrapper and role
  scans through `npm run check:phase12`;
- added three credential-free, non-destructive Lab Phase 12 scenarios with
  bounded redacted reports and exact source provenance.

## Permanent contracts

- `mycel-api/api/proto/REMOVED_SYMBOLS.md`
- `mycel-api/docs/semantic-refactoring/phase-12-api-removal-audit.md`
- `mycel-api/docs/semantic-refactoring/phase-12-buf-breaking-report.md`
- `mycel/scripts/check-phase12-removed-surfaces.sh`
- `mycel-go-sdk/scripts/check-phase12-removed-surfaces.sh`
- `mycel-rust-sdk/scripts/check-phase12-removed-surfaces.sh`
- `mycel-console/scripts/check-phase12-removed-surfaces.mjs`
- `mycel-lab/tests/reliability/contracts/semantic-refactoring-phase-12-obsolete-surface-removal-v1.json`
- planner identity `qrx12`
- GQL retrieval extension `search-v1`
- resource policy `query-resource-v1`
- production vector family `FLAT_EXACT`

## Removed and retained boundary

| Surface or state | Phase 12 disposition |
| --- | --- |
| Removed public gRPC services and messages | Absent from descriptors, generated clients and daemon registration |
| Removed daemon/SDK/Console compatibility adapters | Deleted; no alias or request translation remains |
| Replacement retrieval and inference services | Retained and source-qualified |
| Legacy default/empty domain semantic mode in archives | Readable for compatibility inspection |
| Non-default removed domain semantic mode in archives | Restore fails closed before mutation with migration guidance |
| Legacy semantic/vector readers, Raft/WAL/snapshot handlers | Retained where required for inspection, restore, migration or startup fencing |
| Ambiguous legacy storage roots | Preserved and reported; archive/delete remains non-applicable |
| Authoritative embedding reset | Non-applicable |
| Historical Lab evidence | Retained only as historical evidence; it cannot satisfy a Phase 12 replacement scenario |

No Phase 12 qualification run archived, reset, deleted, reclassified, repaired or
silently converted persisted state. Old and replacement public writes are not
registered together.

## Qualification

The coordinated qualification included:

- API formatting, lint, semantic contract checks, checked removal ledger,
  descriptor absence and intentional Buf-breaking review;
- authoritative serial daemon tests, focused descriptor/registration/CLI/restore
  fencing tests, race qualification, documentation checks and Phase 12 source
  scans;
- Go SDK `GOWORK=off make test`, full race tests, descriptor/exported-surface
  tests, documentation and removal scans;
- Rust SDK pinned API regeneration and `make ci`, including formatting, tests,
  build, replacement-client compilation and removal scans;
- Console full Jest (92 suites, 449 tests), production TypeScript/Vite build,
  Tauri Rust tests (70 tests), Rust formatting, compatibility validation and
  removed-route/command/role scans;
- complete Mycel Lab tests, documentation checks and clean-source Phase 12
  `run-all --require-clean`.

The qualified synchronized implementation heads were:

| Repository | Revision |
| --- | --- |
| `mycel-api` | `1130cfdd27d33e17b6c54eb904df7add70878dad` |
| `mycel` | `55761a5fcc65da412e1c447153e2ec34ad9a5f6f` |
| `mycel-go-sdk` | `cb3868eb7e9c510cfce3b8432e7b2aec0b0fdac7` |
| `mycel-rust-sdk` | `af9f85cb06f42dad32f542f8024cd7bca9079ba5` |
| `mycel-console` | `1ef6301c253774f79414d5812c9f80cf894f5e49` |
| `mycel-lab` | `ef46c5721fec02bd9c1305100c564ff92fe99169` |

Every accepted Phase 12 report recorded `status=passed`,
`nonDestructive=true`, `requireClean=true`, `sourceStable=true`,
`redactionPassed=true`, clean source trees and passed steps:

| Scenario | Accepted artifact directory | Report SHA-256 |
| --- | --- | --- |
| `SR-PHASE12-CLIENTS-CONSOLE-001` | `sr-phase12-clients-console-001-20261215-070139.870080000` | `eaf076658703ef33992951903def4355da6a0f7d7777b8c30b99dd3f7a27b372` |
| `SR-PHASE12-LEGACY-FENCE-001` | `sr-phase12-legacy-fence-001-20261215-070143.247946000` | `5912a50d3e7b516452bee215243af7fca4cad67e0617fed1628c0173c5e07354` |
| `SR-PHASE12-REMOVED-SURFACES-001` | `sr-phase12-removed-surfaces-001-20261215-070146.792162000` | `0ca3c958902af512fdfbf839a2d6d1a64da05efbbee09845045ef40055e275df` |

The reports are source-contract and development correctness evidence. They do
not create a cluster environment, use hosted provider credentials or establish
destructive operational or production performance evidence.

## Security and failure review

- no removed service is discoverable through target descriptors or daemon gRPC
  service registration;
- SDKs expose replacement clients directly and do not synthesize or translate
  removed requests;
- Console does not retain compatibility routes, renderer types or Tauri command
  wrappers for removed services;
- target capability checks replace removed semantic role/capability assumptions;
- opaque plan evidence, digests, confirmations, credentials, source/query text,
  provider bodies and raw vectors remain outside renderer and Lab artifacts;
- restore rejects unsupported legacy semantic-mode shortcuts before graph or
  storage mutation;
- retained legacy readers are detection and fencing boundaries, not alternate
  public write paths;
- graph commits and deterministic Raft apply remain provider-free;
- unknown and ambiguous storage remains preserved and fail closed.

## Accepted unrelated validation exceptions

- Windows `myceld` compilation remains blocked by the pre-existing Unix-only
  `unix.Statfs_t`/`unix.Statfs` references in cluster restore code;
- daemon `go vet` retains the previously recorded possible `stopServer` context
  leak;
- Rust `cargo clippy --workspace --all-targets -- -D warnings` remains blocked by
  the existing `crates/mycel/build.rs` `unnecessary_map_or` finding;
- Console's separate Sonar gate retains the previously recorded duplication and
  `String.localeCompare` findings;
- the Vite production build continues to report the existing large-chunk
  advisory.

No exception applies to removed descriptor/registration absence, SDK or Console
surface removal, target capability gating, replacement availability or the
legacy restore fence.

## Deferred approval-bound evidence

The following remain closed and require separate authorization and
`--confirm-destructive` where applicable:

- ambiguous legacy root archive or deletion;
- authoritative embedding reset;
- retained-volume migration or restart qualification;
- destructive Compose/k3d backup, restore and cutover;
- removal of legacy readers or old Raft/WAL/snapshot handlers needed to detect
  unsupported state;
- production release metadata advancement before exact coordinated package and
  compatibility updates are reviewed;
- Phase 13 distributed hardening, benchmarks and production claims.

## Compatibility decision

The API and Rust API submodule pins advanced as required for generated source.
Package versions and `.release/mycel-compatibility.json` lines intentionally
remain on the last qualified v0.26 contract during implementation. Phase 12 exit
approval permits a separate coordinated v0.27 metadata/package update in the
required delivery order; it does not itself publish or certify that release.

## Boundaries retained

Flat/exact remains the only production-vetted vector family. HNSW, Vamana,
IVF-Flat and IVF-PQ remain closed. Retrieval-storage archive and authoritative
reset remain non-applicable. Every Phase 8–11 snapshot, authorization,
exactness, continuation, recovery, cache, graph, profile, generation, storage
and fail-closed invariant remains authoritative.

## Exit decision

Phase 12 is approved and complete for qualified public and client surface
removal. Persisted-format destruction and operational cutover remain closed.
Any v0.27 metadata advancement or Phase 13 work requires its own coordinated
additive commits and validation. Published history remains additive and must not
be rebased or rewritten.
