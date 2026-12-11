# Phase 0 current architecture inventory

Baseline daemon revision: `c80ef201c5d15d6881dcd4b3886556a5b116347b`.

This inventory describes current ownership before implementation. Technical
Design Baseline 2.0 defines the target when this document and the design differ.

## Source footprint

At the baseline revision:

- `internal/semantic`: 68 files
- `internal/search/lexical`: 21 files
- `internal/query`: 72 files
- `internal/daemon/api`: 119 files
- `internal/gen`: 67 generated files

The counts are orientation data, not architectural limits.

## Current subsystem ownership

| Area | Current paths | Baseline responsibility | Target pressure |
|---|---|---|---|
| Graph authority | `internal/graph/storage`, `internal/graph/service` | Graph transactions, revisions, Raft apply and snapshots | Generalize into one authoritative transaction substrate spanning graph/catalog/dependencies/embedding metadata/vector bytes/journal |
| Change journal | `internal/graph/journal`, `internal/graph/change` | Durable graph-oriented changes and consumer checkpoints | Emit one transaction-wide typed logical `ChangeBatch` at the authoritative commit boundary |
| Schema | `internal/schema/dsl`, `model`, `compile`, `service`, `storage` | Name/path-oriented declared schema and indexing flags | Stable entity/field IDs, explicit rename/promotion and versioned plan/apply |
| Embedding catalog | `internal/embedding/catalog`, `domain`, `source` | Existing embedding metadata abstractions | Split global embedding types, domain definitions and authoritative sets with usage claims |
| Semantic domain | `internal/semantic/model`, `service`, `storage` | Semantic rules, records, reliability state and serving coordination | Remove rule-centric ownership after replacement definition/set/index/profile contracts qualify |
| Semantic maintenance | `internal/semantic/backfill`, `maintenance` | Dirty work, backfill and rebuild | Generic derived work plus managed inference and common maintenance operations |
| Vector storage/search | `internal/semantic/vectorstore`, `search` | Current file vector store, planner and search | Authoritative Float32 pools plus independent Flat/HNSW generations and shared operators |
| Lexical engine | `internal/search/lexical/*` | Analyzer, parser, index, service and storage | Versioned analyzer/index catalog, reference BM25/BM25F, coherent snapshot read views and common retrieval operators |
| Hybrid fusion | `internal/search/hybrid` | Current weighted RRF | Move into Search Profile compilation/common execution with common identity/evidence |
| Query | `internal/query/*`, `internal/query/gql` | GQL parsing/binding/planning/execution, current semantic predicate integration | Structural `SEARCH`, typed parameters, common retrieval plan/cache/budgets and explicit read-write rejection |
| Inference | `internal/inference/*` plus semantic adapters | Profiles, provider connectors, budgets and invocation pieces | Sole authoritative provider control plane with immutable contracts and one attempt stream |
| Projection framework | `internal/projection` | Definition/frontier/checkpoint/publication/artifact mechanics | Reuse for replica-local lexical/vector generations only, not authoritative vector bytes |
| Public adapters | `internal/daemon/api/admin`, `client` | Authentication, routing plus substantial semantic/search orchestration | Thin protobuf/status mapping after transport-neutral services own behavior |
| Generated API | `internal/gen` | Locally generated protobuf/gRPC bindings | Always generated API-first; never hand-edited |

## Current public contract ownership

The API baseline exposes legacy semantic, semantic-maintenance,
semantic-migration, lexical/search, inference and schema contracts under existing
`v1` packages. Natural-language semantic search is daemon-managed, while
semantic generation rules currently combine source selection, provider routing,
maintenance, vector-store and search concerns.

Missing target foundations include:

- `DomainRevision` as an opaque consistency-domain transaction revision;
- runtime API/feature compatibility discovery;
- a target capability registry without `semantic.*` names;
- common reconnectable long-running operations;
- versioned resource parameter/dependency/usage introspection;
- normalized structured Mycel errors and retry disposition;
- replacement embedding/catalog/retrieval/maintenance/storage services;
- typed GQL parameters and structural `SEARCH`.

## Revision and security baseline

- Graph/domain revisions currently expose integer/Raft-oriented concepts at
  several public and internal boundaries.
- Current authorization revision helpers include hash-derived values rather than
  the accepted monotonic scoped security counters.
- Historical data and current authorization/security visibility are not yet one
  explicit shared retrieval contract.
- Pure graph read-write overlay behavior exists. Retrieval candidates are based
  on committed state, so replacement retrieval must reject read-write
  transactions rather than silently ignore private writes.

## Persistence and recovery baseline

- Graph, catalog-like metadata, semantic state, vectors and journal state do not
  yet share the accepted single commit-record/visible-watermark authority.
- Existing `KEMBSEG2` semantic vector files are legacy inputs and must never be
  opened as the new authoritative vector format.
- Current vector and lexical acceleration paths have useful recovery/readiness
  machinery, but they do not implement the complete accepted authoritative
  vector and snapshot-coverage contracts.
- Projection definitions, desired frontiers, checkpoints, fencing, publication
  and artifact manifests are reusable for rebuildable generations.

## Query and retrieval baseline

- GQL includes `TEXT_CONTAINS` and `SEMANTIC_SIMILAR`; the target removes
  `SEMANTIC_SIMILAR` and adds structural `SEARCH`.
- Current semantic, lexical and hybrid APIs have separate request/result models
  and orchestration owners.
- Shared per-path requested/served/base/searchable/durable/statistics/security
  evidence is absent.
- Natural-language query embedding exists, but continuation/provider reuse,
  target error mapping and execution-wide resource budgets are not yet the
  accepted common contract.

## Reusable baseline tests

The current repository contains substantial tests for:

- graph transactions, Raft replay, snapshot and journal behavior;
- schema parsing/compilation;
- semantic rule/service/maintenance reliability;
- file vector storage and semantic search planning;
- lexical analyzers, index, service and storage;
- query grammar, binding, planning and execution;
- inference authorization/budget/invocation;
- projection publication/readiness;
- daemon adapters and three-node in-process behavior.

These tests remain regression inputs. They do not replace the target scalar,
BM25F, GQL `SEARCH`, coverage/security and failure-injection goldens required by
Phase 0.

## Executable import inventory

`internal/architecture/semantic_imports_test.go` records direct cross-zone
production imports among:

- `internal/graph`
- `internal/semantic`
- `internal/search/lexical`
- `internal/query`
- `internal/daemon/api`
- `internal/gen`

The checked-in golden records current edges without declaring them desirable.
The test fails on an added or removed cross-zone edge and requires explicit
regeneration after review. Later phases may only change it intentionally, and
the target state must prevent query, search/model and numerical/reference
packages from importing daemon adapters or generated protobuf packages.

## Baseline conclusion

The repository has reusable Raft, graph, journal, projection, lexical, query,
inference and testing machinery, but no target transaction authority, public
retrieval contract or authoritative vector store has been implemented. Phase 0
must preserve current behavior while creating executable evidence for the
replacement boundaries.
