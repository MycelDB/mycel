# MycelDB: Extraction of an Embedded Vector Database Engine

**Status:** Architecture proposal for discussion; implementation has not been approved.

**Date:** 2026-12-26 · **Tracking issue:** [mycel#484](https://github.com/MycelDB/mycel/issues/484)

**Recommendation:** Preserve the graph transaction coordinator (Option A). Start inside `internal/vector` with numerical scoring, then extract HNSW traversal. Keep format codecs with their current owners initially; move authoritative storage last, only after recovery and compatibility tests are in place.

## 1. Purpose

MycelDB currently contains substantial vector database functionality distributed across embedding, index, graph, semantic, retrieval and other packages. We want to consolidate the generic vector functionality into a well-defined embedded vector database engine, while preserving MycelDB's existing graph integration and distributed consistency guarantees.

There are three motivations:

1. **Architectural cleanliness:** establish coherent ownership of vector concepts, reduce coupling and make dependencies explicit.
2. **Future reuse:** make it possible to extract the engine into a standalone Go library and, potentially, eventually offer it as an external process.
3. **Testability and robustness:** allow vector storage, indexing, search, concurrency and recovery to be tested without requiring a MycelDB daemon, Raft cluster, containers or Kubernetes.

This document consolidates the architectural discussion so far. It distinguishes decisions agreed by the project owner from proposed design directions and questions still requiring analysis. The development agent should use it to continue the architectural discussion, examine the actual repository, and prepare a design and incremental migration plan before implementation.

## 2. Direction agreed with the project owner

The following is the principal architectural decision:

> The vector engine is an **embedded vector database engine written in Go**. Initially it will be developed within the MycelDB codebase, but it should be designed so that it can later become an independent Go library and possibly an external process. MycelDB depends on the vector engine, not the reverse. A neutral underlying library of genuinely shared concepts is permitted.

### 2.1 Dependency contract

- MycelDB may import the vector engine.
- MycelDB and the vector engine may both import a shared foundational package.
- The vector engine must not import MycelDB-specific packages, directly or transitively.
- The foundation must not import either the MycelDB subsystem or the vector engine.
- Neither the embedding/indexing implementation nor the physical vector store should know about MycelDB graph nodes, GQL, Raft, MycelDB's catalog or security principals.
- The public interface must be deliberate, clean and reasonably extractable.
- The engine should be independently compilable, usable and testable as Go code.

These rules apply to dependencies, not just directory names. Physically moving code while retaining indirect dependencies on MycelDB would not accomplish the objective.

```mermaid
flowchart TD
    M["MycelDB<br/>Graph, GQL, schema, security, Raft"]
    V["Embedded vector engine<br/>Vector storage, indexing, search"]
    F["Optional foundation<br/>Neutral, shared primitives"]
    M --> V
    M --> F
    V --> F
```

Dependency direction: the arrows indicate imports/dependencies, not data flow. No arrow may point from Vector or Foundation back to MycelDB.

### 2.2 Evolution

| Stage | Intent |
|---|---|
| 1 — Embedded package | Use `internal/vector` in the MycelDB Go module. Enforce the dependency boundary without creating a supported external import path. |
| 2 — Independent Go library | Extract and independently version the vector engine when the interfaces and behavior have matured. |
| 3 — Optional external process | Potentially expose the engine through a service API. This is a future possibility, not an initial requirement. |

Design for Stage 2 now, while avoiding decisions that unnecessarily preclude Stage 3. Do not prematurely make the embedded interface resemble an RPC protocol. Moving the engine across a process boundary introduces different performance, failure, transaction and durability semantics; it will require its own architectural decision.

## 3. Current repository observations

A preliminary review of the repository's main branch during the architecture discussion identified these areas:

| Current area | Apparent responsibility |
|---|---|
| `internal/embedding/model` | Embedding sets, instances, batches and associated metadata |
| `internal/embedding/numerical` | Vector validation, score calculation, encoding and numerical operations |
| `internal/embedding/storage` | Physical vector segments, integrity, compaction and snapshots |
| `internal/index/hnsw` | HNSW implementation, physical formats and testing |
| `internal/index/flat` | Flat index artifact codec and reader: the artifact contains sorted embedding IDs, not an independent exact search engine |
| `internal/index/storage` | Physical index artifacts, persistence and generations |
| `internal/index/model`, `internal/index/service` | Vector **and lexical** catalog/lifecycle orchestration |
| `internal/graph/storage`, `internal/graph/service` | Graph and embedding transaction coordination and recovery |
| `internal/semantic/vectorstore` | MycelDB-specific semantic vector storage integration |
| `internal/retrieval/service` | Coordinates query embeddings, exact scoring over eligible IDs, ANN reranking, freshness and authorization |

The preliminary inspection found indirect dependencies worth removing:

- HNSW imports `index/model`, which imports catalog and derived models.
- Numerical embedding operations import MycelDB's catalog model.
- Embedding models include references to MycelDB's derived data and definition models.
- Index services manage both vector and lexical indexes; the whole index subsystem should not be mechanically moved to the vector engine.

The Flat and HNSW format headers include Mycel generation, revision and security-population bindings. Splitting the generic algorithm from the codec avoids turning those fields into an engine API or silently changing old artifacts. Exact scoring is called from `internal/retrieval/service/operators.go`; that caller is a useful first integration point.

The repository already has precedent for enforcing package boundaries through architecture tests (see `internal/architecture/semantic_imports_test.go`). This feature branch starts from `develop` at `f4005dc`; before implementation, check the relevant host paths against `v0.27.5` (`bf8d818`). In particular, do not regress the release's index leader forwarding when integrating the adapter.

These are starting points for the development agent, not a comprehensive or immutable dependency inventory. Revalidate them against the current checkout, inspect the actual code and associated architecture documents, and identify direct and transitive dependencies before proposing changes.

## 4. Proposed target architecture

The following is a proposed long-term model, not a requirement to reorganize all of MycelDB in this refactoring.

```mermaid
flowchart TD
    API["MycelDB API, GQL, schema, authorization"]
    Q["Query and retrieval coordination"]
    T["MycelDB consensus and transaction coordination"]
    G["Graph engine"]
    A["MycelDB vector integration adapter"]
    V["Vector engine"]
    L["Lexical engine"]
    F["Optional shared foundation"]

    API --> Q
    API --> T
    Q --> G
    Q --> A
    Q --> L
    T --> G
    T --> A
    A --> V
    G -.-> F
    V -.-> F
    L -.-> F
```

The graph and vector engines participate in MycelDB's consistency architecture. Lexical search and vector search indexes may be derived projections rather than independent authoritative transaction participants.

The adapter is MycelDB-specific and lives outside the reusable engine. It translates between graph/catalog concepts and generic vector concepts and integrates vector persistence with the host transaction and recovery system.

### 4.1 Proposed ownership matrix

| Responsibility | Proposed owner |
|---|---|
| Vector representation, encoding, validation and numerical operations | Vector engine |
| Distance metrics, score orientation and normalization | Vector engine |
| Generic vector compatibility contract and vector-space properties | Vector engine |
| Physical vector segments, allocation and integrity | Vector engine |
| HNSW, exact search and other vector index algorithms | Vector engine |
| Physical vector index artifacts, building and searching | Vector engine |
| Vector-specific compaction and snapshot primitives | Vector engine |
| Graph entities and their association with embeddings | MycelDB |
| Schema embedding declarations, definition lifecycles and graph source references | MycelDB |
| Embedding generation and provider configuration | Inference/application subsystem; outside core vector storage and search |
| Security, authorization and tenant/domain mapping | MycelDB |
| Logical transaction authority and visibility in embedded mode | MycelDB |
| Raft proposal, replication, application and partition coordination | MycelDB |
| Cluster backup and coordinated snapshot boundaries | MycelDB |
| Hybrid lexical/vector retrieval and GQL execution | MycelDB |

Some existing concepts mix physical vector properties with MycelDB-specific policy. These require an explicit split rather than wholesale relocation. In particular, inspect embedding types, embedding sets and instances, index definitions, index generations, security populations and source revisions.

### 4.2 Generic engine model

A possible starting vocabulary is:

- **Vector:** a numerical representation.
- **VectorSpace:** dimensions, component encoding, normalization, metric and compatibility contract.
- **Collection:** a logical grouping of vectors, if justified by the engine's real requirements.
- **VectorID:** a stable opaque vector identifier.
- **Index:** a search structure over a defined vector population.
- **IndexGeneration:** a materialized version of a physical index.
- **SearchResult:** vector identifier and score/distance.

These names and abstractions are proposals, not final API requirements. The development agent should determine which are actually necessary given the existing implementation.

The engine should be able to associate vectors with stable opaque identifiers without understanding whether they represent a page, graph node, edge, document, image, product or other source. It should not import MycelDB types merely to represent those identifiers. Generic versions, namespaces and revision tokens are acceptable where the engine genuinely needs them; graph revision semantics and scope mapping belong to the host adapter.

Embedding management and embedding generation should be distinguished. The engine must work when supplied with precomputed vectors, with no inference service or external model calls required for its core operation.

## 5. Optional foundation package

The agreed dependency architecture permits a lower-level package used by both MycelDB and the vector engine. Do not create it in the first tranche. Require a named second consumer and a concrete, domain-independent contract before extracting a shared primitive.

Potential candidates include:

- binary encoding and checksum primitives;
- memory mapping and file synchronization utilities;
- generic storage and fault injection infrastructure;
- genuinely domain-independent identifiers or durability primitives;
- neutral observability interfaces, where justified.

Do not use the foundation as a dumping ground. A type being referenced by two subsystems is not sufficient reason to move it there.

For example, a graph node identifier or MycelDB consistency domain belongs to MycelDB; distance metrics belong to Vector; a generic checksum implementation could belong to Foundation. Do not move application-specific catalog, transaction or security semantics into Foundation simply to bypass dependency tests.

If Foundation later becomes a separate module, it should be independently meaningful, versionable and dependency-neutral.

## 6. Package and API boundaries

One possible initial repository layout:

```text
mycel/
  cmd/
  internal/
    graph/
    clustering/
    query/
    semantic/
    retrieval/
    vectorintegration/      # optional host adapter; can begin at existing call sites
    vector/                 # embedded engine, not a public Go import path
      numerical/            # first milestone: contract, encoding and scoring
      hnsw/                 # later: traversal, not the Mycel artifact envelope
  go.mod
```

[`scripts/check-public-surface.sh`](../../../scripts/check-public-surface.sh) rejects top-level Go packages outside `cmd/` and `internal/`. Keep that gate unchanged. Test the engine using an ordinary Go caller inside the module, with no daemon, providers, or Raft. Export only the Go symbols the internal caller needs. A separately supported public library, including its compatibility policy, is a later decision.

Distinguish three interface categories:

| Interface | Audience | Intent |
|---|---|---|
| Consumer interface | Internal Mycel callers today; applications only after a separately approved library extraction | Begin with the numerical contract used by retrieval. Introduce storage/search operations only when a real caller exercises them. |
| Host integration API | MycelDB or another embedding database host | Participate in externally coordinated durability, transactions, visibility, recovery and snapshots. |
| Private implementation interfaces | Vector engine itself | Storage layouts, indexing internals and algorithms. |

A major design task is determining the minimum host integration contract that preserves MycelDB's current transaction protocol. A separate full standalone transaction coordinator is **not** required in the initial refactoring; it may later be layered on top of the same storage primitives.

Avoid abstracting every internal detail for hypothetical future consumers. The current MycelDB integration is the first real consumer and should inform the interfaces.

## 7. Raft and vector persistence

### 7.1 Fundamental design principle

**Raft replicates committed logical mutations of authoritative vector data, rather than replicating the vector engine's physical files.**

MycelDB owns Raft and the host transaction coordinator. Each replica that hosts the relevant partition has a local vector engine/store. The replicas apply the same committed logical mutation sequence to their own local storage.

```mermaid
flowchart TD
    C["Client / embedding producer"] --> P["MycelDB leader<br/>Validate and propose mutation"]
    P --> R["Raft group<br/>Replicate and commit command"]
    R --> A["Replica A<br/>Apply committed command"]
    R --> B["Replica B<br/>Apply committed command"]
    R --> D["Replica C<br/>Apply committed command"]
    A --> VA["Local vector engine and files"]
    B --> VB["Local vector engine and files"]
    D --> VD["Local vector engine and files"]
```

Mycel resolves the owning partition and, when required, forwards the authenticated operation and rechecks ownership on the target. Keep that policy outside the engine; extracting vector code is not a fix for missing RPC forwarding. The vector engine knows nothing about Raft leaders, followers, partitions, log indexes or networking. The MycelDB integration may use generic revision/ordering tokens to express what must be applied and visible.

Replicas must converge on logical data and authoritative metadata. Identical physical segment layouts or HNSW graph topology on all replicas are not required unless some existing protocol explicitly imposes that constraint. Audit the existing formats and references before assuming this property.

### 7.2 Existing MycelDB mechanism to preserve

A preliminary review showed the following existing path:

1. Embedding mutation records include vector bytes and relevant embedding metadata.
2. The embedding transaction service constructs and proposes a versioned graph commit command through the appropriate Raft partition when Raft is enabled.
3. The Raft state machine applies the committed command to the local graph transaction subsystem.
4. The local transaction appends vector bytes to physical vector segments, along with the relevant metadata and local references.
5. The participating storage segments are synchronized before the transaction's durable commit record is written and synchronized.
6. Committed state and its revision become visible.

Relevant source files for follow-up:

- [Embedding transaction admission and proposal](https://github.com/MycelDB/mycel/blob/main/internal/graph/service/embedding_transactions.go)
- [Graph Raft state machine and application](https://github.com/MycelDB/mycel/blob/main/internal/graph/service/raft.go)
- [Embedding mutation preparation and vector append](https://github.com/MycelDB/mycel/blob/main/internal/graph/storage/embedding_txn.go)
- [Local transaction commit sequence](https://github.com/MycelDB/mycel/blob/main/internal/graph/storage/txn.go)
- [Raft snapshot and restoration](https://github.com/MycelDB/mycel/blob/main/internal/graph/service/raft_snapshot.go)

This is a valuable existing foundation. The proposed refactoring should initially preserve these semantics and determine how to relocate physical vector persistence behind a clean engine boundary. Do not replace a working transaction protocol simply because package ownership changes.

### 7.3 Logical data vs. physical locations

Raft commands should contain the stable logical identity, contract, operation and actual vector contents necessary to replay the transaction deterministically. External model inference, local time-dependent decisions or physical allocation decisions should not be required to apply a replicated command.

The vector engine can handle the physical organization of bytes, including:

- segment creation and allocation;
- checksums and data format validation;
- physical reads and writes;
- durability synchronization;
- compaction and storage retention;
- pinned snapshots/read handles.

A logical vector ID and its physical storage address are different concepts. The host transaction must be able to recover the association between the committed ID and the local durable data. Physical references used for local recovery must not accidentally become replicated logical identities.

### 7.4 Raft payload size

Replicating vector bytes carries a cost. A 1,536-dimensional Float32 vector occupies 6 KiB before metadata and serialization overhead; one million such vectors occupy 6.144 GB (decimal) before overhead and replication.

The inspected code already included admission limits of 4 MiB default and 8 MiB hard maximum command size, and 256 default / 1,024 hard maximum vectors per command. Revalidate these constants against the current code, and retain the complete admission rules, including the byte-based limit that can constrain batches earlier than the vector-count limit.

For the initial extraction, preserve direct replication of bounded vector mutations through Raft.

An out-of-band segment-transfer design with Raft committing hashes/references could be considered if scale later warrants it. However, that requires a separate durable distribution protocol guaranteeing referenced bytes remain available across failures, replay, failover, membership changes and snapshot restoration. Do not introduce it during this refactoring.

## 8. Transaction authority, durability and visibility

This is the most important design area still to be resolved in detail.

### 8.1 Two architecture options

**Option A — Preserve today's transaction coordinator during extraction**

```mermaid
flowchart TD
    R["MycelDB Raft"] --> T["Existing graph transaction coordinator"]
    T --> G["Graph storage"]
    T --> A["MycelDB vector adapter"]
    A --> V["Vector storage engine"]
```

This is the recommended initial migration path. Extract vector functionality while preserving the existing transaction decision, recovery procedure, persistence formats and revision/visibility semantics.

**Option B — Establish a neutral MycelDB transaction engine**

```mermaid
flowchart TD
    R["MycelDB Raft"] --> T["MycelDB transaction coordinator"]
    T --> G["Graph storage"]
    T --> V["Vector storage via host integration"]
    T -.-> O["Other authoritative storage engines, if justified"]
```

This is a plausible longer-term architectural direction: transaction coordination is a database-wide responsibility rather than intrinsically a graph-storage responsibility. It could also accommodate other authoritative engines in the future.

**Proposal:** agree on the long-term direction but implement Option A first. Do not make extraction of the vector engine contingent on rewriting the transaction coordinator. Discuss this choice explicitly with the project owner.

### 8.2 Embedded mode invariant

In MycelDB, there must be **one authoritative logical transaction commit decision**, not independent graph and vector commits that might disagree after a crash.

An illustrative local apply sequence:

```mermaid
sequenceDiagram
    participant R as MycelDB Raft
    participant T as Host transaction coordinator
    participant V as Vector engine
    participant G as Host metadata/storage
    R->>T: Apply committed logical mutation
    T->>V: Prepare/append vector bytes
    V-->>T: Local durable-reference information
    T->>G: Prepare metadata and other records
    T->>V: Synchronize prepared vector data
    T->>G: Synchronize participating records
    T->>G: Persist and sync authoritative commit decision
    T->>T: Publish committed revision/visibility
    Note over T,V: Uncommitted prepared data is not logically visible
```

This sequence illustrates the design contract, not a prescribed new API or a claim that existing functions have exactly this shape.

The contract should define:

- how vector data is staged/appended and synchronized;
- the representation and lifetime of local physical references;
- how a host commit decision makes data visible;
- idempotent replay and mutation identity;
- the handling of aborted/uncommitted staged bytes and their eventual cleanup;
- recovery after a crash between append, sync, commit record and publication;
- behavior when a committed Raft command encounters local storage failure;
- the association between applied progress, durable state, revisions and reader visibility;
- concurrency, read snapshots, compaction, deletion, pinning and retirement.

Before moving authoritative storage, require two crash oracles over a transaction containing both graph and vector changes. (1) After vector append or sync but **before a durable local commit decision**, prepared bytes must not be discoverable by a reader, even on reopen. A command already committed by Raft can still become visible by replay. (2) **After durable commit but before visibility publication**, reopen and replay must expose graph and vector together at the committed revision, exactly once. Verify public reads and the recovered ID-to-bytes mapping, not just file existence.

A local I/O failure applying a committed command must not be treated as a successful application or silently skipped. Define a safe failure, retry/recovery and serving-readiness policy consistent with the existing MycelDB guarantees. The committed Raft command may need to be replayed; replay must not duplicate logical effects.

### 8.3 Standalone mode

Eventually the vector library may provide an independently usable database façade that owns its own local transaction decision and recovery. The same physical storage and indexing engine should support embedded use and standalone use without imposing a second commit authority in embedded mode.

| Concern | MycelDB embedded mode | Future standalone mode |
|---|---|---|
| Logical transaction coordinator | MycelDB | Vector database façade |
| Consensus | MycelDB Raft | None by default |
| Physical vector persistence | Vector engine | Vector engine |
| Visibility and recovery decision | Host-coordinated | Standalone local coordinator |
| Index construction and search | Vector engine | Vector engine |

The standalone façade and independent transaction protocol are future work unless explicitly required for a small extraction proof of concept. The first milestone only needs a daemon-free numerical test and a real retrieval caller. A reopen-and-search example belongs to a later storage milestone; it need not introduce an independent transaction coordinator.

## 9. Authoritative vectors, derived indexes and query semantics

Separate authoritative material from rebuildable acceleration structures:

| Concern | Authoritative data | Derived vector index |
|---|---|---|
| Content | Vector bytes and committed identities/metadata | HNSW or other physical index artifacts |
| Recovery | Must be recoverable from committed state and consistent snapshots | Rebuildable from authoritative data, subject to catalog/configuration |
| Replication | Logical data mutations through Raft | Replicate authoritative definition/lifecycle decisions as required; do not require replication of the physical index topology |
| Local persistence | Required for durability under the host protocol | Valuable for fast reopening, but rebuildable |
| Freshness | Defined by committed/visible state | Tracks build and applied revisions or equivalent progress |

An index can lag the authoritative store only under a documented policy. Agree on how MycelDB picks a query's read boundary, whether search must wait for the index, use exact search or another complete fallback, or explicitly permit a stale result. Do not silently serve stale indexes as complete results for newer authoritative data.

Mycel selects the authorized traversal population and pins the data/security read boundary before search. Pass the engine that bounded population or a matching pinned index handle, not a global index to search and filter at the end. Traversal eligibility is distinct from a result predicate: removing unauthorized neighbors after top-K selection can also displace valid results. Test that traversal never crosses the security-population boundary, that authorized eligible hits retain their ranking, and that budget exhaustion is reported according to the existing contract. See the [existing retrieval design](../../design/semantic-refactoring.md).

Security and filtering remain host concerns even where filtering or population membership is implemented using a generic engine facility. Preserve existing permissions, tenant isolation, search population constraints, deletion behavior and score/relevance semantics. The engine should not import MycelDB security models.

## 10. Snapshot, recovery, backup and compaction

The vector engine should provide generic mechanisms to export, validate and restore storage snapshots and to pin/read consistent material where required. MycelDB decides the coordinated checkpoint boundary, associates it with the appropriate partition and applied/visible revision, and ensures that authoritative vector data and host metadata correspond to the same recoverable cut.

Audit the current snapshot implementation and formats before defining the final API:

- snapshot of authoritative vector bytes and associated committed metadata;
- identity and integrity validation;
- protection of live/pinned snapshots during compaction and retirement;
- installation and reopening after a restart or replica restoration;
- replay of subsequent committed operations;
- index rebuild or reuse at the proper revision.

A MycelDB snapshot cannot be declared usable merely because vector files were copied. The host and the vector engine must agree on which data is committed, and all referenced authoritative bytes must remain recoverable. Likewise, compaction must not remove data referenced by committed records, active readers, snapshots or an applicable recovery boundary.

## 11. Compatibility and non-goals

Treat the initial work as a behavior-preserving architectural refactoring.

Unless a separate change is identified, justified and approved, do not change:

- on-disk vector, graph or index formats;
- Raft command encoding or replay semantics;
- snapshot and backup compatibility;
- external APIs or GQL/query semantics;
- authorization, partition routing or data ownership;
- embedding lifecycle, consistency, visibility and durability guarantees;
- search score semantics or index behavior.

The extraction is **not** an authorization to introduce a new service, consensus implementation, transaction protocol, inference stack, complete standalone database product, or lexical-engine rewrite.

## 12. Questions to discuss before implementation

The project owner and development agent should agree on the following:

1. **API:** What is the smallest internal consumer interface and host integration contract that supports actual MycelDB callers without importing MycelDB-specific types? What would need a separate decision before public extraction?
2. **Concept ownership:** Which parts of the existing embedding type, definition, set, instance and index-generation models belong to Vector, and which remain MycelDB-specific? How will the adapter translate them?
3. **Transaction coordinator:** Can extraction preserve today's coordinator without introducing independent commit authority? What precise local commit, sync, reference and visibility contracts are necessary?
4. **Recovery:** How do command identity, replay, snapshots, committed metadata mappings, prepared data and compaction interact across all failure points?
5. **Index lifecycle:** Which index generation and population concepts are generic physical indexing concerns versus MycelDB catalog/security/projection policy? How is lag handled?
6. **Foundation:** What concrete shared primitives are needed, and can they remain genuinely neutral? Which should stay private to one engine?
7. **Packaging:** What names, import paths and visibility rules best preserve a minimal public API and ease eventual module extraction?
8. **Compatibility:** Is every proposed change compatible with existing stores, snapshots, Raft logs, API clients and query behavior? Identify any exceptions up front.
9. **Performance:** How will the agent measure existing and post-refactor throughput, latency, recall, memory consumption, storage overhead, recovery behavior and index build time?
10. **Scope:** Which parts of standalone functionality are required to demonstrate architectural independence now, and which will be deferred?

## 13. Proposed incremental migration strategy

Use vertical slices: keep the existing Mycel caller working against each extracted piece before moving the next one. The following gates are proposals for owner review, not a release commitment.

| Phase | Work | Acceptance gate |
|---|---|---|
| 0 — Baseline | Audit dependencies and transaction/persistence boundaries; record relevant behavior and tests | Owner reviews ADR and migration plan before code moves |
| 1 — Scorer and import boundary | Translate the Mycel embedding type to a neutral numerical contract; call the scorer from the existing retrieval path | Fixed inputs give identical Float32 bytes (including signed zero and subnormals), raw metric/orientation, relevance and ranking. Compare throughput and allocations against baseline. A Go-only test and transitive import gate pass. |
| 2 — HNSW traversal | Extract traversal over opaque IDs; retain current HNSW/Flat codecs and host lifecycle metadata | Reopen existing artifacts; preserve recall, authorized traversal, tie handling, eligibility and candidate limits. Exact search remains the reference. |
| 3 — Host and recovery contract | Exercise the unchanged storage path and document the commit, local-reference and pinned-read contracts | Both crash oracles in §8.2 pass. Restore a pre-refactor snapshot and replay subsequent commands; verify IDs, vector bytes and revisions. Capture legacy fixtures before any storage move. |
| 4 — Authoritative storage last | Move physical segment primitives behind the tested host contract, keeping one transaction coordinator and existing formats | Repeat phase 3 against the extracted path. Held readers/snapshots survive compaction; compare reopen, recovery and allocation costs. No new writer format or public API. |
| 5 — Qualification | Validate crash/replay and multi-replica behavior; run independent vector-engine examples and regression benchmarks | No unacceptable correctness, performance or operational regression |
| 6 — Future work | Consider independent module/repository; discuss standalone transaction façade or external process | Separate architectural approval |

Prefer small independently reviewable changes. Keep the current behavior and tests operational throughout as far as practical. Do not remove the old code until the new dependency path and behavior have been verified.

## 14. Testing and architectural enforcement

### 14.1 Vector engine independently

- Numerical correctness and contract validation.
- Exact search and ANN recall/ranking, including existing HNSW qualification tests.
- Closing and reopening persisted vectors and indexes.
- Concurrent reads/writes and read-handle lifetime.
- Integrity checking, corruption handling, compaction and reclamation.
- Fault injection and crash/restart behavior at the physical storage boundaries.

For the scorer, a Go test inside the module should be sufficient: supply precomputed vectors and a neutral numerical contract. Once storage moves, extend the internal test harness to persist, reopen and search without a daemon. Neither demonstration requires a public package or a standalone database façade.

### 14.2 MycelDB integration

- Preserve embedding set and batch lifecycle semantics, source mappings and security constraints.
- Verify transaction visibility and durable commit semantics.
- Inject crashes after append, after sync, after commit-record persistence and before visibility/progress publication.
- Verify that retries and recovery cannot create duplicate committed records or expose uncommitted data.
- Verify coordinated snapshots, backups, restoration, compaction and index lifecycle.
- Verify search revision policy, filtering and result semantics.

### 14.3 Distributed MycelDB

- Test committed command application and replay.
- Test crash, restart, leader failover and replica convergence.
- Test snapshots and restoration for a follower/replacement replica.
- Test behavior under local I/O failure, lag and incomplete index generations.
- Verify bounded batch admission and preserve replicated consistency guarantees.

### 14.4 Dependency and regression gates

Add architecture tests that inspect the direct **and transitive** import graph of the vector engine and optional foundation. The vector package must not depend on MycelDB-specific packages, including via ostensibly generic index, catalog or model wrappers.

Use the existing architecture tests as a precedent. A significant outcome is that the vector subsystem can be tested as native Go code without booting the MycelDB distributed system.

Compare measured pre/post-refactoring performance, especially any additional copying, allocations or synchronization introduced by the interface boundary. Do not invent performance targets without baseline measurements.

## 15. Handoff to the MycelDB development agent

**Please continue the architectural discussion before starting the implementation.**

The project owner has agreed to the embedded vector engine, strict dependency direction, clean interfaces, future extractability and the option of a neutral shared foundation. The other architectural decisions in this document are proposals requiring repository-grounded evaluation.

Start with the current repository and its development instructions. Identify any conflicts with existing architectural decisions or guarantees; do not discard them without discussion.

Produce three deliverables:

1. **Current-state architectural audit**
   - Map the real dependency graph of vector-related packages.
   - Identify generic functionality, host-specific functionality, and potentially shared primitives.
   - Trace the current Raft mutation, local transaction commit, storage, visibility, snapshot, backup, index lifecycle and recovery paths.
   - Identify risks, existing tests, and which persisted formats or public contracts must remain unchanged.

2. **Proposed architecture decision record (ADR)**
   - Provide the proposed dependency and package boundaries.
   - Describe consumer and host integration contracts with concrete Go interface sketches.
   - Establish responsibility and ownership for data, transaction authority, durability, lifecycle, recovery, snapshots and index freshness.
   - Discuss alternatives, tradeoffs and open questions, including whether any foundational package is warranted.
   - Identify deferred decisions for future independent library and process deployment.

3. **Incremental migration and qualification plan**
   - Map current packages/files to proposed destinations and adapters.
   - Sequence changes with explicit prerequisites, acceptance criteria and tests.
   - Identify compatibility and rollback concerns.
   - Define baseline and post-change correctness/performance qualification.

Present these deliverables to the project owner for discussion and approval before starting a broad implementation. The goal is a genuinely reusable vector engine, not just an organizational move of directories.

---

**Review scope:** This document synthesizes the architecture conversation and selected source files inspected during it. It is not an exhaustive source audit or verified final specification. The development agent must validate the details against its current working tree.
