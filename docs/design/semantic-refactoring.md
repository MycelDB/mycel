# MycelDB — Retrieval and Storage Technical Design

**Technical design baseline 2.1 | 11 December 2026 | Agreed architectural direction**

## Executive summary

MycelDB is a generic distributed graph database with native lexical and semantic retrieval. This specification consolidates the agreed redesign: authoritative graph and embedding data, revision-aware derived data, native search engines, replica-local acceleration structures and a shared query planner. Commonfolio is the motivating workload, not a dependency of the database.

The central hypothesis is that intelligent summaries and significant-insight embeddings can reduce the globally indexed vector population while detailed lexical indexing and graph expansion preserve useful retrieval recall. Detailed vectors remain available for exact refinement. This is a hypothesis to benchmark, not a demonstrated performance result.

The design permits major refactoring of the existing implementation; backward compatibility is not required at this pre-product stage. This is a target architecture, not an audit of the current code. Interface names, YAML, physical encodings and numerical thresholds are illustrative unless explicitly identified as invariants.

## 1. Architecture and boundaries

The daemon is implemented in Go, exposes gRPC, and uses Raft for replicated logical mutations. GQL, typed search requests and reusable Search Profiles compile into a common logical plan and specialized physical operators.

```text
Applications / Commonfolio / Mycel Console
                  |
        gRPC / GQL / Search Profiles
                  |
        Catalog and query coordinator
                  |
       Shared optimizer and execution
          /          |          \
       Graph       Lexical      Vector
          \          |          /
     Transaction and snapshot coordination
                  |
  Authoritative graph, catalog, embedding stores
                  |
      Raft + committed change journal
                  |
  Replica-local indexes and maintenance workers
```

Shared capabilities are transaction coordination, derived-data dependencies, index management, committed change journal, segment management, index read views, candidate sets, resource scheduling and controlled inference access. Specialized engines retain control over their physical formats and algorithms. MycelDB owns its native lexical engine and its inference invocation control plane; low-level libraries for Unicode, stemming, compression and numerical kernels are permitted. MycelDB manages configured provider endpoints, encrypted credentials, grants, profiles, budgets, usage evidence and invocation for semantic retrieval, embedding maintenance and database automation. Applications may also generate and publish derived data or vectors through authorized APIs, but external generation is an additional mode rather than the exclusive architecture.

Mycel Console is a version-pinned operator client, not an authority. Its React UI and Tauri/Rust bridge consume the same public APIs and SDK contracts as other clients; they do not duplicate lifecycle, validation, authorization, retry, migration, revision or storage decisions and do not justify Console-only daemon endpoints. The Tauri layer is a narrow typed adapter that keeps credentials and raw vectors out of browser persistence and diagnostics. Mycel Lab is the deterministic cross-repository acceptance and qualification harness; it does not define production semantics or transfer approval from an older contract.

## 2. Transaction and durability model

Use snapshot isolation with MVCC or equivalent snapshot primitives and optimistic write-conflict detection. Full serializability and permanent temporal history are not requirements. Start with one consistency domain; general cross-Raft-group transactions are deferred. Integrity constraints and source publication preconditions must be checked at authoritative commit, not merely at the initial read snapshot, to avoid write skew. DBMS-scoped catalogs may authorize partition-owned dependents through durable global usage claims as described below; this is a conservative multi-step coordination protocol, not a general cross-group transaction.

Each data consistency domain uses one authoritative transaction substrate and commit log. Graph, schema/catalog, dependency, embedding metadata, authoritative vector bytes and the logical change batch may use specialized physical record families and segments, but they do not have independent commit decisions or visibility rules. A deterministic Raft command validates against committed state, appends hidden records to every participating family, syncs those records, appends and syncs one authoritative transaction commit record, and only then publishes the revision and visible commit watermark. Readers resolve only records reachable through a durable commit record and therefore never observe a partially applied transaction. Recovery ignores or reclaims uncommitted prepared records and must complete every durable committed transaction before readiness. This design deliberately avoids a generic local two-phase commit protocol between independent databases. Raft ordering alone is still insufficient: snapshots and Raft-log compaction must preserve the authoritative commit log, participating family data and journal boundary through the same watermark.

A data `Revision` is a domain-local committed-transaction sequence allocated deterministically during authoritative Raft apply after validation succeeds. Only successfully committed authoritative transactions consume a revision; an idempotent duplicate command returns its original revision. The public revision is not a raw Raft log index and there is no global sequencer across future shards. Support entity, payload, property and edge revisions; stable property identities survive renames. Retain historical versions only as needed for active snapshots, recovery and supported retention. Bound snapshot lifetime and garbage-collection pressure.

Read-your-writes and read-after-write are required within the supported consistency contract. Pure graph reads in a read-write transaction use the existing bounded private graph overlay. The initial replacement lexical, vector, semantic, hybrid and Search Profile retrieval paths explicitly reject read-write transactions rather than ignore private writes; section 23 defines the accepted boundary and future extension requirements. Replica routing must honor requested revisions and readiness. Data visibility and security visibility use separate revision domains: an ordinary snapshot selects historical authoritative data, while authorization, access revocation and security invalidation are evaluated against a current linearizable security context composed of monotonic revisions from the relevant authorities. An ordinary MVCC deletion is visible to snapshots before its deletion revision and invisible at or after it; an explicit security invalidation or erasure creates a current non-historical deny record that excludes the entity and its derived representations from every snapshot.

## 3. Generic derived-data dependencies

Derived values are generic graph data with provenance, not an embedding-specific feature. A page summary may depend on its payload; a daily summary may depend on the membership and content of journal entries. Graph cycles are allowed, but derivation dependencies must be acyclic.

- DataRef identifies a source entity, declared stable field, permissive dynamic path, payload, edge or collection. Declared roots may carry a canonical JSON Pointer subpath; a dynamic path is not rename-stable and is restricted from durable contracts as described below.
- SourceSnapshot records source identity and revision; optional fingerprints aid change detection.
- DerivationProvenance records source snapshots, generation contract/version and publication metadata.
- Collection dependencies track both membership changes and member changes.
- Same-entity dependencies can be compiled from schema; dynamic cross-entity dependencies require explicit reverse dependency records.

Freshness is independent of generation job status and lifecycle: MISSING, CURRENT, STALE, INVALID. Effective freshness is transitive: a vector matching an outdated summary is itself effectively stale. Ordinary edits may retain old derived data under ALLOW_STALE; CURRENT_ONLY excludes it. Invalid data is never eligible. Ordinary deletion follows MVCC snapshot visibility and invalidates current/future derived eligibility at its deletion revision. Access revocation and explicit security invalidation or erasure use the current security revision and require immediate logical exclusion from every snapshot, with physical cleanup asynchronous and prioritized.

Graph saves do not wait for AI. Mycel-managed semantic maintenance and automation workers may discover stale/missing data, read source snapshots, invoke an authorized inference profile, generate results and publish with commit-time source revision validation. External workers may use the same discovery and publication contracts when a definition permits external generation. Provider calls and other external side effects never occur inside deterministic Raft apply; they occur before a preconditioned authoritative publication, and obsolete publications are rejected. MycelDB owns database automation and inference invocation but does not embed application-specific Commonfolio workflow semantics in the engine. Begin with same-entity dependencies, then cross-entity and collection support. Measure invalidation fan-out; cached freshness must never override authoritative validation.

## 4. Embedding catalog and schema

### 4.1 Embedding types

EmbeddingType is a runtime-registered numerical and semantic contract: ID, name, SpaceID, format, dimensions, default metric, normalization and metadata. Compatibility is explicit; equal dimensions do not imply compatible spaces. Model/preprocessing identity and structural fields are immutable; descriptive metadata may change. Multiple types coexist during migration.

Embedding types are DBMS-scoped and have one authoritative global catalog backed by one system-wide Raft group. The catalog may reside in the existing system partition or a dedicated global catalog partition, but it is never independently authoritative in data partitions. Partition-owned definitions pin the exact immutable type identity and structural fingerprint, so vector validation and query execution do not require a global catalog read on the hot path.

Lifecycle: ACTIVE -> DEPRECATED -> RETIRED -> DELETED; no DRAFT state is required initially. A partition-owned root resource that establishes an independent lifetime dependency on a type requires a durable global usage claim tied to the exact type, target partition, root resource identity and idempotent operation identity. Claim-owning roots include definition versions and any index/profile/standalone collection version that directly pins a type without an already claimed owning definition. Embedding sets and vectors beneath a claimed definition do not create per-instance global claims; the root cannot release its claim until all local dependents are removed. Claim issuance is the ordering point relative to deprecation: a claim granted before deprecation may complete afterward, while DEPRECATED blocks new claims and allows existing uses; reactivation is supported. Claims are durable references, not wall-clock leases.

Retirement and deletion are coordinated long-running operations, not cross-group transactions. Retirement first blocks new claims, enumerates every unresolved claim, reconciles reserved claims, fences or retires operational dependents in their owning partitions, waits for durable acknowledgements and only then marks the type RETIRED. An unavailable partition or unresolved claim blocks completion. Retired types permit read/export/delete but no new vectors, managed generation, searches or dependent activation. Deletion requires zero live or unresolved claims and preserves a permanent tombstone; IDs are not reused.

Register known types through versioned, idempotent seed migrations using the normal registration path. Stable IDs, no silent overwrites or reactivation. Catalog entries and usage claims are durable, cached and Raft replicated. Release a claim only after the dependent resource is durably deleted in its owning partition; a failed release may leak a conservative claim but must never permit unsafe retirement or deletion. No specific provider catalog is mandated.

### 4.2 Embedding definitions

EmbeddingDefinition has a stable logical ID and current version pointer. EmbeddingDefinitionVersion fixes the resolved type, source selectors, cardinality and preprocessing/chunking contract. Multiple named definitions can target one field; multiple instances can belong to one definition. Single cardinality means zero or one, multiple means zero or many; default single, not required.

Schema defaults can be inherited from schema, node/edge type, property or payload, with explicit overrides. Compile to concrete type IDs and canonical structural fingerprints. Enablement is separate from type selection. Schema changes create versions only for affected definitions; removal deprecates rather than destroys data. Standalone definitions outside schema remain an open extension.

Version lifecycle: PREPARING -> ACTIVE -> DEPRECATED -> RETIRED -> DELETED. Preparing versions can be populated, indexed and explicitly tested; abandonment is allowed. Replacement activation is explicit and atomic with the current pointer and optional predecessor deprecation. Initial activation may be automatic. Track coverage, completeness and freshness separately.

```yaml
defaults:
  embeddings:
    type: openai.text-embedding-3-small.1536
node_types:
  page:
    properties:
      summary:
        type: string
        derived: {sources: [payload], generation: mycel_automation,
                  inference_profile: significance-summary-v1}
        embeddings:
          - name: discovery
            generation: {mode: mycel_managed, inference_profile: page-embedding-v1}
    payload:
      type: text
      embeddings:
        - name: content
          cardinality: multiple
```

### 4.3 Managed inference invocation

MycelDB owns an inference access subsystem for query embeddings, managed embedding generation and database automation/procedures. The subsystem maintains versioned inference profiles, endpoints, models/capabilities, encrypted credential references, credential grants, authorization policy, provider budgets and append-only usage/attempt evidence. A profile resolves to an embedding type-compatible model route; provider endpoint or credential changes do not alter vector-space compatibility, while model/preprocessing changes require an explicit compatible type/definition transition.

Provider invocation is an external side effect and MUST NOT run inside deterministic Raft apply. Before invocation, resolve and authorize the principal, profile, endpoint, capability and credential grant; reserve configured request/concurrency/token/time/cost budget; then recheck revocation immediately before credential access/provider effect. Record bounded sanitized attempt evidence and conservatively retain ambiguous reservations. Validate returned vector dimensions, numerical values, type compatibility and normalization before authoritative publication. Provider bodies, secrets, prompts/source text and raw query vectors must not enter logs, diagnostics or Raft commands except where vector bytes are intentionally committed as authoritative embedding data.

Managed stored-embedding generation is asynchronous to graph commits. A committed source change invalidates dependencies and enqueues or exposes work; a worker pins source revisions, invokes the provider and publishes an embedding set with source preconditions. Query embedding is synchronous within the search request deadline: natural-language query text is embedded through the profile pinned by the selected definition/index/Search Profile. Callers may alternatively supply an already generated typed query vector when authorized. Multiple compatible retrieval paths should reuse one query embedding per resolved type/profile; incompatible spaces require separate invocations. Provider failure, denial, budget exhaustion or timeout is explicit, and a hybrid/profile path may be skipped only when its declared policy permits degradation.

### 4.4 Accepted managed-inference integration decision

Inference control-plane resources have stable logical identities and immutable versions. Inference profile, endpoint, model, capability and provider-budget structural or configuration changes create versions with explicit active pointers and lifecycle; operational health, temporary enablement and current revocation are separate current-state overlays. Credentials use immutable encrypted secret versions, while credential grants and inference policies carry monotonic revisions and revocation state. Definitions and Search Profiles pin an exact inference-profile version. A directly type-bound profile version is a global embedding-type claim-owning root unless it is an inseparable child of another already-claimed root.

An embedding inference-profile version fixes operation and usage modes, the exact embedding type and fingerprint, model and preprocessing contract, privacy requirements, parameter ceilings and deterministic route-selection/failover policy. Equal dimensions, provider names or mutable model aliases never establish compatibility. Endpoint configuration and credential rotation may preserve a definition when the model, preprocessing and output-type contract are unchanged. A changed model or preprocessing contract creates a new profile version, embedding type and definition transition. A new provider model revision may remain on an existing type only through an explicit attestation that the immutable model/preprocessing/output contract is unchanged plus validation; dimensions or names alone never suffice. Provider alias drift that cannot be verified is an operational risk and must be fenced or migrated rather than silently accepted.

Planning resolves the pinned profile and required output contract without provider effects. Invocation resolution uses explicit configured priority and stable tie ordering rather than incidental catalog/key order, and selects only current endpoint/capability/credential/grant state compatible with the pinned profile. Query calls run as the caller. Managed maintenance runs as a dedicated service principal with an explicit on-behalf-of resource/space identity, and both identities must be permitted for source access, profile use and credential grants. External publishers never receive Mycel-managed provider credentials.

Every provider effect has one stable logical request identity and one unique attempt identity. Each daemon-owned budget scope has one serialized accounting authority. Attempt admission and conservative request, retry, concurrency, batch, token, duration and cost reservation commit atomically in that authority before secret or provider access. Immediately before provider access, Mycel rechecks current authorization and revocation, resolves the exact active endpoint and secret versions, and durably appends a provider-start authorization fence. Plaintext secret material is decrypted only after that fence. Rotation may move new attempts to a new endpoint/secret version without changing the embedding contract; an immediate revocation blocks any admitted attempt that has not durably crossed the provider-start fence.

The authoritative append-only attempt stream uses `RESERVED`, `START_AUTHORIZED` and terminal `SUCCEEDED`, known `FAILED`/`CANCELED`, or `AMBIGUOUS` evidence. Usage records and metrics are projections of this stream rather than a second authority. Reusing an attempt identity returns its durable state and never invokes the connector again. A retry uses a new attempt identity under the same logical request, consumes retry budget and is permitted only by policy. Connectors do not transparently retry after request bytes may have reached a provider unless that provider has a verified idempotency contract. A crash after the provider-start fence or a timeout/cancellation after possible transmission is ambiguous: conservative token, time, cost and provider-concurrency charges remain in the operation scope. Local scheduler capacity may be released when no local call is executing, but that does not refund provider accounting.

Persisted attempt evidence is bounded and allowlisted: logical IDs, resource/version IDs, current authorization revisions, counters, timings, price definition, route evidence, bounded provider request identity and outcome category. It never contains arbitrary metadata, raw connector/provider errors, credentials, prompts, query/source text, provider bodies or vectors. Budget limits compose by taking the strictest server hard limit, policy, profile, definition/Search Profile, operation and caller-lowered request limit. Client-created accounting scopes are not public; retrieval, maintenance, automation and procedure owners create their own scopes.

Query embeddings are memoized only within one retrieval execution initially. Reuse requires the same profile version, type fingerprint, preprocessing contract, effective parameters, principal/current-security context, budget context and exact input. Every consuming path is authorized independently even when it shares the provider result, and the reuse group incurs one provider attempt. There is no persistent or cross-principal query-vector cache initially, and the ephemeral vector is not stored by default. A caller-supplied typed vector performs no provider invocation or provider-budget mutation but still requires type, numerical, retrieval and authorization validation. Query execution returns a managed embedding result only after terminal attempt evidence is durable; evidence-persistence failure is explicit.

Generation mode is immutable on each definition version. `MYCEL_MANAGED` permits only authorized daemon-managed stored generation, `EXTERNAL` never invokes a provider for stored generation, and `EITHER` permits either origin through the same source, type, set and publication contracts. One set has one origin; managed and external output are not mixed within a set. A durable work epoch identifies the stale/missing obligation. For `EITHER`, the first valid publication satisfying that epoch wins; leases reduce duplicate work but are not correctness boundaries, and another producer cannot supersede the same satisfied source snapshot without an explicit regeneration epoch. A validated managed result may be staged in a non-searchable `BUILDING` set, but publication requires durable successful attempt evidence and commit-time source/upstream validation. Ambiguous attempts never publish speculative output. Provider denial/failure leaves stored data stale or missing without failing the graph commit; hybrid query degradation occurs only under an explicit path policy.

Migration creates version-one resources from existing profiles, endpoints, models, capabilities, credentials, grants and budget policies, preserves reusable sanitized attempt evidence, and resolves output-type compatibility only when unambiguous. Ambiguous model/type/preprocessing relationships require operator mapping. The duplicate inference resource model under the semantic subsystem is transitional; `internal/inference` becomes the single authoritative control plane while semantic adapters remain only until replacement definitions and workers are operational.

## 5. Embedding sets and publication

Embeddings are first-class, independently addressable objects owned by a node or edge. An EmbeddingSet groups one owner, one definition version and one generation, including single-cardinality definitions. Generation changes on regeneration; definition version changes on contract changes.

Set fields: ID, owner, definition version ID, generation, revision, state, source snapshots, optional fingerprint and expected count, actual count and timestamps. Instance fields: ID, set ID, instance key, source segment or entity subset, vector. Uniqueness: owner/version/generation and set/instance key. At most one published set per owner/version.

Lifecycle: BUILDING -> READY -> PUBLISHED -> SUPERSEDED; BUILDING or READY may become ABORTED. Finalized sets are immutable. Publish atomically switches the current set pointer, validates source revisions and upstream validity, and rejects obsolete generations. Readers never observe mixed generations. Old published data may remain searchable under the freshness policy until replacement; superseded data remains only for compatible snapshots and retention.

Operations: create, batch put, finalize, publish, abort, get/list/delete, plus atomic single-vector replacement convenience. The initial authoritative replication protocol is direct bounded Raft replication of actual vector bytes; it does not use an out-of-band payload store or a separate vector Raft group. Large sets are built through multiple bounded committed transactions while the set remains BUILDING: create the set, put one or more idempotent vector batches, then finalize and publish. Each batch command carries the set ID, a stable batch identity, a SHA-256 content digest over canonical logical identities and raw Float32 bytes, logical embedding/instance identities and vector bytes. Retrying the same batch identity and digest returns the original committed result; conflicting content for the same batch or instance identity is rejected. Intermediate batches are authoritative and recoverable but not searchable. The final publication transaction is small and atomically changes READY to PUBLISHED, supersedes the prior set, switches the current pointer and emits the logical change batch; it does not resend every vector. Index membership is independent of embedding existence. Bound total set bytes, active BUILDING sets and unfinalized bytes per authorization/accounting scope; interrupted uploads are resumable or explicitly abortable. Time alone never silently deletes authoritative BUILDING data: reclamation requires an explicit abort or a documented policy that commits an abort tombstone and observes snapshot/retention safety.

## 6. Authoritative vector storage

Separate metadata from numerical data. Use homogeneous pools per embedding type, fixed-width dense slots and memory-mapped append-oriented persistent segments, with explicit-I/O and in-memory backends possible. Initial authoritative representation is Float32; preserve original supported precision. Float16 and Int8 support may follow. Quantized search encodings (including PQ or binary) are optional rebuildable acceleration data, not replacements for authoritative vectors.

Physical hierarchy: pool -> segment -> extent -> slot. Prefer contiguous allocation for sets, allow multiple extents and incremental writes. Logical embedding IDs are stable; physical (segment ID, slot) locations are replica-local. Direct Raft commands carry logical identities and vector bytes, never physical segment or slot locations; each replica deterministically validates the same logical mutation while choosing its own local placement. A compact location table resolves IDs. Authoritative vector appends and location-table updates participate as hidden record-family writes in the owning consistency domain's transaction: vector bytes are synced before the shared commit record, and mappings become visible only when that commit is published. A crash before the commit record leaves reclaimable orphan bytes; a durable commit record requires recovery to restore the mapping before readiness. Segment lifecycle: WRITABLE -> SEALED -> COMPACTING -> RETIRED -> DELETED. The initial target sealed segment size is 256 MiB with a 1 GiB hard ceiling.

Compaction copies live data, persists it, atomically switches mappings and retains old files while pinned readers need them. Authoritative vector segments cannot be discarded like indexes. Replicate logical mutations, not physical relocation. Raft log compaction is permitted only after a snapshot durably covers every committed vector batch through its watermark. Vector snapshot/install paths must stream bounded chunks, validate section and file checksums, avoid memory proportional to the complete pool, tolerate restart, and keep the replica unready until all committed vector data and mappings validate. Rejoin and snapshot transfer must be rate-limited so recovery does not starve interactive traffic.

Internal interfaces separate metadata management, vector access and numerical computation. Provide snapshot-pinned read handles, read-only zero-copy views by convention, bulk ID/set retrieval, streaming scans and locality-aware grouping. Go slices cannot enforce immutability; enforce ownership contracts. Avoid metadata lookups and allocations in ANN hot paths. Use runtime-selected AVX2/AVX-512/NEON kernels where supported, with portable fallback. Benchmark dispatch and page faults.

## 7. Unified index management

Indexes are optional access paths, not the definition of search. One embedding definition can participate in multiple indexes and vice versa, subject to compatible vector spaces. Initially use definition-based membership; dynamic predicates and graph scope can follow.

A logical index has a stable identity, immutable structural versions, logical partitions and replica-local physical generations. Partitioning by workspace or property is not database sharding or an authorization boundary. Small vector partitions use exact flat search; larger partitions may use a qualification-approved ANN family. The ANN family and family-specific construction contract are immutable structural fields of the logical index version; adaptive Flat/ANN promotion or demotion within that permitted policy changes the physical generation, not the logical version. Use hysteresis and benchmark-driven thresholds.

HNSW remains a readable replica-local predecessor family, but Phase 6 stress evidence rejects it as the large-population default for random high-dimensional inner-product search. Qualification may evaluate a deterministic Vamana/DiskANN-style global graph first and IVF-PQ as a comparator. No replacement family becomes serving until it passes the fixed stress, representative, security, recovery, memory, cross-architecture and operational gates. Family-specific navigation values, graph edges, centroids and quantized codes remain rebuildable candidate data; canonical authoritative Float32 reranking and every existing exactness, security, coverage and resource invariant remain unchanged. Qualification-only implementations do not require a public API change. If a replacement family is selected for serving, its immutable family/construction fields follow the established public delivery sequence.

Index version lifecycle: PREPARING -> ACTIVE -> DEPRECATED -> RETIRED -> DELETED. Physical generation lifecycle: BUILDING -> CATCHING_UP -> READY -> SERVING -> SUPERSEDED, with FAILED as an error state. Configuration changes such as metric, sources, partitioning, analyzer or construction parameters require a new version. Rebuilds and adaptive transitions require only a new generation. Query-time parameters need not rebuild compatible indexes.

Build online from a consistent snapshot, replay concurrent changes, validate and atomically publish. Keep old generations until safe reclamation. Replicate definitions and active version pointers; maintain physical structures, build progress and watermarks locally. ANN results may differ between replicas. Activation must coordinate logical compatibility with local readiness; fallback or route to a ready replica rather than mix incompatible model versions.

Track BuildRevision and contiguous AppliedRevision. An applied watermark alone does not prove historical snapshot coverage. Index failures degrade performance, not integrity; bounded exact fallback, waiting, or explicit errors are preferable to unbounded scans.

## 8. Committed change journal and maintenance

Use a durable logical change journal separate from the Raft log, generated deterministically as part of authoritative transaction application. The ChangeBatch is stored in, or durably referenced by, the same transaction commit record that makes the authoritative family records visible; the journal has no independent commit decision that can succeed or fail after data publication. Iterating committed transaction records in revision order yields the authoritative journal. A ChangeBatch contains revision, transaction ID and typed logical changes: entity creation/deletion, field/payload changes, derived publication/freshness, embedding publication/supersession and catalog activation.

Record identities, source revisions and sufficient before/after information; avoid duplicating large payloads/vectors. Retain referenced versions until consumers process them or require a rebuild. Compile catalog dependency mappings for selective maintenance. Physical relocation does not emit logical index changes.

Consumers use independent durable checkpoints and at-least-once idempotent processing. Bound retention by time/size and consumer needs; lagging consumers beyond retention rebuild from a fresh snapshot. External CDC subscribers receive explicit gap notifications. CDC is a future public capability.

Membership changes are authoritative and atomic; physical removal/insertion is asynchronous. Stale vectors may remain indexed, with eligibility checked at query time. The shared storage/index maintenance scheduler budgets CPU, memory, I/O and concurrency across index updates, builds, merges, vector compaction and MVCC GC. Provider invocation and automation use separate inference/automation concurrency and budget controls so external latency cannot occupy storage-maintenance capacity, while both schedulers share explicit system resource admission where necessary.

## 9. Shared search consistency contract

Three independent dimensions govern retrieval:

| Dimension | Policies |
|---|---|
| Freshness | CURRENT_ONLY, ALLOW_STALE |
| Coverage | INDEX_ONLY, SNAPSHOT_COMPLETE, WAIT_FOR_INDEX |
| Accuracy | EXACT, APPROXIMATE, AUTO |

SNAPSHOT_COMPLETE is the preferred semantic default: existing committed data that is visible, authorized, fresh enough for the requested policy and a member of the requested population at the data snapshot cannot be omitted solely due to index lag. For vector search this guarantee covers authoritative published embeddings; it does not promise that every graph source already has a generated embedding. A source with no published representation is MISSING derived data, not an index-coverage omission, and a search request does not launch unbounded managed provider generation to fill it. SNAPSHOT_COMPLETE also does not guarantee ANN recall or discovery of every relevant source in hierarchical search. EXACT must not silently become approximate. AUTO permits planner selection. INDEX_ONLY may omit pending data but must enforce visibility and authorization and report the achieved indexed revision. WAIT_FOR_INDEX waits within a deadline for a compatible view.

Bind index read views to a data snapshot and a current authorization/security context, pin resources, validate coverage, and combine a serving base with pending searchable changes. Track the base indexed revision, contiguous searchable revision, durable revision and visible data revision separately from the authorization revision. Durable checkpoints never exceed recoverable state. To cover a gap, the query may search a retained delta, perform bounded query-time lexical analysis or an exact authoritative vector scan, wait for catch-up, or use another bounded exhaustive fallback. Coverage budgets include pending revision span, pending document/vector count, source bytes analyzed, exact-fallback population, memory and wait duration. If complete coverage cannot be proved within those declared limits, SNAPSHOT_COMPLETE and WAIT_FOR_INDEX return an explicit coverage-unavailable, expired-snapshot or resource-exhausted error. They never silently become INDEX_ONLY. Partial results require a separate explicit request policy and are reported as partial.

Indexes are untrusted candidate sources: final entity eligibility, evidence and diagnostics are checked against current authorization and the security-invalidation overlay. Historical search is supported only while compatible authoritative versions, postings/vector data, ordinary deletion overlays, analyzer/index/catalog versions and corpus statistics remain retained; a high current watermark alone does not prove old-snapshot coverage.

## 10. Vector query execution

A logical vector search specifies a query input, required embedding type, metric, population, graph scope, predicate, limit and policies. The query input is either natural-language text resolved through a pinned authorized inference profile or a caller-supplied compatible typed vector. Population may be definitions, sets, graph entities, traversals or index membership. Native operators include ResolveQueryEmbedding, GraphScan/Traverse, PropertyFilter, ResolveEmbeddings, VectorExactSearch, VectorANNSearch, VectorDeltaSearch, VectorRerank, CandidateIntersect/Union, EntityAggregate and TopK. Planning resolves the required type/profile without provider effects; `ResolveQueryEmbedding` executes under request authorization, provider budgets, deadline and cancellation.

Graph-first execution reduces eligible entities before vector scoring; vector-first execution discovers candidates before graph filtering. Small populations often favor exact search. Support prefiltered exact search and adaptive ANN candidate expansion initially; investigate integrated filtered ANN later. Ineligible vertices may still be needed for ANN navigation, subject to security constraints. Rerank with authoritative full-precision vectors. Reuse a generated query vector only across paths pinned to a compatible type and generation contract; equal dimensions alone are insufficient. Query-provider failures and permitted channel degradation must be reported separately from index coverage or ANN accuracy.

CandidateSet is bound to a data snapshot, principal, authorization revision and security population, with count, membership and iteration. Implement small arrays, sorted IDs, hash sets, compressed bitmaps or streaming representations as appropriate. Keep identity domains explicit. Candidate sets created under different security contexts cannot be combined without reauthorization. Rule-based planning precedes cost-based optimization; use population, selectivity, dimensions, locality, index lag, K and memory residency. EXPLAIN and EXPLAIN ANALYZE expose estimated and actual work without disclosing unauthorized population statistics.

## 11. Graph-assisted semantic retrieval

Graph proximity is not semantic proximity. A page generally groups related content; a daily journal groups events by time. Application-declared relationship hints (cohesive, temporal, referential, structural) may guide expansion but must not automatically confer relevance or fixed score boosts.

Commonfolio generates significance-aware summaries: preserve consequential ideas, decisions and insights even if they occupy little text. A hockey tournament may dominate a day while a brief business idea is its most important long-term insight. A single intelligent summary can still dilute a minority topic in vector space. Optionally extract significant insights with source references in the same summarization operation and embed them separately.

Globally index page/journal summaries and optional insights; retain detailed vectors for local exact refinement. Index detailed content lexically as a complementary discovery path. Resolve summary matches to containers, expand relevant relationships or insight-specific source subsets, score detailed vectors and deduplicate. Do not assume every child inherits the container score.

Defer automatic clustering, cohesion measurement and a dedicated Semantic Collection abstraction until experiments justify them. The generic embedding set and dependency model already supports multiple representatives and source subsets. Commonfolio owns significance and summarization; MycelDB owns storage, traversal and retrieval.

## 12. Native lexical engine: logical model and analyzers

MycelDB owns the inverted index, term dictionaries, postings, corpus statistics, ranking and physical segment management. Existing lexical code may be retained where advantageous; no complete external search engine is required.

Lexical documents are rebuildable projections, not authoritative graph objects. A node or edge may yield multiple projections with independently searchable fields. Stable logical document IDs identify projections; compact UInt32 local IDs identify physical segment documents and may change on merge. Field mappings resolve source revisions and graph identities.

Versioned analyzer registry supports character filters, tokenizer, token filters, positions and offsets. Provide standard, English, French, keyword, technical and potentially multilingual analyzers. Technical analysis preserves identifiers such as EmbeddingDefinitionVersionID and emits constituent terms while preserving correct position semantics. Multiple representations of one source field are allowed. Index-time and search-time analyzers may differ compatibly. Index-time changes require rebuilding; query-time synonyms generally do not. Seed built-ins through migrations and support schema defaults/overrides.

## 13. Native lexical physical storage

Use field-aware term keys (field ID, normalized term). Mutable dictionaries use hash tables; sealed dictionaries initially use sorted arrays with binary search, later FST if justified. Dictionary entries hold document/total term frequencies and offsets to postings and positions.

Postings contain sorted local document IDs, term frequencies, optional positions and offsets. Store separate compact streams so ordinary BM25 avoids decoding positions. Start with uncompressed reference and delta + unsigned varint production encoding; evaluate block bit packing, SIMD and bitmap representations. Blocks carry first/last ID, count, offsets, max term frequency and min field length for safe score bounds. Benchmark 64/128/256 posting blocks. Iterators expose Next, Advance(target), current ID/frequency, error and close; positions are optional.

Sealed segments are immutable, memory-mapped by preference, initially one file with independently addressable sections: header/version/checksums, document table, field metadata, dictionary, postings, positions, offsets, statistics, section directory/footer. Physical format version is independent of index version. Do not duplicate full authoritative text by default.

Durable manifests identify serving segments, deletion overlays and applied revision. Write and validate files before atomic manifest publication. Mutable indexing buffers freeze into sealed segments based on memory, count, time or lag. Updates append new document versions; revision-aware ordinary deletion bitmaps suppress old ones at and after their deletion revision while preserving prior visibility for pinned older snapshots. A separate current security-invalidation overlay suppresses revoked or security-erased documents at every data revision.

Size-tiered background merging combines compatible dictionaries/postings, remaps local IDs and reclaims obsolete versions without reanalyzing text. Account for concurrent mutations when publishing replacement manifests. Shared segment infrastructure handles mapping, pinning, file lifecycle, integrity, publication, metrics and reclamation; lexical merging and vector compaction remain specialized. Lexical files are rebuildable, unlike authoritative vector storage.

## 14. Lexical ranking and corpus statistics

Separate matching from ranking. Native BM25 and BM25F are initial algorithms. BM25 uses term frequency saturation, inverse document frequency and length normalization. Initial defaults k1=1.2, b=0.75 are configurable. Use positive IDF: ln(1 + (N - df + 0.5)/(df + 0.5)). BM25F combines weighted, length-normalized field frequencies before saturation; cross-field document frequency must count each document only once. Keep recency, importance, graph proximity and semantic signals outside core BM25.

Ranking configurations are reusable, query-resolved and overridable within policy. Field weights and query-time scoring parameters need not rebuild indexes if statistics suffice. Scorers may expose safe block upper bounds; exact pruning must preserve exhaustive top-K including deterministic ties.

Corpus Statistics Manager maintains document counts, term/field document frequencies, total term frequencies, field lengths and field-presence counts. Use partition-local statistics by default, including when graph predicates narrow candidates. Cross-partition search combines compatible statistics before scoring, assuming disjoint populations or explicit deduplication. Candidate-specific statistics are deferred. Physical segment distribution and merging must not change scores for an unchanged corpus.

Maintain a compact forward index (document -> field, local term ID, frequency, length) to subtract old contributions without reanalysis. Update statistics incrementally on logical mutations, not physical merges. Use revisioned checkpoints and deltas, materialized current view and bounded hot cache. Query readers retrieve only relevant term/field statistics once. Statistics are replica-local and rebuildable.

Security caveat: mixed-ACL partitions may leak information through corpus statistics even if results are filtered. The initial supported model restricts one shared-statistics and ANN population to a security-homogeneous space/domain authorization scope. Partitioning alone is not access control, so the read view records an explicit security-population identity and verifies current authorization independently. Arbitrary per-entity ACL populations are not served by shared statistics or cross-population ANN navigation until an authorized-statistics and secure-traversal design exists; use a bounded exact authorized fallback or return an explicit unsupported/security error instead.

## 15. Lexical snapshot consistency

LexicalReadView binds manifest, pending overlay, document visibility, statistics, analyzer/ranking configuration, principal, current authorization revision, security-population identity and security-invalidation overlay to one data snapshot. A searchable delta contains added/replacement documents, suppressed versions, dictionary, postings and statistics changes. It is reconstructable from the journal and graph snapshots.

Graph commits and journal records are synchronous; text analysis and physical indexing are asynchronous. A lexical read view distinguishes a serving base revision, a contiguous searchable delta revision and the requested visible data revision. SNAPSHOT_COMPLETE searches the base and existing delta, then waits briefly, analyzes a bounded outstanding document/source range into a query-local delta, or uses a bounded exhaustive fallback. Base, durable delta and query-local delta must share one effective corpus-statistics view for the requested snapshot and security population. If pending revisions, documents, source bytes, memory or fallback population exceed policy, return an explicit coverage error. INDEX_ONLY exposes the older indexed/statistics revision and possible coverage lag. Historical snapshots require compatible retained postings, ordinary deletion overlays, statistics and catalog/analyzer versions.

Publish new segment, adjusted delta, deletion overlays, statistics and watermark as a coherent read state; old readers remain pinned. Recover lost mutable state by journal replay, discard unpublished files and rebuild corrupt generations or those beyond retained history. No separate lexical WAL initially. Exact results must be invariant under flush, merge and recovery for the same logical corpus.

## 16. Lexical query execution

Typed expression trees represent term, Boolean AND/OR/NOT, field restriction, exact keyword and phrase operations initially; prefix, proximity, fuzzy and wildcard follow, regex later. NOT requires an explicit eligible universe. Syntax is not the engine contract.

Operators: TermScan, DictionaryScan, PostingIntersect/Union/Difference, PhraseMatch, ProximityMatch, CandidateFilter, LexicalScore, LexicalDeltaScan and TopK. Graph-first and lexical-first plans must produce equivalent exact results. Resolve graph IDs into segment-local IDs before intersections. Start AND with rare terms where beneficial; use Advance to skip postings.

Implement exhaustive scoring reference, then DAAT and benchmark TAAT, MaxScore, WAND and Block-Max WAND. Bounds must be safe for active statistics, weights and tie-breaking. Parallelize segments/partitions using bounded workers and shared scoring context. Local top-K merge is exact for disjoint document-level populations with consistent ordering; entity aggregation may need continued iteration.

Shared optimizer uses graph cardinality/fan-out, property selectivity, term frequency, block/segment counts, vector population and lag. Enforce term expansion, postings decoded, graph visits, vectors scored, intermediate memory, parallelism and deadlines. Exact budget exhaustion returns error unless partial results explicitly permitted. Expose plans and actual work.

## 17. Hybrid retrieval and Search Profiles

Hybrid search composes native operators, not a separate engine. Graph roles are constraint (mandatory), discovery (additional candidates) and expansion (refinement/context). All paths use a common snapshot and authorization context.

Search Profiles are first-class versioned catalog objects, optional reusable parameterized query plans. They specify discovery paths, inference/query-vector bindings, provider and execution budgets, traversal rules, projection, refinement, ranking, policies and typed parameters. Compile through the shared optimizer. Pin compatible index/embedding versions and versioned inference profiles; activation must not mix incompatible spaces. Natural-language profile execution may invoke Mycel-managed query embedding, while an explicitly typed vector parameter may bypass provider invocation.

Result Projection resolves heterogeneous matches (summary, insight, chunk, lexical document, graph entity) into a common result identity before fusion. Container evidence does not automatically score children. Deduplicate within paths, aggregate multiple embeddings initially by maximum similarity, and preserve provenance. Correlated representations are not independent evidence; evaluate length and duplication bias.

Initial fusion: weighted Reciprocal Rank Fusion, score(d) = sum of w_i/(k + rank_i(d)), absent results contribute zero; k=60 is a starting point. Raw BM25 and cosine scores are not directly comparable. Support cascaded refinement; normalized score fusion, learning-to-rank and external reranking are later options. Separate candidate budgets from final K. Exact refinement does not make approximate discovery globally exact; RRF over truncated rankings is exact only for supplied rankings.

```yaml
search_profiles:
  knowledge_discovery:
    parameters:
      query: {type: string, required: true}
      query_vector: {type: vector, embedding_type: openai.text-embedding-3-small.1536,
                     required: false}
    discovery:
      - {name: lexical, kind: lexical, index: content, query: $query, limit: 100}
      - {name: semantic, kind: vector, index: discovery, query: $query,
         optional_query_vector: $query_vector, limit: 50}
    expansion:
      - {from: page, edge: page_contains, max_depth: 1}
      - {from: daily_journal, edge: journal_contains, max_depth: 1}
    projection: {target: content_node, deduplicate: true}
    refinement:
      semantic: {embedding: content, algorithm: exact}
      lexical: {ranking: bm25f}
    fusion: {algorithm: weighted_rrf, k: 60}
    result: {limit: 20, include_evidence: true}
    policies: {freshness: allow_stale, coverage: snapshot_complete,
               accuracy: approximate}
    budgets: {max_expanded_entities: 5000, max_vectors_scored: 20000}
```

Return result identity, rank, score and evidence (path, source, original rank, raw score, matching terms or traversal provenance where authorized). Explain discovery, expansion, refinement and fusion separately.

## 18. External management and query API

Expose logical gRPC services within one daemon, not separate microservices. Management: Schema, EmbeddingType, EmbeddingDefinition, Analyzer, Index, SearchProfile, InferenceProfile, ModelEndpoint, Credential/Grant, ProviderBudget and Database. Data: Graph, Transaction, Embedding, DerivedData, Change and authorized Inference invocation. Query: GQL, natural-language or typed-vector lexical/vector search and ExecuteSearchProfile. Operations: health, semantic maintenance/backfill, automation, diagnostics and long-running operation tracking.

Use consistent create/get/list, metadata updates, version creation/activation/deprecation/reactivation/retirement/deletion and usage inspection where applicable. Declarative ValidateSchema, PlanSchema and ApplySchema resolve defaults, validate dependencies and produce revision-bound plans. Reject stale plans. Applying configuration does not imply managed/external generation or physical builds are complete. Destructive changes must be explicit.

Derived data API lists missing/stale values and embedding sets, retrieves sources, publishes with preconditions and subscribes to invalidations. Embedding API supports set lifecycle, batch upload, managed generation/rebuild status and external publication where permitted. Each vector retrieval path accepts exactly one query input through a typed union: natural-language text plus a resolved inference profile/definition, or a caller-supplied compatible typed vector. A single path never accepts both and has no precedence rule; a Search Profile may bind different exclusive inputs to different paths. GQL retrieval syntax is a MycelDB extension to be specified, not claimed standard GQL; semantic text predicates invoke the pinned Mycel inference profile, while vector-valued parameters provide an explicit no-provider path. Typed profile parameters support validation, plan caching and admin-enforced provider/execution policy limits.

Responses include requested and served data revision, base indexed revision, contiguous searchable revision, durable revision, requested/achieved coverage and accuracy, freshness, fallback, outstanding changes processed, truncation/partial status and profile version; optional execution statistics and evidence. Use unary finalized top-K by default, batching/client streaming for ingestion, server streaming for large results, change subscriptions and operation monitoring. An embedding upload stream is a transport convenience over multiple bounded committed Raft batch commands, not one unbounded transaction; return committed batch progress so clients can resume safely after interruption or an ambiguous transport outcome. Do not stream provisional rankings initially.

Long-running operations expose get/list/watch/cancel; distinguish replicated logical operations from local progress and provider-side effects. Structured gRPC errors cover conflicts, obsolete publication, invalid dimensions/space, inference denial, route/profile mismatch, provider timeout/rate limit, provider-budget exhaustion, ambiguous provider outcome, index readiness, unavailable coverage, not-leader, expired snapshot and stale catalog plan. Use idempotency keys for retryable mutations and stable request/attempt identities for provider invocation. Public contracts expose logical IDs, never secrets, physical slots or local term IDs.

### 18.1 Accepted public API, revision and error decision

The replacement remains in `mycel.admin.v1`, `mycel.client.v1` and `mycel.common.v1`; the pre-product breaking cutover does not create a parallel `v2`. `RetrievalService` owns `ExecuteRetrieval`, `ExplainRetrieval`, `ExecuteSearchProfile` and `ExplainSearchProfile`. `ExecuteRetrieval` accepts one typed retrieval specification covering lexical, vector and composed/hybrid execution rather than separate overlapping service families. `QueryService` continues to own GQL and compiles retrieval-bearing GQL through the same planner. `EmbeddingService` owns set ingestion/publication/export, and `DerivedDataService` owns missing/stale work, authorized sources and invalidation subscriptions.

The target management service names are `AdminEmbeddingTypeService`, `AdminEmbeddingDefinitionService`, `AdminAnalyzerService`, `AdminIndexService`, `AdminSearchProfileService`, `AdminInferenceCatalogService`, `AdminInferenceProfileService`, `AdminInferenceCredentialService`, `AdminInferenceAuthorizationService`, `AdminInferenceBudgetService`, `AdminInferenceAttemptService`, `AdminRetrievalMaintenanceService` and `AdminRetrievalStorageService`. The target contract does not retain `Semantic*` or `IntelligenceAccess*` resource/service names. Stable logical resources use authoritative `*_id` fields; keys and display names are creation, lookup or presentation attributes and never alternative foreign identities. Versioned resources have immutable version IDs, explicit lifecycle/activation, opaque etags for optimistic mutation and idempotency keys on retryable effects. Public enums and timestamps are typed rather than encoded in strings.

An authenticated compatibility response, available to every connected principal without cluster-administration privilege, reports the daemon build version, API contract identifier, enabled feature-contract versions, GQL retrieval-extension version and planner/resource-policy version. It contains no topology, credentials or sensitive resource inventory. The exact owning service/file is a protobuf-layout detail, but health alone, gRPC method probing and successful login are not compatibility evidence. Version-pinned clients such as Mycel Console fail closed before exposing mutations when their required contract or feature versions are absent.

Every target RPC/action has one stable capability name and scope in a checked-in machine-readable registry consumed by daemon authorization, SDK helpers and operator clients. The target registry contains no `semantic.*` capability names. It distinguishes read from manage/apply authority for embedding types/definitions/sets, analyzers, indexes, Search Profiles, inference resources/attempts/budgets, retrieval execution/explain, retrieval maintenance and retrieval-storage inspection versus destructive apply. Current effective capabilities and scopes are authoritative; role names remain convenience bundles and clients do not infer access from a role label.

Versioned resource responses are operator-introspectable: parameter definitions include stable name, type, required/default state and sensitive/write-only status; resolved dependencies include exact resource/version identities and structural fingerprints; lifecycle, activation/readiness, validation diagnostics and bounded usage references are typed. This metadata is sufficient for generic Console editors and plan review without duplicating daemon validation logic.

Long-running retirement, build, generation, reconciliation, maintenance and storage operations share a common envelope with stable operation ID/type, scope and target, state, bounded progress, cancellability, replicated logical intent versus node-local progress, sanitized terminal error and revision evidence. Watch streams expose a monotonic event sequence or resumable opaque cursor and retained terminal state so an operator client may reconnect without inventing progress. Service-specific payloads may extend this envelope but do not replace its lifecycle semantics.

All target public data reads use a `DomainRevision` containing consistency-domain ID and domain-local committed-transaction revision; a Raft index is not a data revision. A read context selects implicit/latest, exact revision, minimum revision or a read-only transaction. Existing public `min_raft_index`, `served_raft_index` and transaction base-Raft fields are transitional and are replaced by data-revision fields; raw Raft indexes remain restricted to explicit admin diagnostics.

Retrieval responses report the requested revision selector, served data revision, visible authoritative data revision, opaque current authorization-revision token, requested and achieved freshness/coverage/accuracy/partial-result policies, profile/version bindings, fallback, truncation and partial-result state. Each lexical or vector access path separately reports its logical index/version identity and, where applicable, base indexed, contiguous searchable, durable and statistics revisions, outstanding work, fallback and authorized missing-derived evidence. Different access-path watermarks are never collapsed into a misleading aggregate revision. Direct authoritative fallback leaves inapplicable index fields absent. Pagination tokens bind request, plan/access paths, served data revision, principal/current authorization revision, security population, policies and catalog/profile/index versions and are rejected after a relevant change.

A natural-language retrieval continuation never invokes the provider again. The initial execution resolves each query vector once and either materializes the bounded final ordering or retains bounded server-side cursor state containing the ephemeral query vector and remaining execution state for the same execution. The opaque token contains only a cursor handle and binding digest, never query text or raw vector bytes. Cursor state is principal/security-bound, charged to retained-memory limits, expires no later than its pinned snapshot and is not a plan-cache entry or cross-request query-vector cache. If the required state cannot be retained, the response does not advertise a resumable cursor; expiry returns the explicit snapshot/cursor failure rather than recomputing provider output.

Client and SDK boundaries preserve gRPC code, `ErrorInfo` domain/reason, applicable standard details, bounded Mycel details, explicit retry disposition and unknown future reasons; a Tauri or browser adapter never reduces these to message parsing. Credential secret material is write-only and never returned after create/rotation. Query text, raw vectors and secret drafts remain memory-only at operator clients, are size-validated before transport, are cleared after completion/navigation and never enter browser persistence, telemetry, logs, diagnostics, operation metadata or compatibility artifacts.

Expected failures return an appropriate gRPC status plus `google.rpc.ErrorInfo` with domain `myceldb.io` and a stable uppercase reason. Attach standard `BadRequest`, `PreconditionFailure`, `QuotaFailure`, `ResourceInfo` and `RetryInfo` details where applicable, plus a bounded `MycelErrorDetail` for typed revision, limit, retrieval, inference or storage-compatibility evidence. Human-readable messages are not contracts; metadata and details contain no secret, source/prompt text, raw vector, provider body, unauthorized population statistic or absolute local path. SDKs preserve unknown reasons and expose explicit retry disposition: same identity, new identity, after state change, operator action or no retry. They automatically retry only the same stable identity. An ambiguous provider outcome records that an external effect may have started and is never automatically retried.

Use `INVALID_ARGUMENT` for malformed requests and invalid numerical shape, `PERMISSION_DENIED` for inference/security denial, `ABORTED` for optimistic or current-authorization races, `FAILED_PRECONDITION` for lifecycle/type/route/obsolete-publication/transaction-local/retention failures, `RESOURCE_EXHAUSTED` for query/vector/provider-budget limits and provider rate limits, `DEADLINE_EXCEEDED` for index waits or provider deadlines, `UNAVAILABLE` for temporary routing/index/provider unavailability and `DATA_LOSS` for corrupt authoritative state. Accepted vector, coverage, security, inference and transaction-local reason names remain stable. A successful partial/degraded result is allowed only when the request explicitly permits it and carries typed per-path status; failure of a mandatory path is an RPC error.

### 18.2 Accepted incompatible-data and reset decision

Classify persisted retrieval state as authoritative data, rebuildable derived artifacts or ambiguous legacy artifacts. Authoritative catalogs, definitions, embedding sets/vectors, inference attempts and transaction records are never automatically deleted, reset or opened under an unrecognized format. Rebuildable lexical/ANN artifacts may be fenced, quarantined and rebuilt side-by-side from certified authoritative state, but they are not silently deleted. An ambiguous old root that could be misinterpreted by the new implementation blocks readiness for the affected consistency domain until an explicit plan is applied.

`AdminRetrievalStorageService`, with equivalent CLI commands, exposes `InspectRetrievalStorage`, `PlanRetrievalStorageAction`, `ApplyRetrievalStorageAction` and get/list/watch/cancel for the resulting operation. Inspection is read-only. A plan records the complete classified inventory, affected logical resources, recovery consequences and a digest. Apply requires that exact still-current digest and a confirmation token. Resetting authoritative embeddings additionally requires domain quiescence, a verified backup/export reference outside development mode, explicit acknowledgement of externally generated data that cannot be regenerated and replicated deletion/tombstone transactions rather than filesystem removal. Legacy files are archived before deletion where possible. The development-only full `make reset` path may bypass production safeguards. Rollback after new authoritative formats are written requires backup restore; there is no down-conversion.

Observability: Prometheus aggregate metrics and gRPC diagnostics for storage, partitions/generations, lag, derived freshness, journal consumers, maintenance, inference authorization/denials, provider latency and rate limits, budget usage, query embedding, query latency, active snapshots and Raft readiness. Restrict sensitive diagnostics by authorization and never expose credentials, prompts/source text, provider bodies or raw vectors.

## 19. Benchmarking and acceptance strategy

Keep exhaustive reference implementations for Float32 vector search, BM25/BM25F, uncompressed postings, sorted dictionaries, full statistics recomputation, graph filtering and full-population hybrid ranking. Validate exact optimizations against references. Use synthetic, public (ANN-Benchmarks, BEIR, MS MARCO, LDBC) and Commonfolio-like datasets; production-derived data only with appropriate authorization/anonymization.

Illustrative five-year workload: 1,825 journals, 36,500 entries, 2,000 pages and 40,000 content nodes. Assuming one vector per detailed node, 76,500 detailed vectors. Compare A: all detailed indexed; B: 3,825 summary vectors; C: 7,475 summaries plus average two insights per day; D: C plus detailed lexical indexing and graph refinement. D reduces globally indexed vector count by about 90.2% relative to A, but retains detailed vectors and adds lexical/summary storage. This is arithmetic, not measured performance.

Measure algorithmic recall against exact vector top-K separately from human relevance (recall, precision, MRR, nDCG). Include rare significant events, exact identifiers, multilingual queries, temporal and graph restrictions, recently committed data and cross-topic retrieval. Measure discovery and refinement recall separately. Use ablations for summaries, insights, lexical and graph paths.

Measure p50/p95/p99 latency, throughput, CPU, heap/RSS/mapped memory, allocations, GC, page faults, I/O, storage, write amplification, index lag and build/merge impact. Benchmark vector kernels, ANN families and family-specific construction/search parameters, quantization, filter selectivity, exact/ANN crossover and delta size; lexical analysis, dictionary lookup, compression, Boolean/phrase search, ranking, statistics, forward index, merging and many small partitions.

Test mixed read/write workloads, three-node Raft clusters, leader changes, restarts, interrupted builds/merges, slow consumers, retention exhaustion and long snapshots. Compare ARM64 and AMD64, bare metal, VM, Docker and K3s/K8s. Gate 12 makes the engine-only p95 targets—scoped lexical <20 ms, scoped exact vector <50 ms, ANN discovery <50 ms and hybrid execution after query embedding <200 ms—qualification gates only on the controlled environments and datasets in section 19.1. ANN recall@10 must be at least 95%; exact lexical and snapshot coverage correctness is 100%. Measure managed query-embedding and automation/provider latency separately and also report end-to-end natural-language search latency, provider failure/rate-limit behavior, token/cost budget usage and cache/reuse effects.

Keep Go microbenchmarks in the main repo and propose a separate mycel-benchmarks repository for datasets, generators, workloads, correctness, runners, configurations and reports. Run correctness/microbenchmarks on MRs, small integration on develop, larger workloads nightly, distributed weekly and full suite before release. Record commit, dataset version, seed, hardware, OS, Go version, config and cache state. Use controlled runners for latency comparisons.

### 19.1 Accepted benchmark environments and release gates

Use four named qualification profiles: correctness CI on Linux AMD64 and ARM64; a dedicated AMD64 engine runner with AVX2, at least 16 cores, 64 GiB RAM and local NVMe; a dedicated ARM64/NEON runner with equivalent capacity; and a three-node cluster with 8 vCPU, 32 GiB RAM, 250 GiB SSD and at least 10 Gbps networking per node. Performance runners disable swap and noisy-neighbor sharing and pin the OS/kernel, Go version, container image, daemon configuration, CPU mode and storage configuration in the report. CI correctness runners do not establish latency claims.

Versioned dataset manifests initially include 100,000 1,536-dimensional vectors for exact search; 1,000,000 768-dimensional vectors with fixed filter selectivities for ANN; pinned BEIR/MS MARCO lexical subsets; LDBC SF1 and SF10 graph workloads; and a generic 100,000-entity Commonfolio-like hybrid workload. Every run records dataset/checksum, seed, index/profile/catalog versions and warm/cold state. Run cold and warm cases at concurrency 1, 8 and 32, with two minutes of warm-up, ten minutes of measurement and five repetitions.

Hard qualification requires 100% exact/reference, snapshot-completeness and security-exclusion correctness, plus ANN recall@10 of at least 95%. On the controlled warm engine profile, the p95 targets above apply at the declared dataset scope and concurrency. A release regression is flagged when two confirmed five-run comparisons show more than 10% p95 latency increase or throughput decrease, or more than 15% memory/storage increase, against the accepted baseline; latency changes below two milliseconds do not independently fail the relative gate. Distributed qualification additionally requires no acknowledged-data loss, authorization leak or readiness/coverage contract violation. External-provider latency is reported separately and is not an engine-only release gate.

Mycel Console qualification runs in its own repository against the exact Rust SDK and daemon/API contract. Component/controller tests cover typed mapping and policy; Playwright covers the real browser UI boundary for catalog/version lifecycle, capability gating, schema plan/apply, natural-language and typed-vector retrieval, GQL `SEARCH` parameters, Search Profiles, readiness/fallback/evidence, structured errors, operation reconnect/cancel and confirmation-gated storage actions. Critical contract scenarios also run against a live disposable daemon/cluster; mocked Tauri transport alone is not release evidence. Artifacts must redact credentials, prompts/source text and raw vectors. Mycel Lab owns deterministic Compose/k3d provisioning, disruption, backup/restore, managed/external generation and cross-repository acceptance evidence, with exact daemon/API/SDK/Console revisions recorded.

## 20. Implementation sequencing and open details

This sequence is a proposed dependency-oriented roadmap, not a code-level estimate or committed schedule.

1. Audit existing Go packages, storage, Raft, gRPC, GQL and lexical implementation against this target. Identify reusable code and migration/refactor needs.
2. Establish transaction/revision contracts, durable journal, catalog versioning, dependency tracking and recovery tests.
3. Implement authoritative embedding sets and vector storage, exact reference kernels and publication APIs.
4. Implement shared index management, read views, scheduler, Flat and qualification-approved ANN access paths and vector query operators.
5. Evolve native lexical engine: projections, analyzers, dictionaries, postings, segments, forward index, statistics, snapshot overlays and exact ranking.
6. Integrate graph-aware lexical/vector planning, Search Profiles, projection, fusion and evidence; expose management/query APIs.
7. Validate Commonfolio experiments, optimize measured bottlenecks and harden distributed recovery and operational tooling.

Open implementation details are the final byte encoding of the accepted transaction-record envelope, concrete lexical binary formats/codecs, concrete protobuf field numbering/file decomposition within the accepted public contract, benchmark-derived adaptive thresholds and scoring weights. Accepted vector and coverage limits, retention defaults, activation policy, managed-inference contract and initial transaction-local retrieval rejection remain subject to implementation validation and benchmark confirmation within their stated hard bounds. Future features include general cross-group transactions, optimized cross-entity invalidation fan-out beyond the bounded authoritative dependency contract, fine-grained mixed-ACL authorized statistics and secure ANN traversal beyond the initial homogeneous-population restriction, a bounded private lexical/vector retrieval overlay, measured content-addressed quorum staging for vector payloads, advanced quantization, integrated filtered ANN, automatic clustering, candidate-specific statistics, persistent cross-request query-vector caching and external reranking.

## 21. Non-negotiable correctness invariants

- No partially visible transaction or embedding generation; obsolete publications rejected at commit.
- No unauthorized, invalid or security-erased data is returned due to index lag or historical reads; ordinary MVCC deletion remains visible only to snapshots before its deletion revision.
- Exact search never silently approximates; SNAPSHOT_COMPLETE never silently becomes INDEX_ONLY, and incomplete coverage, missing derived representations and partial results are distinct and explicit.
- Exact lexical scores and results remain invariant under physical flush, merge and recovery for an unchanged logical corpus and scoring context.
- Corpus statistics, graph visibility and search structures are compatible with the requested snapshot and security scope.
- Physical index loss is recoverable from authoritative data; authoritative vector loss is not treated as cache eviction.
- Logical IDs remain stable across compaction; physical IDs and locations are not public contracts.
- No application-specific page/journal semantics inside the database engine; Mycel-managed AI provider calls occur only through the authorized inference subsystem, never inside deterministic Raft apply, and every persisted result is validated and published through authoritative preconditions.

## 22. Implementation contract and agent workflow

This edition is the target design for a developer agent, not a description of the current implementation. MUST denotes a mandatory observable property; SHOULD denotes the preferred design unless a documented alternative satisfies the same invariants; MAY denotes optional functionality. All Go declarations below are contract sketches: names and package boundaries may be adapted after repository inspection, but identities, semantics and invariants MUST be preserved. YAML and RPC examples are proposed syntax, not existing APIs. No backward compatibility with the old semantic implementation is required. Do not delete existing user data without an explicit migration/reset decision.

Before modifying code, produce an implementation plan mapping each numbered section to actual packages, existing tests, dependencies, reusable components, missing functionality and proposed changes. Inspect persistence and Raft apply paths before choosing a cross-store commit protocol. Record unresolved choices in ADRs, including alternatives, evidence and consequences. Divide work into independently testable increments; include schema/protobuf generation, migration or development reset instructions, failure tests, benchmark commands and rollback/recovery strategy. Do not claim a feature complete merely because an interface or stub exists. Every phase must have executable acceptance tests. Avoid adding a parallel search stack alongside the existing one without a removal plan.

A public tranche is delivered in this order: `mycel-api`, generated daemon/SDK bindings, daemon core/adapters, Go SDK, Rust SDK, Mycel Console Tauri/UI adoption, then Mycel Lab and cross-repository acceptance. No release is published from the middle of the train. The Console pins the exact Rust SDK/API contract and registers no UI action before its RPC is operational; Lab pins exact source/image identities and does not reinterpret a failed or older run as evidence for the new tranche.

## 23. Transaction and revision contracts

```go
type Revision uint64 // ordered within one data consistency domain
type ScopedSecurityRevision uint64 // monotonic within one authority/scope

type SecurityRevisionSet struct {
    PrincipalAuthorization ScopedSecurityRevision
    Session ScopedSecurityRevision
    Space ScopedSecurityRevision
    Domain ScopedSecurityRevision
}
type ReadSecurityContext struct {
    PrincipalID PrincipalID
    AuthSessionID AuthSessionID
    Scope SecurityScope
    Revisions SecurityRevisionSet
    SecurityPopulationID SecurityPopulationID
}
type EntityRef struct {
    Kind EntityKind // NODE or EDGE
    ID EntityID
}
type DataRef struct {
    Entity EntityRef
    Kind DataKind // ENTITY, PAYLOAD, PROPERTY, COLLECTION
    FieldID FieldID // declared stable root; not display name
    DynamicPath string // undeclared permissive path, when allowed
    Subpath string // canonical JSON Pointer below a declared root
    CollectionID CollectionID // when applicable
}
type SourceSnapshot struct {
    Ref DataRef
    Revision Revision
    Fingerprint []byte // optional, not a substitute for revision
}
type Snapshot interface {
    Revision() Revision // data revision
    Close() error
}
type CommitResult struct {
    Revision Revision
    TransactionID TransactionID
}
```

A field revision changes when its logical value changes; an entity revision changes when its authoritative contents change. Collection membership has a separate revision; member edits are dependencies even if membership is unchanged. A no-op may preserve field revision; specify canonical equality in the implementation. IDs must not be reused in a way that confuses old references. The visible watermark means every authoritative transaction through that domain revision is complete and readable.

### 23.1 Accepted authoritative transaction-substrate decision

Each data consistency domain has a versioned append-only transaction commit log distinct from the Raft log. The Raft log orders replicated commands; the domain transaction log is the local visibility and recovery authority for specialized graph, catalog, dependency, embedding-metadata, vector and logical-journal record families. These families are not independently authoritative stores and do not have independent commit decisions.

Every prepared family record carries a versioned envelope containing at least transaction identity, command identity, family kind, family-record ordinal, payload length and payload checksum. The deterministic `ChangeBatch` is stored as an authoritative journal-family record before commit and is referenced by the commit record; it is never appended as an independently committed after-effect. A versioned commit record contains transaction and command identity, revision, previous committed revision, participating-family record ranges or references, the `ChangeBatch` reference, per-record checksums and a transaction checksum. It contains no provider body, source text, credential, physical vector slot or wall-clock-derived identity.

The authoritative commit protocol is: (1) acquire a read snapshot and collect the write set; (2) construct a deterministic command containing identities, expected revisions, values and logical `ChangeBatch` inputs; (3) order the command through the owning Raft group; (4) at authoritative apply, reject conflicts, uniqueness violations, stale source preconditions and invalid catalog dependencies before allocating a revision; (5) allocate the next domain revision; (6) append hidden records to every participating authoritative family, including the journal family; (7) sync every family containing prepared records; (8) append and sync one commit record; (9) publish all referenced records in memory and advance the visible watermark; and (10) acknowledge with the revision token. A rejected command does not consume a revision or expose partial effects. Do not use wall-clock time, random IDs or provider calls inside deterministic apply; include required values in the command.

The initial implementation applies and syncs one transaction at a time. A later group-commit optimization may share family and commit-log sync operations only if it preserves transaction order, individual commit records, failure behavior and all-or-nothing visibility.

Records not referenced by a durable commit record are invisible and may be reclaimed. Once the commit record is durable, recovery scans and validates the transaction log, verifies every referenced family record and completes in-memory publication before readiness; a committed family record may never be silently discarded. A missing or corrupt record referenced by a durable commit is an explicit readiness failure requiring restore or conservative repair, not permission to drop the transaction. Replay is idempotent by command and transaction identity and returns the original revision for a duplicate.

Snapshots capture only complete transactions through one visible watermark and include the transaction-log boundary, every authoritative family through that boundary, journal state, security-invalidation state, consumer checkpoints, format versions and checksums. Raft-log compaction waits for a durably restorable snapshot at that boundary. Existing stores may bootstrap a transaction watermark only when graph, journal and authoritative retrieval evidence are consistent; ambiguous state requires explicit migration, restore or retrieval reset and never an invented watermark.

### 23.2 Accepted data/security revision decision

A retrieval read combines a selected data `Revision` with a current `ReadSecurityContext`; callers may request or retain a data revision but may never request historical authorization. Security state is a tuple of monotonic scoped revisions rather than one global counter or a hash of current state. The initial tuple contains a per-principal authorization revision and per-session revision owned by system Raft, a space security revision owned by the space authority, and a domain security revision owned by the data consistency domain. Unrelated principal changes do not advance another principal's revision. Inference authorization has its own global and space revisions checked around provider access and is not substituted for graph-result authorization.

Every authorization-affecting mutation increments the exact scoped revision in the same authoritative mutation. State hashes may be retained as diagnostics or fingerprints, but are not revisions: they are not ordered and can return to an earlier value after state changes. Public APIs expose an opaque authorization-revision token bound to the complete tuple; clients do not compare it numerically and it is never proof of continuing access.

When required security components belong to multiple Raft groups, acquire current linearizable barriers, evaluate authorization, then reread the component revisions and accept the context only if all remain unchanged. Monotonic revisions prevent change-away-and-back from escaping detection. Finalized unary retrieval rechecks the complete tuple immediately before return. If the caller is now denied, return permission denied; if authorization changed but remains valid, reauthorize and restart at most once within the request budget, otherwise fail explicitly as authorization changed. Streaming reads recheck before each emitted batch and stop on change; already emitted bytes cannot be revoked retroactively. Page/cursor tokens bind principal, session, scope, security population and revision tuple, and are rejected after any relevant change.

Ordinary deletion is MVCC data: snapshots before its deletion revision may observe the old version. A security invalidation is a current non-historical deny record in the domain security family; it may be cleared only by an explicit authorized operation and every transition advances the domain security revision. Security erasure creates a permanent deny tombstone, becomes effective when that deny commits, cannot be cleared, excludes the entity and its derived representations from every snapshot and triggers prioritized asynchronous physical removal. Erased identities are not reused in a way that could revive retained references.

MVCC garbage collection retains the oldest revision required by any active snapshot, valid cursor/read token, internal consumer replay requirement, configured historical-read window or backup/recovery boundary. Interactive snapshots and cursors have bounded lifetimes; cursors never outlive their data snapshot. Consumers that exceed bounded retention rebuild, and a requested revision whose required versions are gone fails explicitly as an expired snapshot. Security-erasure tombstones are not reclaimed by ordinary MVCC GC. Exact time and byte defaults are selected from baseline measurements rather than embedded as architecture invariants.

### 23.3 Accepted stable type and field identity decision

Declared node and edge types have stable `EntityTypeID` values, and every declared property, payload field and metadata field has a stable `FieldID`. Names and labels are mutable schema bindings rather than identities. Conceptually, a field definition contains its ID and structural value contract, while an entity-type field binding maps an entity type, field ID, namespace and current display name. One field ID may be intentionally shared by multiple entity types. If a concrete entity matches multiple types, each namespace/name path must resolve to exactly one field ID; overlapping bindings use the same shared ID or schema validation rejects the ambiguity.

Authoritative declared values are canonically keyed by field identity, using an interned or compact physical encoding where useful; undeclared permissive values remain keyed by dynamic path. Public graph requests and responses continue to use schema names, resolved through the active or snapshot-pinned schema. Mutations and journal records carry field IDs for declared values and explicit dynamic paths for undeclared values; consumers never infer a declared identity from the current name.

A rename preserves identity only when an existing type/field ID or an explicit rename operation establishes continuity. Removing one name and adding another without that continuity is delete plus create, even when a planner reports a probable rename. Display-name and compatible metadata/constraint changes may preserve identity. Moving between properties, payload and metadata, incompatible value reinterpretation, deletion followed by name reuse, or other structural replacement receives a new ID and an explicit migration. Structural contract changes still version and rebuild affected dependencies/indexes even when identity remains valid.

Permissive undeclared fields remain available for storage, path filters/scans, projection, ad hoc queries and catch-all lexical projection. They do not receive rename-stable identities and initially cannot be sources for durable embedding definitions, durable derived-data dependencies, unique/ordered indexes, field-specific durable ranking contracts or cross-entity dependency records. A catch-all projection uses a stable wildcard projection identity rather than creating one catalog field per observed key. Promoting a dynamic path allocates a field ID, records the source path, validates existing values, starts canonical writes and performs bounded backfill/lazy normalization; incompatible existing values require an explicit migration policy and are never silently discarded.

A declared object/JSON root may be referenced by field ID plus a canonical JSON Pointer subpath. Initially, any logical change below the root advances the root field revision and conservatively invalidates subpath dependencies; nested keys have no independent rename stability unless separately declared by a future schema feature. Built-in payload, endpoint, label/type-binding and system metadata identities use seeded permanent IDs rather than special string comparisons.

Existing schemas receive deterministic bootstrap type and field IDs from a versioned UUID namespace and their current domain/kind/type/namespace/name, and those IDs are persisted immediately rather than recomputed after rename. Existing string-keyed graph records remain readable through a temporary schema-aware adapter while new writes normalize to canonical identity storage and background migration proceeds. Ambiguous multi-type bindings fail preflight and require explicit mapping; they are never guessed.

### 23.4 Accepted global embedding-type claim decision

The system-wide catalog stores a durable claim with claim ID, type ID and immutable fingerprint, target partition, root resource kind/ID, idempotent operation ID, state and catalog revisions. Global states are `RESERVED`, `BOUND` and `RELEASED`. The target partition stores a local binding record with the same identities and fingerprint and state `BOUND`, `DELETED` or `ABANDONED`. A claim ID can never bind to another resource. Both global and local records are replay-idempotent and snapshot-owned.

Creation reserves the global claim while the type is ACTIVE, then commits the root resource and local `BOUND` record atomically in the target partition. Deterministic partition apply carries the claim identity and fingerprint and performs no remote catalog read. A subsequent global binding acknowledgement changes `RESERVED` to `BOUND`; if acknowledgement is lost, the still-reserved claim remains conservative and reconciliation may complete it.

A claim may be released after failed or abandoned creation only after the target partition commits an `ABANDONED` tombstone. That command fails if the resource or a bound record exists, and the tombstone rejects any delayed create using the claim ID. Resource deletion first removes or fences every local dependent, then atomically deletes the root and commits a `DELETED` binding tombstone; only afterward is the global claim released. Failure of the final global release leaks a conservative claim but never permits unsafe retirement or deletion. If the target partition is unavailable, no absence is inferred and the claim continues to count.

Claim reservation and deprecation are serialized in the global catalog Raft log. A reservation ordered before deprecation may complete; DEPRECATED rejects later reservations. Retirement is a long-running operation that deprecates the type, enumerates non-released claims, reconciles reserved claims, obtains durable fencing acknowledgements from every owning partition, rechecks the claim set and then commits RETIRED. Deletion requires RETIRED plus zero non-released or unresolved claims and writes a permanent global tombstone. Reactivation is allowed only from DEPRECATED and must coordinate with any active retirement operation.

Reconciliation maps local `BOUND`, `ABANDONED` and `DELETED` evidence to the corresponding safe global transition. Missing/mismatched resource identity or fingerprint fails closed; an unavailable partition remains blocked. Reconciliation is bounded, idempotent and operator-inspectable. Apply limits to claims per type, unresolved claims per partition, concurrent retirement operations and work per reconciliation run; exhaustion blocks new catalog dependents, not graph writes.

Migration registers/resolves global types, inventories claim-owning roots in each partition, creates deterministic migration claims and local bindings, and reconciles them before retirement/deletion is enabled. Ambiguous legacy resources remain explicit blockers. This ordered global-reserve/local-bind-or-abandon/local-delete/global-release workflow is conservative cross-group coordination, not a general cross-group transaction.

### 23.5 Accepted transaction-local retrieval decision

Pure graph operations retain read-your-writes in a read-write transaction through the existing bounded graph overlay: direct entity reads, scans, property filters, traversal, aggregation and mutation matching observe the transaction base revision plus staged node/edge puts, replacements and deletions. Graph cursors bind transaction ID, base revision and mutable overlay identity and are rejected after the overlay changes. This support does not imply predicate locking or serializable query semantics; authoritative commit-time write and revision-fence checks remain decisive.

The initial replacement retrieval engine does not execute retrieval-backed operations in any read-write transaction, even when its current overlay is empty. Retrieval-backed means lexical/text predicates, semantic or vector search, hybrid retrieval, Search Profile execution, caller-supplied typed-vector retrieval and any GQL statement or mutation whose matching depends on those operators. The complete operation fails with structured reason `TRANSACTION_LOCAL_RETRIEVAL_UNSUPPORTED` before index/posting/vector access, query inference, provider-budget mutation or graph mutation. It never reads only the committed base while ignoring private writes, silently converts to a read-only/latest snapshot, returns partial results or treats a typed vector as an exception.

A GQL mutation containing a retrieval predicate is rejected before its statement mutation scope begins. In a multi-statement script, the rejected statement follows the ordinary stop-on-error and statement-atomicity contract; earlier successfully staged statements are not retroactively committed or rolled back by the retrieval rejection. Callers that need retrieval commit or roll back the write transaction and open a read-only transaction or use an implicit server-created read snapshot.

Side-effect-free `EXPLAIN` may compile the prospective retrieval plan in a read-write transaction but performs no graph/index/vector/provider reads and reports through typed explain preconditions that execution requires a read-only transaction. Execution fails with gRPC `FAILED_PRECONDITION`, `google.rpc.ErrorInfo` domain `myceldb.io` and reason `TRANSACTION_LOCAL_RETRIEVAL_UNSUPPORTED`; execution support is not implied by a successful explain. Read-only transactions continue to bind retrieval to their selected data revision plus current `ReadSecurityContext`, catalog/index versions, coverage policy and snapshot retention.

Future transaction-local retrieval requires a separately accepted bounded design: freeze a statement overlay identity `(transaction ID, base revision, overlay version)`; combine the committed read view with private suppression/replacement/creation; analyze private lexical documents into query-local statistics without publishing them; treat changed sources as making committed embeddings transaction-locally stale; expose private caller-supplied vectors only through bounded exact overlay search; report missing private embeddings; never launch managed stored-embedding generation inside the transaction; bind candidate sets and cursors to the overlay identity; invalidate continuation after mutation; and apply current security and all execution/coverage budgets. ANN/shared statistics cannot traverse private data without such a design. If future query embedding invokes a provider, its durable charge survives transaction rollback.

Read snapshots pin data versions and physical resources. Readers must never observe half a commit. A follower must establish a suitable Raft read barrier for latest linearizable reads, or explicitly offer a weaker revision-bound mode. A minimum-revision token supports read-after-write across replicas; route, wait or fail if unavailable. Every read also acquires the current `ReadSecurityContext`; an old data snapshot never revives historical authorization or bypasses a current security invalidation. Retention must cover active data snapshots and replay needs. Snapshot installation must restore authoritative stores and journal boundary consistently; local indexes may be discarded and rebuilt. Do not compact the Raft log before the recoverable authoritative snapshot/checkpoint permits it.

Acceptance: concurrent writes to the same field conflict; independent writes can commit; a source changed after a worker read causes publication rejection; kill the process after each participating-family append and sync, before and after commit-record append/sync, and before and after visible-watermark publication; verify that prepared records remain invisible, durable commits recover completely, and journal/data revisions cannot diverge. Leader failover preserves acknowledged commits; snapshot installation restores one complete watermark; a pinned reader observes an ordinarily updated or deleted old version according to its data revision. Test access revocation and security erasure against pinned snapshots and in-flight unary/streaming reads separately from ordinary MVCC deletion. Prove that authorization change-away-and-back advances monotonic revisions, unrelated-principal changes do not invalidate the caller, cursors reject changed security tuples, provider authorization remains a separate fence, and legacy hash-derived authorization tokens are invalidated during migration. Explicit type/field rename preserves identity and revisions; delete-plus-add and name reuse do not; overlapping entity types cannot resolve one path to different IDs; permissive values remain usable for ad hoc access but are rejected from stable contracts; promotion preserves or explicitly rejects existing values; nested subpaths invalidate conservatively; replay and snapshots preserve IDs while legacy string-keyed data remains readable during migration. Verify pure graph queries observe created/updated/deleted private nodes and edges with overlay-bound cursor invalidation, while empty and non-empty read-write transactions reject lexical, vector, semantic, hybrid, profile and typed-vector retrieval before index/provider/budget or mutation access; Explain remains side-effect-free and commit followed by a read-only retrieval observes the committed revision.

## 24. Derived data dependency contracts

```go
type Freshness uint8 // MISSING, CURRENT, STALE, INVALID
type FreshnessPolicy uint8 // CURRENT_ONLY, ALLOW_STALE

type DerivationProvenance struct {
    DefinitionVersionID DerivationVersionID
    Sources []SourceSnapshot
    PublishedRevision Revision
    GeneratedAt time.Time
    ContractFingerprint [32]byte
}
type DerivedValue struct {
    Target DataRef
    Value Value
    Revision Revision
    Provenance DerivationProvenance
}
type DependencyEdge struct {
    Source DataRef
    Target DataRef
}
```

Maintain reverse dependency lookup by source identity. Compile same-entity selectors from schema; register dynamic cross-entity and collection dependencies with publication. A collection selector must track membership and relevant member fields, including new members not present in previous provenance. Validate dependency DAG at schema compile and dynamic publication; graph relationship cycles remain legal. Reject derivation cycles. Generation contract changes (e.g. prompt version) create a new contract identity and invalidate affected representations according to policy.

Effective freshness algorithm: if no published value, MISSING; if the owner or required source is absent at the requested data revision, apply the contract's missing/invalid rule; if the owner/source is currently security-invalidated, INVALID at every data revision; if any required source revision differs or upstream effective freshness is STALE/MISSING, STALE (missing required source may instead invalidate according to contract); otherwise CURRENT. INVALID propagates transitively. Evaluate ordinary existence and revisions at the requested data snapshot while applying current security restrictions. Cached flags are acceleration only; they cannot override authoritative checks. Distinguish ordinary source edits/deletion from security-sensitive removal. Publication validates all expected source revisions and upstream validity at commit. A newly generated value from stale upstream data must not be labeled CURRENT; preferred default is to reject publication until required upstream data is current.

Example: page payload r10 -> summary r11 -> vector set r12. Payload update r13 makes summary and vector effectively stale, although vector's direct source revision remains r11. Summary publication r14 makes old vector directly stale; replacement set r15 restores current status. Page save never waits for the managed or external worker. For a daily journal, adding/removing an entry invalidates the summary even if no existing member changed. Worker status (queued/running/failed), whether owned by Mycel automation/semantic maintenance or an external publisher, is never conflated with freshness.

Acceptance: selective field edits invalidate only dependent values; collection insertion/removal/member edit invalidates collection summary; transitive invalidation works; cycles rejected; stale publication races rejected; ALLOW_STALE never permits INVALID; managed and external worker retries are idempotent; inference authorization and provider-budget fences precede provider access; source provenance cannot expose unauthorized content.

## 25. Embedding catalog, sets and API contracts

```go
type EmbeddingType struct {
    ID EmbeddingTypeID
    Name string
    SpaceID SpaceID
    Format VectorFormat
    Dimensions uint32
    DefaultMetric DistanceMetric
    Normalized bool
    State TypeState
    Metadata map[string]string
}
type EmbeddingTypeUsageClaim struct {
    ID EmbeddingTypeUsageClaimID
    TypeID EmbeddingTypeID
    TypeFingerprint [32]byte
    TargetPartition PartitionID
    ResourceKind TypeUsageResourceKind // claim-owning root class
    ResourceID CatalogResourceID
    OperationID string
    State TypeUsageClaimState // RESERVED, BOUND or RELEASED
    CreatedRevision uint64
    BoundRevision uint64
    ReleasedRevision uint64
}
type EmbeddingTypeClaimBinding struct {
    ClaimID EmbeddingTypeUsageClaimID
    TypeID EmbeddingTypeID
    TypeFingerprint [32]byte
    ResourceKind TypeUsageResourceKind
    ResourceID CatalogResourceID
    State TypeClaimBindingState // BOUND, DELETED or ABANDONED
    PartitionRevision Revision
}
type EmbeddingDefinition struct {
    ID DefinitionID
    Name string
    OwnerType EntityTypeID
    CurrentVersionID DefinitionVersionID
}
type EmbeddingGenerationPolicy struct {
    Mode GenerationMode // MYCEL_MANAGED, EXTERNAL or EITHER
    InferenceProfileVersionID InferenceProfileVersionID
    QueryInferenceProfileVersionID InferenceProfileVersionID
    ProviderBudgetPolicyID ProviderBudgetPolicyID
}
type EmbeddingDefinitionVersion struct {
    ID DefinitionVersionID
    DefinitionID DefinitionID
    Version uint64
    TypeID EmbeddingTypeID
    TypeFingerprint [32]byte
    TypeUsageClaimID EmbeddingTypeUsageClaimID
    Sources []SourceSelector
    Generation EmbeddingGenerationPolicy
    Cardinality Cardinality // SINGLE or MULTIPLE
    Required bool
    ContractFingerprint [32]byte
    Freshness FreshnessPolicy
    State VersionState
}
type EmbeddingSet struct {
    ID EmbeddingSetID
    Owner EntityRef
    DefinitionVersionID DefinitionVersionID
    Generation uint64
    Revision Revision
    State SetState
    Sources []SourceSnapshot
    SourceFingerprint []byte
    ExpectedCount *uint64
    EmbeddingCount uint64
    CreatedAt time.Time
    PublishedAt *time.Time
}
type EmbeddingInstance struct {
    ID EmbeddingID
    SetID EmbeddingSetID
    InstanceKey string
    SourceSegment *SourceSegment
    RepresentedSources []DataRef
    Vector Vector // logical representation; physically separate
}
```

Type registration validates supported format, positive dimensions, compatible metric and explicit space identity. Reject NaN/Inf. The accepted numerical contract preserves finite Float32 subnormals, rejects zero vectors for cosine and unit-normalized types, permits zero for inner product and squared L2, and validates `UNIT_L2` with `abs(norm - 1) <= 1e-4`; section 26.2 defines canonical conversion, scoring and tie behavior. Type compatibility requires explicit compatible space, dimension and numerical/metric contract; do not infer from provider name. Structural type fields immutable. The global catalog grants idempotent usage claims only for ACTIVE types. A definition create or activation command pins the claim, type identity and structural fingerprint; it never depends on mutable type metadata or an apply-time remote read. Sets and vectors owned by that definition do not create per-instance global claims, and the definition claim cannot be released while they or other local dependents remain. DEPRECATED permits existing and already-claimed use but no new claims. RETIRED permits read/export/delete only after operational dependents are fenced. DELETED requires zero live or unresolved claims and preserves a tombstone. Reactivation from DEPRECATED is allowed. Seed migrations must be idempotent, use stable IDs, and report conflicts rather than overwrite.

Definition version structural hash includes resolved type, canonical source selectors, cardinality and generation/preprocessing contract. A managed generation policy pins compatible versioned inference profiles and provider-budget policy; endpoint/credential rotation may preserve the definition only when the resolved model/type and preprocessing contract remain compatible. Default changes create versions only for affected definitions. Stable definition identity survives rename. PREPARING allows generation/build/test; ACTIVE normal; DEPRECATED existing use; RETIRED no operational use; DELETED no references. Replacement activation atomically updates current pointer and optionally deprecates predecessor. Explicit version queries must obey lifecycle. Schema removal deprecates rather than deletes. Model migration builds new sets/indexes without mixing incompatible spaces; activate coordinated catalog references only when readiness policy is satisfied.

Set operations and preconditions:

| Operation | Preconditions and effect |
|---|---|
| Create | Valid owner and definition version; allocate unique generation; capture source snapshots; BUILDING |
| Put batch | BUILDING only; validate dimensions, keys and source references; retry same key/payload idempotently, reject conflicting duplicate |
| Finalize | BUILDING; validate expected count and cardinality; freeze contents; READY |
| Publish | READY; validate source snapshots, owner, contract, generation ordering and current pointer at commit; atomically supersede old set and publish new |
| Abort | BUILDING or READY; ABORTED; no search eligibility |
| Delete | No active publication or retained references; reclaim after snapshot safety |

Uniqueness: (owner, definition version, generation), (set ID, instance key), at most one published set per owner/version. Single cardinality is zero or one; required definitions must enforce their specified minimum at the appropriate publication boundary, not block ordinary graph saves awaiting managed or external AI. Empty multiple sets may represent completed empty output; distinguish from missing. Finalized contents immutable. Older generation cannot overwrite newer published generation even if both were produced from identical source revisions. A failed replacement leaves the prior publication intact. Publish a set and its pointer in one logical transaction; emit change record for old and new sets. Index membership is independent of set existence. Convenience single-vector operation performs equivalent validation and publication atomically.

```yaml
defaults:
  embeddings:
    type: openai.text-embedding-3-small.1536
node_types:
  page:
    properties:
      summary:
        type: string
        derived: {sources: [payload], generation: mycel_automation,
                  inference_profile: significance-summary-v1}
        embeddings:
          - name: discovery
            generation: {mode: mycel_managed, inference_profile: page-embedding-v1}
          - name: compact
            type: openai.text-embedding-3-small.512
    payload:
      type: text
      embeddings:
        - name: content
          cardinality: multiple
    embeddings:
      - name: overview
        sources: [properties.title, properties.summary]
```

Example syntax only: declare title in a real schema. Resolve schema/node/edge/payload/property defaults at compile time, with explicit definition override and enablement separate from type. Persist resolved IDs, not mutable names. Test schema changes, incompatible spaces, concurrent publishers, failed batch retries, empty sets, stale upstream, old snapshots and replica replay of actual vector bytes.

## 26. Authoritative vector storage and numerical contracts

```go
type VectorLocation struct {
    SegmentID SegmentID
    Slot uint64
}
type VectorExtent struct {
    SegmentID SegmentID
    FirstSlot uint64
    Count uint64
}
type VectorReadHandle interface {
    Revision() Revision
    Get(id EmbeddingID) (VectorView, error)
    GetBatch(ids []EmbeddingID) ([]VectorView, error)
    Scan(selector VectorSelector) (VectorIterator, error)
    Close() error
}
type DistanceKernel interface {
    Score(query, candidate VectorView) (float64, error)
}
```

### 26.1 Accepted authoritative vector format and limits

The initial authoritative encoding is dense IEEE-754 Float32 in little-endian order; the initial API supports Float32 rather than promising preservation of unsupported Float64 input. Each homogeneous segment has a 4 KiB versioned header carrying magic, format/header version and length, segment ID, embedding type ID/fingerprint, dimensions, component format/width, slot stride/capacity, data offset, checksum algorithm and header checksum. Vector data begins at a 64-byte-aligned offset and each slot uses `roundUp(dimensions * 4, 64)` bytes with checked offset arithmetic. Numerical bytes are separate from embedding metadata; the authoritative location family maps embedding ID to replica-local segment/slot plus set/instance/type/visibility information.

Use CRC32C for approximately 1 MiB segment data blocks and SHA-256 for complete segment, snapshot and backup manifests. The target segment size is 256 MiB and the hard ceiling is 1 GiB. Segment IDs and physical slots are replica-local and never appear in Raft or public contracts.

Initial replicated ingestion limits are authoritative cluster/catalog policy: 4 MiB default and 8 MiB hard serialized vector-batch command size; 256 default and 1,024 hard vectors per batch; 8,192 maximum dimensions and therefore 32 KiB maximum raw Float32 bytes per vector; eight pending vector proposals per partition by default; 4 MiB snapshot chunks with a 16 MiB hard ceiling. Both encoded-byte and count limits apply. Limits above the hard ceilings require a format/qualification revision, not node-local configuration. Admission occurs before proposal and uses stable resource-exhaustion reasons; deterministic apply has no wall-clock timeout.

Initial BUILDING-set policy per authorization/accounting scope permits 32 active sets and 1 GiB total unfinalized vector bytes. The default single-set maximum is 1 GiB with a 4 GiB hard ceiling. Managed and external generation use explicit accounting scopes, and exhaustion blocks embedding ingestion rather than graph writes. These conservative defaults must be confirmed by Phase 0 measurements before Phase 4 implementation.

Streaming upload is a transport wrapper over committed batches and returns batch ID, digest, committed revision, vector count and byte progress. Finalize validates expected count/cardinality, type/dimensions, unique instance keys, conflicts and complete set digest; publication does not resend bytes. Snapshot manifests bind segment lengths/checksums, location-table and transaction-log boundaries and committed vector-batch watermark. Transfer persists and verifies bounded chunks, resumes at verified boundaries, rate-limits recovery and keeps the replica unready until every committed mapping validates. Memory remains proportional to a small number of chunks, never the complete pool.

Pool per embedding type -> segment -> extent -> fixed-width slot. Prefer contiguous extents per set; incremental writes may allocate several extents. Stable embedding ID maps to replica-local physical location. Batch reads may reorder physical I/O but must preserve result identity. Read views are read-only by contract (Go slices do not enforce immutability) and valid only while handle pinned. No use after close. Explicit I/O and in-memory backends may implement same contract.

Segment states WRITABLE -> SEALED -> COMPACTING -> RETIRED -> DELETED. Compaction selects live/retained vectors, copies bytes, durably writes replacement, atomically publishes location mapping, and retains old mapping/file until readers and snapshots release. Concurrent changes must be reconciled by conditional map publication. Crash before publication leaves orphan replacement; crash after publication must recover new mapping. Physical relocation is replica-local and does not emit logical change or alter logical embedding or ANN node identity. Unlike lexical index files, authoritative vector bytes must survive recovery and backup; they cannot be assumed regenerable.

### 26.2 Accepted Float32 scoring and normalization decision

Authoritative stored components and caller-supplied query components are IEEE-754 Float32. A provider response may arrive as Float64 JSON numbers, but after any explicitly pinned preprocessing it is rounded exactly once to Float32 using round-to-nearest, ties-to-even before validation, digesting, publication or scoring. The managed query path applies the same conversion without persisting the vector. NaN, infinity and values that overflow Float32 are rejected. Finite subnormals and signed-zero component bytes are preserved; optimized kernels may not enable flush-to-zero/denormals-are-zero behavior and must route unsupported cases to the scalar path.

Initial normalization contracts are `NONE` and `UNIT_L2`. `UNIT_L2` computes the canonical norm and requires `abs(norm - 1) <= 1e-4`; this tolerance is part of the immutable type fingerprint and requests cannot loosen it. Inputs are never silently normalized. A profile/type may pin an explicit L2-normalization preprocessing step, in which case it normalizes in Float64, rounds each result once to Float32 and then validates the final Float32 vector. A zero vector is valid for inner product and squared L2 but invalid for cosine and `UNIT_L2`. A zero-norm cosine query is invalid input; a persisted zero-norm cosine candidate is incompatible/corrupt generation state and fences that generation rather than becoming a zero-score non-match.

The canonical scalar reference converts each Float32 component exactly to Float64 and processes dimensions in ascending order using IEEE-754 fused multiply-add. Inner product accumulates `fma(q_i, c_i, sum)`. Squared L2 computes the Float64 difference and accumulates `fma(diff, diff, sum)`. Cosine separately accumulates dot product and both squared norms and computes `dot / (sqrt(qnorm2) * sqrt(cnorm2))`. A cosine overshoot is clamped to `[-1, 1]` only when it is within the accepted cosine kernel tolerance; a larger violation is an error. Reported negative zero is canonicalized to positive zero.

Public relevance score is always higher-is-better and remains protobuf `double`: cosine score is cosine similarity, inner-product score is the dot product, and squared-L2 score is the negative squared distance. Evidence also reports the raw metric value and its orientation; squared-L2 raw metric is the nonnegative distance. Scores are not normalized to `[0, 1]`, and unrelated lexical/vector path scores are never directly fused as though they shared a scale. Minimum-score thresholds use the higher-is-better relevance score, are inclusive and are evaluated after canonical scoring and before final limit truncation.

Let `d` be dimensions and `epsilon64 = 2^-52`. An optimized inner-product score must differ from the canonical reference by at most `max(1e-12, 32*d*epsilon64*sum(abs(q_i*c_i)))`; squared L2 uses `max(1e-12, 32*d*epsilon64*distance)`; cosine uses `max(1e-12, 64*d*epsilon64)`. These are correctness ceilings, not permission to use Float32 accumulation. Exact search must return the same identities and order as exhaustive canonical scalar scoring; an optimized implementation must canonically rescore any uncertainty set that could alter Top-K or threshold membership. Final exact scores are computed from authoritative Float32 vectors. ANN may produce a different candidate set, but every returned ANN candidate is exactly rescored from authoritative Float32 before thresholding, ordering and evidence.

There are no epsilon/fuzzy ties. Two candidates tie only when their canonical relevance scores are equal after zero canonicalization and any permitted cosine clamp. Break a pre-projection tie by stable embedding identity and a final projected-result tie by canonical result identity; use canonical byte ordering for typed IDs. Never use insertion order, map iteration, physical segment/slot, local document ID, replica, timestamp or generation build order. Deduplication that selects a best equal-scoring embedding uses the same stable identity rule.

SIMD dispatch may use AVX2, AVX-512 or NEON with portable fallback, but exact results must satisfy the scalar-reference ordering contract on AMD64 and ARM64. Keep kernels free of per-vector catalog lookups and fast-math modes that violate IEEE behavior. Quantized representations remain rebuildable candidate accelerators and never determine the final returned score. Float16, Int8, PQ and binary authoritative formats remain deferred.

Acceptance: byte-for-byte vector preservation across bounded direct Raft batches, relocation, restart, snapshot installation and replication; idempotent batch retry and conflicting-digest rejection; interrupted upload resume and abort; leader failover during BUILDING; command/byte quota enforcement and backpressure; invalid vector rejection; batch retrieval identity correctness; pinned handle survival through compaction; bounded-memory checksummed vector snapshot/rejoin; provider/caller Float32 conversion, normalization boundaries, zero vectors, signed zero, subnormals, cancellation and maximum dimensions; exact Top-K/threshold/tie equivalence to the canonical scalar reference; ANN final authoritative rescoring; scalar/SIMD tolerance on AMD64 and ARM64; cold/warm scans benchmarked; no Go heap copy proportional to the entire mapped pool.

## 27. Index catalog and maintenance contracts

```go
type IndexDefinition struct {
    ID IndexID
    Name string
    Kind IndexKind
    CurrentVersionID IndexVersionID
    Metadata map[string]string
}
type IndexDefinitionVersion struct {
    ID IndexVersionID
    DefinitionID IndexID
    Version uint64
    Membership MembershipDefinition
    Partitioning PartitionDefinition
    Configuration IndexConfiguration // typed per kind
    StructuralHash [32]byte
    State VersionState
}
type IndexGeneration struct {
    ID IndexGenerationID
    VersionID IndexVersionID
    PartitionKey PartitionKey
    Algorithm IndexAlgorithm
    State IndexGenerationState
    BuildRevision Revision
    AppliedRevision Revision
    EntryCount uint64
    StorageBytes uint64
}
```

Logical definitions and active pointers replicated; physical generations, manifests, progress and compaction local. Membership initially explicit definition versions or lexical projections; partition by configured property such as workspace_id. Missing/null partition values require explicit reject/default-partition policy. A partition is not authorization. Logical partition can be empty without physical files. Multiple indexes may reference same embedding definition. Index structural changes (metric, ANN family, family-specific construction parameters, sources, partition key, index-time analyzer, quantization configuration) create version; runtime tuning and metadata do not. Adaptive Flat/ANN switch within the immutable permitted algorithm policy creates a generation only. Definition lifecycle PREPARING/ACTIVE/DEPRECATED/RETIRED/DELETED; generation BUILDING/CATCHING_UP/READY/SERVING/SUPERSEDED, FAILED on build error. Rebuild failure leaves old generation serving.

### 27.1 Accepted activation and replica-readiness decision

A logical version remains PREPARING until every existing non-empty logical partition has at least one replica-local generation that is READY, structurally/configuration compatible, integrity validated, security-population compatible and caught up through the required activation revision. Empty logical partitions require no physical file. Activation is a replicated atomic switch of the logical active-version pointer; the predecessor remains retained for pinned readers and rollback until safe reclamation. Exact fallback alone does not certify initial activation of a non-empty partition.

A local READY generation becomes SERVING only when its logical version is active, its manifest/checksums and source snapshot/replay boundary validate, build/applied revisions are contiguous, statistics and security population are compatible and no leadership/configuration fence applies. Activation does not claim every replica is ready. A request uses a compatible ready local generation, routes to a ready replica satisfying its minimum revision, uses an explicitly allowed bounded fallback, waits when requested or fails explicitly. It never substitutes an incompatible previous logical version. A promoted replica without a local baseline remains fenced. If every physical generation is later lost, logical activation remains; the system degrades to bounded fallback/rebuild/error rather than silently reactivating an incompatible predecessor.

Online build: pin snapshot B; enumerate eligible population; construct local generation; replay journal after B; validate membership, coverage and configuration; publish serving state atomically; retain predecessor for pinned readers. Coordinate publication with concurrent journal application so no gap or duplicate. Physical ANN results may differ across replicas; authoritative data and eligibility must agree.

```go
type ChangeBatch struct {
    Revision Revision
    TransactionID TransactionID
    Changes []ChangeRecord
}
type ChangeRecord struct {
    Kind ChangeKind
    Entity EntityRef
    Detail ChangeDetail // typed union
}
type ConsumerCheckpoint struct {
    ConsumerID ConsumerID
    AppliedRevision Revision
    UpdatedAt time.Time
}
```

Journal records node/edge creation/deletion, property/payload changes, derived publication/freshness, set publication/supersession, partition changes and catalog activation. Include old/new identities, revisions and partition keys sufficient to resolve changes; avoid duplicating large payloads/vectors. Preserve source history until replay or rebuild. Generate deterministically during authoritative apply. Consumer at-least-once; idempotence keyed by revision and mutation identity; checkpoint only after recoverable application. No gaps across transaction batches. Compile reverse mapping from changed fields/definitions to affected indexes; do not scan catalog on each edit. Ordinary stale vectors may remain indexed; eligibility checked at query. Partition move atomically changes logical membership; old partition excludes immediately, new partition delta covers pending insert. Retention bounded by time/size; lagged internal consumer rebuilds, external subscriber gets explicit checkpoint-expired error. The storage/index scheduler budgets CPU, memory, I/O and concurrency for indexing, build, merge, compaction and GC; prioritize interactive lag without starving recovery. Managed provider invocations use the separate inference/automation scheduler and provider-budget controls, with shared host-level resource admission where required.

Acceptance: online rebuild under concurrent writes; failed replacement; journal replay twice; crash before checkpoint; partition move while lagging; expired journal rebuild; replica readiness mismatch; verify no physical compaction events in logical journal.

## 28. Native lexical physical contracts

```go
type TermKey struct {
    FieldID LexicalFieldID
    Term string
}
type TermEntry struct {
    DocumentFrequency uint64
    TotalTermFrequency uint64
    PostingOffset uint64
    PostingLength uint64
    PositionOffset uint64
    PositionLength uint64
    BlockCount uint32
}
type PostingBlockHeader struct {
    FirstDocumentID uint32
    LastDocumentID uint32
    PostingCount uint32
    MaxTermFrequency uint32
    MinFieldLength uint32
    DataOffset uint64
    DataLength uint32
}
type PostingIterator interface {
    Next() bool
    Advance(target uint32) bool
    DocumentID() uint32
    TermFrequency() uint32
    Err() error
    Close() error
}
type LexicalManifest struct {
    GenerationID IndexGenerationID
    PartitionKey PartitionKey
    Revision uint64
    AppliedRevision Revision
    Segments []SegmentReference
    Deletions []DeletionReference
    Statistics StatisticsReference
}
```

Logical document ID identifies owner + projection (and instance key if multiple documents per projection). Segment-local uint32 IDs may change during merge; cap segment population accordingly. Store source revision and stable owner mapping. A document projection contains named fields, each with source selector, analyzer version, optional positions/offsets and ranking configuration. Multiple representations of one source allowed. Lexical documents are rebuildable; do not duplicate original payload by default. Graph candidate sets must be translated to local document IDs before intersection; never compare IDs across segments.

Analyzer pipeline: character filters -> tokenizer -> ordered token filters -> positions/offsets. Built-ins standard, keyword, English, French, technical, multilingual (language handling policy explicit). Technical analyzer preserves normalized complete identifier and components: EmbeddingDefinitionVersionID -> embeddingdefinitionversionid, embedding, definition, version, id. Specify token graph/position increments and offset units; ensure phrase semantics and length normalization are not distorted by synonyms or overlapping tokens. Index-time analyzer version pinned; incompatible change rebuilds index. Query-time compatible synonym changes do not require rebuild. Exact keyword semantics (case-sensitive or normalized) explicit. Use low-level language libraries if useful; do not delegate native index architecture to Bleve/Lucene.

Writable dictionary hash map; sealed dictionary sorted compact array initially, binary search and prefix range enumeration. FST later. Keys are (field, normalized term); term IDs segment-local. Postings sorted by local document ID; separate doc ID, frequency, position and optional character offset streams. Example IDs 1000,1003,1008,1010,1022,1025 -> deltas 1000,3,5,2,12,3 -> 7 unsigned-varint bytes versus 24 raw uint32 bytes (excluding headers). Blocks independently decodable with base ID and offsets; benchmark 64/128/256 postings. Store safe bound ingredients (max TF, min field length) rather than permanently baked query-specific bounds. Advance returns first posting >= target, monotonic; specify iterator initial/exhausted behavior and error handling. Decode positions only for phrase/proximity/highlighting. Reject malformed offsets, overflow and corrupt blocks.

Sealed segment layout (initial single file): header (magic, format version, ID, checksums); document table; field lengths; dictionary; posting blocks; positions; offsets; forward term inventories; statistics; section directory/footer. Explicit byte order, integer widths, section bounds, checksum scope and alignment to be specified before coding. Memory map sealed files; no mutable writes. Mutable indexing buffer freezes at memory/document/time thresholds. Durable manifest references only fsynced validated files; publish via crash-safe atomic mechanism including directory durability as required by platform. Pin old manifest for readers. Deletion overlays revision-bound, not one mutable global bitmap. Document update adds new version and suppresses old at revision boundary.

Size-tiered merging initially: choose compatible segments; pin manifest; retain versions required by snapshots; merge sorted dictionaries/postings without reanalyzing original text; remap local doc and term IDs including forward inventories; reconcile concurrent deletions; persist replacement; conditional atomic manifest switch; reclaim after reader release. No logical statistics change from merge. Shared segment infrastructure handles mapping, pinning, checksums, publication and reclamation; specialized merge algorithms remain independent. Physical index corruption recoverable by rebuild. No separate lexical WAL initially; committed journal replay is recovery source.

Acceptance: round-trip every codec; malformed file fuzz tests; exact term/phrase/Boolean results against reference; field-specific matches; merge preserves scores and old readers; concurrent update during merge; crash at each manifest publication boundary; no duplicate logical document after flush; benchmark allocations, bytes decoded and many small partitions.

## 29. Corpus statistics and ranking contracts

```go
type CorpusStatisticsReader interface {
    Revision() Revision
    DocumentCount() uint64
    FieldStatistics(id LexicalFieldID) (FieldStatistics, error)
    TermStatistics(keys []TermKey) ([]TermStatistics, error)
    Close() error
}
type LexicalScorer interface {
    Score(doc DocumentFeatures, query QueryFeatures,
          stats CorpusStatistics) float64
}
type BoundedLexicalScorer interface {
    LexicalScorer
    UpperBound(block PostingBlockStatistics, query QueryFeatures,
               stats CorpusStatistics) float64
}
```

BM25: IDF(t)=ln(1+(N-df(t)+0.5)/(df(t)+0.5)); score=sum over query terms of IDF(t)*tf*(k1+1)/(tf+k1*(1-b+b*dl/avgdl)). Initial k1=1.2, b=0.75; require k1>0 and 0<=b<=1. Define repeated query term handling, absent/empty fields and zero corpus explicitly. BM25F: combine weighted normalized field frequencies F(t,d)=sum_j w_j*tf(t,d,j)/(1-b_j+b_j*len(d,j)/avglen(j)); apply saturation IDF(t)*(k1+1)*F/(k1+F). Nonnegative weights; skip absent/zero-frequency fields. DF across participating fields counts each logical document once, not sum of field DFs. If analyzers differ, define compatible term semantics or use separate ranked paths rather than combine unrelated tokens. Title weight 3, summary 1.5, content 1 illustrative; query-time ranking overrides do not rebuild if required features available.

Statistics per partition: live document count, per-field document count and total length, term DF and total TF, per-field DF/TF, union DF for participating fields. Compact forward inventory per document stores field, local term ID, TF and length. On update subtract old inventory then add new; net changes only; delete subtracts, move subtracts old partition/adds new. Example old [raft, provides, replication], new [raft, provides, distributed, consensus]: document count unchanged, length +1, replication DF -1, distributed/consensus +1. No full corpus scan for ordinary updates. Checkpoint + revision deltas, materialized current view, bounded hot cache; fetch only query term statistics once per query. Keep compatible old statistics for pinned snapshots. Persist statistics and posting visibility in same coherent manifest/read view.

Default statistics scope PARTITION even for graph-filtered candidates. SELECTED_PARTITIONS combines N, DF and total field lengths/counts before scoring (not averages of averages), only for compatible analyzers/fields and disjoint logical populations or explicit deduplication. INDEX optional; CANDIDATE_SET deferred. Example N=5000+3000+2000=10000, DF=50+100+25=175, total length=1,600,000, avg=160 assuming every document has field. All segments use the same scoring context. Merge must not change scores. Security: partition is not an ACL boundary; mixed-ACL statistics may leak inaccessible term presence. Initial shared statistics are allowed only within an explicitly homogeneous space/domain security population. Fine-grained or mixed-ACL search requires authorized statistics or the bounded exact authorized fallback; result filtering alone is insufficient. This is a required security gate.

### 29.1 Accepted security-population and mixed-ACL decision

A cataloged security population has a stable ID, scope, version, HOMOGENEOUS mode, membership-policy fingerprint and lifecycle state. Homogeneous means that a principal authorized for the population may access every non-security-invalidated entity in it and an unauthorized principal may access none. Initially a domain with all-or-none domain access is one population. A physical/index/Raft partition is not an authorization boundary. Population identity describes corpus visibility and is independent of the querying principal and current authorization revisions; ordinary grant/revocation changes who may access the population without rebuilding unchanged corpus statistics, while a structural visibility-policy change creates a new population version/identity and immediately fences incompatible generations.

Every lexical statistics view and ANN generation pins the population ID/version/fingerprint and contains one population only. A read view additionally proves current principal authorization and applies the current security-invalidation overlay. Multiple populations may combine statistics only after authorization to every included population and compatibility checks; otherwise execute separate ranked paths and fuse authorized results. ANN construction and traversal never cross a population boundary, and unrestricted mixed-population traversal followed by result filtering is forbidden.

A universal entity security invalidation does not make the remaining population mixed, but the current overlay removes the document from effective statistics and postings and prevents its vector from scoring, returning or ANN traversal. If an ANN structure cannot safely avoid an erased vertex, fence it and use exact fallback or rebuild. Ordinary MVCC deletion retains historical semantics.

For mixed/fine-grained ACL populations, secure vector fallback enumerates authorized embedding/entity IDs first and fetches/scores only those authoritative vectors. Secure lexical fallback enumerates authorized entities first, reads only their source text, builds a query-local corpus and computes authorized statistics. Both use the accepted coverage/resource limits and recheck current security before finalization. `INDEX_ONLY` fails without a certified secure index; `SNAPSHOT_COMPLETE` and `AUTO` may use bounded exact authorized fallback; `WAIT_FOR_INDEX` waits only for a secure generation. Initial mixed-ACL fallback does not return partial results and an explicit ANN-only requirement fails unsupported.

Candidate sets bind principal, authorization-revision token, security population, data revision and identity domain. Different contexts/populations cannot combine without explicit reauthorization and authorized projection/fusion. Results, Explain and diagnostics never disclose unauthorized population size, term/field statistics, ANN counts, filtered-candidate counts or evidence. If entity-specific ACLs appear before secure indexed populations exist, fail closed or use the bounded exact authorized fallback.

## 30. Snapshot-complete index read views

```go
type LexicalReadView interface {
    SnapshotRevision() Revision
    IndexedRevision() Revision
    Segments() SegmentReaderSet
    PendingChanges() LexicalOverlayReader
    Statistics() CorpusStatisticsReader
    Visibility() DocumentVisibilityReader
    Close() error
}
```

### 30.1 Accepted coverage budgets and retention decision

`INDEX_ONLY` uses the newest compatible serving base and already searchable delta without waiting, query-time source analysis or authoritative exact fallback; it may omit pending eligible data but still applies data visibility, freshness and current security. `WAIT_FOR_INDEX` waits only for a compatible contiguous searchable view and compatible statistics/configuration until the smaller of the request deadline and configured wait limit, then errors; it never silently falls back. `SNAPSHOT_COMPLETE` proves coverage through the selected data revision using a bounded combination of serving base, retained delta, brief wait, lexical query-local analysis, exact authoritative vector scan or another approved exhaustive authorized fallback. Missing embeddings remain MISSING derived data rather than uncovered indexed vectors.

Initial per-query defaults/hard ceilings are: pending revision span 10,000/100,000; query-local lexical documents 10,000/50,000; lexical source bytes 64/256 MiB; lexical exhaustive fallback documents 50,000/200,000; pending exact vectors 50,000/200,000; full vector fallback population 100,000/500,000; authoritative vector bytes scanned 512 MiB/2 GiB; coverage-specific working memory 128/512 MiB; wait duration 2/30 seconds. All applicable limits apply simultaneously and callers may request smaller limits but cannot exceed authorized server policy. These conservative values require benchmark confirmation before Phase 5.

Partial results require an explicit request policy and are reported as partial achieved coverage with uncovered revisions/counts and truncation/fallback evidence; they never claim SNAPSHOT_COMPLETE. EXACT remains exact only over the population actually considered. Stable structured failures distinguish unavailable coverage, index wait timeout/not-ready, expired snapshot, each coverage budget and unsupported security population.

Interactive snapshots default to two minutes with a ten-minute initial maximum; cursor lifetime has the same default/maximum and never exceeds its snapshot. The default historical-read window is fifteen minutes with an initial configurable maximum of twenty-four hours. Historical retrieval requires compatible retained graph/entity versions, embedding sets/vector mappings, ordinary deletion overlays, postings, statistics and analyzer/index/catalog versions; a high current watermark alone is insufficient. Superseded generations remain until no pinned reader or configured historical window needs them. Long builds use snapshot-plus-replay checkpoints rather than one long interactive snapshot. Missing required historical state returns an explicit expired-snapshot error.

Every response reports a domain-scoped requested revision selector, served and visible data revisions, opaque authorization-revision token, requested/achieved freshness/coverage/accuracy and partial-result policy, fallback, missing-derived status and partial/truncation state without disclosing unauthorized population sizes. Base indexed, contiguous searchable, durable, statistics, outstanding-work and fallback evidence is reported separately for each lexical/vector access path so different watermarks are not collapsed into one aggregate.

Acquire one coherent read view per query: base manifest, delta, ordinary revision-bound suppression overlays, current security-invalidation overlay, statistics, resolved configuration and `ReadSecurityContext`. VisibleRevision is the authoritative data snapshot; SearchableRevision is contiguous processed data coverage including volatile delta; DurableRevision is the recoverable index boundary; authorization state is current and not historical. Never checkpoint beyond durable revision. Base through r1000, delta r1001-r1005: update D2 at r1001 from HNSW to DiskANN, ordinarily delete D1 at r1002, add D4 at r1003. At data r1000 old D2 and D1 are visible unless currently security-invalidated; r1001 exposes new D2 only; r1002 excludes D1; r1003 includes D4. Use the same effective corpus statistics for base and delta within one security population. When flushing delta, atomically replace view (segments, remaining delta, ordinary deletions, stats, watermark); old readers pin old data views but always apply the current security overlay. Searchable delta is a small inverted index, not authoritative storage. Reconstruct from journal and retained graph versions.

Coverage policies: INDEX_ONLY permits missing pending documents/vectors but never obsolete or unauthorized results; it reports actual base/searchable/statistics revisions. SNAPSHOT_COMPLETE accounts for all existing eligible committed content and compatible statistics through the requested data revision by combining base, retained delta and bounded query-time catch-up or exhaustive fallback. It does not treat a graph entity with no published embedding as an omitted vector candidate; that condition is MISSING derived data and is reported separately. Coverage budgets bound pending revision span, documents, source bytes, vectors, exact-fallback population, retained memory and wait time. Exceeding a bound returns an explicit error unless the caller separately and explicitly permits partial results. WAIT_FOR_INDEX waits for a compatible view until its deadline and then errors. An old data snapshot needs compatible retained authoritative versions, postings/vectors, deletion overlays, statistics and catalog/analyzer versions or an allowed fallback; watermark alone does not establish historical coverage. Vector read views use the same shared infrastructure with ANN/Flat base and exact pending authoritative vector scan, no BM25 statistics. Initial retrieval rejects read-write transactions before applying these policies; pure graph overlay behavior and future private retrieval requirements are defined in section 23. Current access revocation and security invalidation override historical data visibility; ordinary deletion does not override snapshots before its revision.

Acceptance: search immediately after insert/update/ordinary delete/security erase; old/new term and ordinary historical deletion behavior; access revocation during a pinned or in-flight query; authorization-revision cursor rejection; base + durable delta + query-local catch-up ranking equals the exhaustive snapshot reference for one security population; pending revision/document/source-byte/vector/fallback/memory/wait limits fail explicitly; missing embeddings are distinguished from index lag; SNAPSHOT_COMPLETE never returns an INDEX_ONLY subset; flush/merge/restart preserve exact results; lag and timeout are explicit; expired older snapshots after compaction fail clearly; crash with volatile delta replay; no unauthorized content in results, evidence, diagnostics or statistics; mixed-security populations fail closed or use the approved exact authorized fallback.

## 31. Query operator and hybrid execution contracts

```go
type VectorQueryInput struct {
    // Exactly one branch is set; protobuf uses oneof.
    Text string
    InferenceProfileVersionID InferenceProfileVersionID
    Vector *Vector
}
type VectorSearchSpec struct {
    Query VectorQueryInput
    TypeID EmbeddingTypeID
    Metric DistanceMetric
    Population EmbeddingSelector
    Scope SearchScope
    Filter Predicate
    Limit uint32
    Freshness FreshnessPolicy
    Coverage IndexCoveragePolicy
    Accuracy AccuracyPolicy
}
type LexicalSearchSpec struct {
    Population LexicalSelector
    Scope SearchScope
    Expression LexicalExpression
    Filter Predicate
    Ranking RankingConfiguration
    Limit uint32
    Freshness FreshnessPolicy
    Coverage IndexCoveragePolicy
    Accuracy AccuracyPolicy
}
type CandidateSet interface {
    Count() (uint64, bool)
    Contains(id CandidateID) bool
    Iterator() CandidateIterator
}
type SearchResult struct {
    Entity EntityRef
    Score float64
    Rank uint32
    Evidence []RetrievalEvidence
}
type RetrievalEvidence struct {
    PathID RetrievalPathID
    Kind RetrievalKind
    Source SourceRef
    OriginalRank uint32
    RawScore float64
}
```

### 31.1 Accepted GQL retrieval extension

Retrieval-bearing GQL uses a MycelDB-specific `SEARCH` clause between `MATCH` and `WHERE`; it is not claimed as ISO GQL syntax. Direct lexical form:

```gql
MATCH (n:Note)
SEARCH n
  USING LEXICAL INDEX 'index-id' VERSION 'version-id'
  QUERY TEXT $query
  TOP $candidate_count
  AS hit
WHERE n.archived IS NULL
RETURN n, SCORE(hit) AS score, RANK(hit) AS rank
ORDER BY SCORE(hit) DESC
FETCH FIRST 20 ROWS ONLY
```

Vector text and no-provider caller-vector forms use `USING VECTOR INDEX ... QUERY TEXT $query` and `QUERY VECTOR $query_vector`. A reusable composed path uses `USING PROFILE 'profile-id' VERSION 'profile-version-id' PARAMETERS {query: $query, query_vector: $query_vector} AS hit`. Resource IDs and optional immutable version IDs are structural string literals rather than parameters. Omitting `VERSION` resolves and pins the active immutable version during planning. Query text, typed vectors, profile values and `TOP` are parameters; GQL parameters use a typed union that can carry ordinary scalar/structured values or a typed Float32 vector with embedding-type identity.

`SCORE(hit)`, `RANK(hit)` and authorization-safe `EVIDENCE(hit)` are defined only for the search alias. `TOP` bounds retrieval candidates while `FETCH FIRST` bounds final output. Without explicit `ORDER BY`, retrieval rank followed by stable result identity is the order. The initial direct form permits one lexical or vector path per statement; multi-path fusion uses a Search Profile. `TEXT_CONTAINS` remains a non-ranked substring predicate. Remove the transitional `SEMANTIC_SIMILAR` predicate and its textual fallback because it does not pin an index, definition or inference profile. `SEARCH` is legal only in read statements and inherits the read-write rejection in section 23.5. Explain reports the Mycel GQL retrieval-extension version and execution preconditions but performs no graph/index/vector/provider access.

### 31.2 Accepted plan-cache decision

Use a bounded daemon-local in-memory cache of side-effect-free plan templates; it is not replicated or persisted and never stores a transaction, snapshot, read view, provider result or credential. The key contains a normalized AST/structured-plan digest, GQL grammar and planner versions, parameter type signature including vector embedding-type identity and structural fingerprint, consistency domain and schema version, resolved stable field/analyzer/index/definition/profile/ranking/inference-profile versions, transaction access mode, security-population structural version and server feature/resource-policy version.

The key and cached value exclude parameter values, query text/vector bytes, principal IDs, current authorization tokens, data revisions, snapshots, provider outputs, local generation IDs and current readiness. Scalar literals that are not structural are auto-parameterized for caching; retrieval query inputs must be parameters. Active pointers resolve before lookup, so a changed active version produces another key. Planner/grammar changes invalidate all entries. Schema/catalog/profile/security-population/policy changes invalidate or naturally miss through versioned keys. Do not cache failed planning results initially.

On every hit, bind and validate current values, apply current authorization/revocation and policy, confirm resource lifecycle and type compatibility, acquire current readiness/read views and resolve the effective budget. A cache hit never proves access or readiness. Cursor plan hashes bind the fully resolved plan rather than the cache slot. Use retained-byte-aware LRU eviction with 4,096 entries and 64 MiB by default, hard ceilings of 65,536 entries and 512 MiB, and fifteen-minute idle expiry. Cache diagnostics expose aggregate hits/misses/evictions only and never query text or parameters.

### 31.3 Accepted query resource limits

The effective limit is the strictest server hard ceiling, admin policy, Search Profile, physical plan, transaction context and caller-lowered request limit. Zero never means unbounded. Initial defaults/hard ceilings are:

| Resource | Default | Hard ceiling |
| --- | ---: | ---: |
| GQL statement bytes | 256 KiB | 1 MiB |
| Script bytes / statements | 1 MiB / 100 | 4 MiB / 1,000 |
| Parameter count / total bytes | 1,000 / 8 MiB | 10,000 / 32 MiB |
| Individual query-text bytes | 64 KiB | 256 KiB |
| Retrieval paths / term expansions | 8 / 1,000 | 32 / 10,000 |
| Postings or index entries decoded | 1,000,000 | 10,000,000 |
| Candidates examined | 50,000 | 500,000 |
| Vectors scored | 100,000 | 500,000 |
| Graph start nodes | 1,000 | 10,000 |
| Nodes loaded or expanded | 50,000 | 500,000 |
| Edges loaded / adjacency calls | 50,000 / 10,000 | 1,000,000 / 100,000 |
| Intermediate / output rows | 50,000 / 10,000 | 500,000 / 100,000 |
| Retained execution memory | 128 MiB | 512 MiB |
| Traversal depth / parallel workers | 8 / 8 | 32 / 32 |
| Interactive execution deadline | 30 seconds | 120 seconds |

Coverage budgets from section 30 and provider budgets from section 4.3 remain independent and apply simultaneously. Charge actual work once to one execution-wide tracker across all branches and operators; page size is not a work budget. Exceeding a mandatory-path limit returns `RESOURCE_EXHAUSTED` with a stable resource-specific reason, or `DEADLINE_EXCEEDED` for time. Partial results require the explicit partial-result policy. A caller-supplied graph safety cap is explicit permission to truncate only that bounded graph expansion and must be reported as such; a server default being exhausted is not implicit partial-result permission. Cancellation stops new work promptly and releases retained memory and worker permits.

Candidate sets are typed by identity domain, data snapshot, principal, authorization revision and security-population identity; array/sorted array/hash/bitmap/stream representations are used as appropriate. Streaming membership may require materialization; do not promise constant-time Contains for all representations. ResolveQueryEmbedding, GraphScan, GraphTraverse, PropertyFilter, ResolveEmbeddings, VectorExactSearch, VectorANNSearch, VectorDeltaSearch, VectorRerank, CandidateIntersect/Union, EntityAggregate and TopK are vector/graph operators. ResolveQueryEmbedding accepts text or validates a caller vector, invokes only a pinned authorized compatible inference profile, honors provider budgets/deadlines and never persists the ephemeral query vector by default. Lexical TermScan, DictionaryScan, PostingIntersect/Union/Difference, PhraseMatch, ProximityMatch, CandidateFilter, LexicalScore, LexicalDeltaScan are lexical operators. Typed lexical expression tree TERM, AND, OR, NOT, PHRASE, FIELD, KEYWORD; prefix/proximity/fuzzy/wildcard later. NOT relative to eligible universe. Phrase positions respect field boundaries and analyzer token graph. Rule planner first; graph-first when graph scope is small, lexical-first when postings are selective, exact vector when the eligible population is small, ANN for large homogeneous security populations. Estimate cardinality, dimensions, locality, filter selectivity, lag, term DF, graph fanout, provider invocation/reuse cost and K. Exact search scores all eligible vectors; initial ANN traversal never crosses a security-population boundary and never returns ineligible entries. Postfilter adaptive expansion with budget; integrated filtered ANN and secure mixed-ACL traversal later. Adaptive Flat/ANN promotion/demotion uses hysteresis and benchmark-derived thresholds.

Lexical reference exhaustive BM25/BM25F, then DAAT/TAAT, MaxScore/WAND/Block-Max WAND. Safe bounds depend on active scorer/statistics and nonnegative contributions; do not skip ties that could win deterministic tie-break. Local top-K merge is exact only for disjoint document populations and the same scoring context; entity aggregation/dedup may need more candidates. Use a bounded worker pool. Execution budgets cover term expansion, postings decoded, graph visits, vectors scored, pending revision span, query-time documents/source bytes, exact-fallback population, retained memory, parallelism and deadline. Exact requests never silently approximate, and snapshot-complete requests never silently drop uncovered changes. Accuracy EXACT/APPROXIMATE/AUTO remains independent of freshness and coverage. EXPLAIN exposes selected operators, estimates and planned fallback; EXPLAIN ANALYZE reports actual counts, bytes, base/searchable/visible revisions, provider work, lag, time and fallback.

Hybrid plan: resolve scope -> independent lexical detailed and semantic summary/insight discovery -> project identities and union -> graph expansion -> detailed exact semantic and lexical refinement -> within-path dedup -> weighted RRF -> final top-K. Graph constraints mandatory; graph discovery optional; expansion not automatic score inheritance. Projection target configurable (entity, chunk, source passage); preserve source evidence and authorization. RRF=sum w/(k+rank), absent path contributes zero, k=60 starting point, rank starts at 1. Use maximum similarity within semantic path initially; correlated summary/insight/chunk evidence not independent. Define missing lexical match as absent path, not arbitrary rank. Exact refinement within restricted candidates does not imply global exactness. Truncated RRF exact only over supplied lists. Explicitly report achieved accuracy and coverage. Candidate budgets separate from final K.

Commonfolio: page generally cohesive, daily journal temporal and mixed. Intelligent summary prioritizes significance rather than frequency (business idea during hockey tournament). Start one summary vector per container, optional significant insight vectors with source-entry provenance, detailed vectors retained for exact refinement, detailed lexical indexing as alternate discovery. Do not require automatic clustering or a new Semantic Collection abstraction. Relationship hints are configurable, not hardcoded semantic weights. Evaluate against full detailed indexing before optimizing. MycelDB may invoke configured AI providers through generic inference profiles and automation, but it does not understand or hardcode Commonfolio journal/page semantics.

## 32. Agent acceptance and delivery gates

| Gate | Required evidence |
|---|---|
| Foundation | Repository audit, dependency map, single authoritative transaction-substrate ADR, family/commit-record crash matrix, snapshot-boundary recovery and deterministic Raft tests |
| Derived data | Selective and transitive invalidation, collection membership tests, publication races |
| Embeddings | Global catalog ownership, claim/deprecation ordering, orphan-claim reconciliation, retirement fencing, managed inference authorization/budgets/query embedding, bounded direct Raft vector batches, resumable BUILDING sets, set atomicity, source preconditions, vector snapshot durability and compaction |
| Index framework | Online rebuild, partition moves, replay/checkpoints, replica-local recovery |
| Lexical core | Native dictionaries/postings, analyzers, forward inventory, exact reference and codecs |
| Lexical consistency | Snapshot-complete base + durable delta + bounded query-local catch-up scores, explicit coverage-budget failures, missing-derived versus index-lag distinction, ordinary historical deletion, current authorization/security overlay, authorization-revision races, homogeneous-population statistics, merge/recovery equivalence and mixed-ACL fail-closed behavior |
| Query integration | Graph-first/vector-first/lexical-first plans, exact reference comparisons, base/searchable/visible revision evidence, bounded catch-up/fallback, SNAPSHOT_COMPLETE fail-closed behavior, pure-graph transaction overlays, explicit read-write retrieval rejection and budget errors |
| Hybrid | Common identity projection, RRF tests, provenance, rare-event retrieval evaluation |
| External API | Schema plan revision conflicts, inference profiles/credentials/grants/budgets, natural-language and typed-vector requests, provider failures, retries, streaming and redacted diagnostics |
| Console | Exact compatibility handshake, effective-capability gating, typed/opaque revisions and parameters, versioned resource editors, evidence/error rendering, reconnectable operations, write-only secret/vector handling and Playwright/live-daemon flows |
| Mycel Lab | Exact source/image/API/SDK/Console provenance, replacement contract scenarios, managed/external generation, disruption, backup/restore, migration/reset safety and retained redacted artifacts |
| Performance | Reproducible datasets, hardware/config/seed, p50/p95/p99, recall and storage reports |

For each gate, the implementation plan must name the actual repository paths, migration steps, test commands and acceptance criteria. Establish a baseline before refactoring. Keep exact references permanently. No performance claims without measurements. Gates 1 through 13 are accepted. Final transaction-envelope, protobuf field numbering/file decomposition, lexical byte encodings, benchmark-derived adaptive thresholds and scoring weights remain implementation details within the accepted architecture. Resolve them explicitly before dependent implementation, not through silent assumptions.
