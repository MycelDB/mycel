# Lexical retrieval operations

Phase 12 removed the legacy direct-search client service and CLI command.
Lexical retrieval is now owned by the shared retrieval stack.

## Supported entry points

- `RetrievalService` direct lexical or composed retrieval;
- Search Profiles for durable lexical/vector/graph composition;
- GQL `SEARCH` through `QueryService` or `mycel query`;
- Console retrieval and Search Profile features.

Use a supported Go or Rust SDK for typed `RetrievalService` requests. SDKs must
copy daemon continuation, revision and structured-error evidence; they must not
synthesize those values.

## Freshness and maintenance

Lexical serving remains asynchronous derived state. Treat the daemon’s revision,
read-view and access-path evidence as authoritative. Do not infer freshness from
filesystem contents.

Use `AdminRetrievalMaintenanceService` to:

1. inspect the domain and requested action;
2. validate the exact maintenance scope;
3. start a rebuild or compaction operation;
4. watch or poll the durable operation to a terminal state;
5. retry only when the daemon marks the operation retryable.

Use `AdminRetrievalStorageService` for read-only storage inventory and guarded
planning. Only qualified derived lexical rebuilds have a mutation owner.
Ambiguous archive and authoritative reset remain unsupported.

## Fail-closed expectations

- unavailable or corrupt lexical state must not silently serve partial results;
- stale continuation, read-view or security evidence must be rejected;
- graph commits and deterministic Raft apply must not invoke maintenance work;
- direct filesystem repair is unsupported;
- unknown storage is inspected and reported, never silently reclassified or
  deleted.

## Troubleshooting

1. Inspect the structured retrieval error reason and evidence.
2. Inspect retrieval maintenance state for the exact space/domain.
3. Confirm the searchable revision and projection lag.
4. Start a qualified lexical rebuild only through
   `AdminRetrievalMaintenanceService`.
5. If storage is ambiguous, stop and use retrieval-storage inspection; do not
   move or delete files manually.

## Related docs

- [Query CLI](../cli/query.md)
- [Inference catalog CLI](../cli/inference.md)
- [Phase 12 removal plan](../../implementation/unreleased/semantic-refactoring/phase-12-obsolete-semantic-surface-removal-implementation-plan.md)
- [Phase 11 exit review](../../implementation/unreleased/semantic-refactoring/phase-11-exit-review.md)
