# Leader-aware routing coverage inventory

This inventory defines the public RPC surface relevant to [issue #465](https://github.com/MycelDB/mycel/issues/465): transaction-scoped graph reads and inference-control-plane reads whose authoritative state is owned by a Raft group. It is a coverage contract for tests, not a claim that routing is already universal.

## Source of truth

`internal/daemon/api/leader_routing_coverage_test.go` is the executable inventory. The test reads registered protobuf service descriptors for the public `mycel.client.v1`, `mycel.admin.v1`, and `mycel.common.v1` APIs.

- Every public service has an explicit policy: it is either part of this graph/inference read inventory, or is explicitly excluded with a reason.
- The complete method set is pinned for every public client, admin, and common-auth service. Any public service or RPC addition, removal, or rename fails the inventory test until reviewed.
- Every candidate read RPC has an evidence row, including gaps. Other methods in target services are explicitly out of this read contract, such as writes and planner-only methods.
- Methods in excluded services inherit the service's stated exclusion. This issue does not claim universal routing for those other API families.
- A method-level exclusion is used where a `Get`/`List` name alone does not establish a Raft read contract.

When a protobuf service or method changes, update the classification and evidence in the test in the same change. Add a route-test reference only when the test actually exercises that public RPC. A lower-level helper test is not proof of public-ingress coverage.

## Scope decisions

The inventory includes `AdminEmbeddingTypeService` reads because embedding types and usage claims are authoritative System-Raft catalog state. It includes `AdminEmbeddingDefinitionService` reads because definitions and versions are owned by the relevant space partition and feed managed embedding work.

The following legacy `AdminInferenceCatalogService` methods are explicitly excluded from #465's Raft read scope: `ListInferencePackages`, `ListModelEndpoints`, `ListModels`, `ListVectorStores`, and `ListModelEndpointCapabilities`. They read semantic/provider catalog metadata, not the replicated inference control plane, and have a separate consistency/routing contract. Their `List` prefix is not evidence that they share System-Raft routing semantics.

`ExecuteBoundedQuery` remains an explicit `unsupported-in-raft` exception. Raft mode rejects it before graph access rather than forwarding or falling back to a follower-local read.

## Coverage status

- `partial`: method-specific public follower-ingress evidence exists, but the complete routing/leadership/authentication/failure matrix is not established.
- `gap`: no public follower-ingress evidence is mapped yet.
- `unsupported-in-raft`: the public API is explicitly rejected in Raft mode and a test checks that it does not fall back to a local read.

The current inventory accounts for **379 RPCs across 39 public services** and identifies **47 candidate read RPCs**: **46 partial**, **0 gaps**, and **1 unsupported-in-Raft**.

- Nine graph/query RPCs (`GetNode`, `ListNodes`, `GetEdge`, `ListEdges`, `ListChildren`, `GetParent`, `ExecuteQuery`, `ExecuteGQL`, and `ExecuteGQLScript`) run through public handlers on a three-node cluster from every eligible ingress before and after stopping the partition leader. The assertions check committed results, strong read metadata naming the current partition leader, and successful non-home forwarding. This remains partial because it is one focused fixture and does not establish the broader authorization, cancellation, and quorum matrix for every graph path.
- The public inference gRPC ingress test exercises the unary catalog, profile, budget, credential, authorization, and attempt read adapters while ingress is a System follower. A separate profile-read matrix covers each eligible follower before and after a System-leader change. `WatchInferenceAttempts` is separately tested to re-route its next poll after a System-leader change and to cancel cleanly. These still use forwarding test doubles and remain **partial**, not full production-path proof for every RPC.
- All three embedding-type reads have public follower-ingress tests. Get/list exercise registered gRPC handlers and the backend forwarding client against a System-leader test endpoint; usage-claim listing additionally has target-reauthorization coverage. These remain partial because the matrix does not yet use the full target daemon/service path.
- All five embedding-definition reads have public gRPC ingress tests through `SchemaManager` and the real graph module, with a three-node Raft partition and internal backend forwarding. They run from all eligible ingress nodes before and after a partition-leader change and check deadlines, backend unavailability, quorum failure, and denial before backend access. They remain partial because the complete authorization/leadership matrix and production topology are not qualified.
- `ExecuteBoundedQuery` is tested to fail closed. This does not qualify streaming behavior or every graph forwarding failure mode.

## Remaining acceptance work

There are no remaining inventory gaps, but all 46 covered reads are still partial. Replace partial evidence with a stable public-ingress matrix that includes every eligible ingress node and separate System/space-partition leaders. Repeat after leadership changes. Verify fresh committed/read-index behavior, target reauthorization, deadlines and cancellation, and fail-closed errors when forwarding or quorum is unavailable. Characterize `WatchInferenceAttempts` across leader changes rather than inferring stream behavior from unary forwarding. Keep unsupported APIs as explicitly tested fail-closed exceptions unless their Raft contract is intentionally changed.
