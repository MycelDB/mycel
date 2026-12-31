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

- Nine graph/query RPCs (`GetNode`, `ListNodes`, `GetEdge`, `ListEdges`, `ListChildren`, `GetParent`, `ExecuteQuery`, `ExecuteGQL`, and `ExecuteGQLScript`) are exercised through public handlers on a three-node cluster. The test deliberately uses a System leader as ingress and a different space-partition leader, checks committed results and strong read metadata, and confirms the requests route to the partition leader.
- The public inference gRPC ingress test exercises the unary catalog, profile, budget, credential, authorization, and attempt read adapters while ingress is a System follower. The watch test checks cancellation and that its polling read uses the follower-routing bridge. These use a forwarding test double; together with the lower-level System-leader selection and target-reauthorization tests they are still **partial**, not full end-to-end proof for every RPC or transition.
- All three embedding-type reads have public follower-ingress tests. Get/list exercise registered gRPC handlers and the backend forwarding client against a System-leader test endpoint; usage-claim listing additionally has target-reauthorization coverage. These remain partial because the matrix does not yet use the full target daemon/service path.
- All five embedding-definition reads have registered public gRPC ingress tests that run through `SchemaManager` and a domain-transaction-authority test double, which verifies the linearizable barrier/read calls and authenticated context on a distinct simulated partition leader. This closes the inventory gaps, but remains partial until exercised against the real graph backend and Raft forwarding path.
- `ExecuteBoundedQuery` is tested to fail closed. This does not qualify streaming behavior or every graph forwarding failure mode.

## Remaining acceptance work

There are no remaining inventory gaps, but all 46 covered reads are still partial. Replace partial evidence with a stable public-ingress matrix that includes every eligible ingress node and separate System/space-partition leaders. Repeat after leadership changes. Verify fresh committed/read-index behavior, target reauthorization, deadlines and cancellation, and fail-closed errors when forwarding or quorum is unavailable. Characterize `WatchInferenceAttempts` across leader changes rather than inferring stream behavior from unary forwarding. Keep unsupported APIs as explicitly tested fail-closed exceptions unless their Raft contract is intentionally changed.
