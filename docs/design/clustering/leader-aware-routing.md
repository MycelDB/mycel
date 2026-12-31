# Leader-aware routing coverage inventory

This inventory defines the public RPC surface relevant to [issue #465](https://github.com/MycelDB/mycel/issues/465): transaction-scoped graph reads and inference control-plane reads that require the owning Raft leader. It is a coverage contract for tests, not a claim that routing is already universal.

## Source of truth

`internal/daemon/api/leader_routing_coverage_test.go` is the executable inventory. The test reads registered protobuf service descriptors for the public `mycel.client.v1`, `mycel.admin.v1`, and `mycel.common.v1` APIs.

- Every public service must have an explicit policy: either it is part of the graph/inference read inventory, or the service is explicitly excluded with a reason.
- The complete method set is pinned for every public client, admin, and common-auth service. Any public service or RPC addition, removal, or rename fails the inventory test until reviewed.
- Every candidate read RPC has an evidence row, including gaps. Other methods in those target services are explicitly outside this read contract (for example, writes or planner-only methods).
- Methods in an excluded service inherit that service's stated exclusion. This issue does not claim universal routing for those other API families.

When a protobuf service or method changes, update the classification and evidence in the test in the same change. Add a route test reference only when a test actually exercises that public RPC; a shared helper test is not proof of public-ingress coverage.

## Coverage status

- `partial`: an existing test exercises a representative path, but the complete ingress/leader-change matrix is not established.
- `gap`: no method-specific public follower-ingress test is mapped yet.
- `unsupported-in-raft`: the API is explicitly rejected in Raft mode and a test checks that it does not fall back to a local read.

At this revision, the inventory has 44 candidate RPCs. Partial evidence includes `GraphService.GetNode` and `QueryService.ExecuteQuery` through `TestPhaseFQueryThroughNonHomeIngressRoutesToLeaderStrongRead`. `AdminInferenceProfileService.GetInferenceProfile` has representative lower-level follower-forwarding and target-reauthorization evidence, but no public gRPC ingress matrix yet. `ExecuteBoundedQuery` is explicitly unsupported in Raft and tested to fail closed. The remaining candidates are marked as gaps; none is labeled fully covered.

## Remaining acceptance work

The inventory makes the missing work visible; it does not by itself prove #465. Complete the per-RPC tests across follower ingress nodes, use distinct System and space-partition leaders, and repeat after leadership changes. Verify committed/read-index behavior, target reauthorization, deadline and cancellation propagation, and fail-closed errors when forwarding or quorum is unavailable. Keep streaming inference-attempt behavior explicitly characterized rather than assuming unary forwarding covers it.
