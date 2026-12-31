package api

import (
	"fmt"
	"sort"
	"strings"
	"testing"

	_ "github.com/myceldb/mycel/internal/gen/mycel/admin/v1"
	_ "github.com/myceldb/mycel/internal/gen/mycel/client/v1"
	_ "github.com/myceldb/mycel/internal/gen/mycel/common/v1"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
)

const (
	leaderRoutingStatusGap         = "gap"
	leaderRoutingStatusPartial     = "partial"
	leaderRoutingStatusUnsupported = "unsupported-in-raft"
)

type leaderRoutingEvidence struct {
	status        string
	tests         string
	gapReason     string
	routeOverride string
}

// targetLeaderRoutingServices pins the complete descriptor method set for each
// service in the #465 graph/inference read surface. Adding or removing an RPC
// here requires an explicit inventory review.
var targetLeaderRoutingServices = map[string]string{
	"mycel.client.v1.GraphService": `
		GetNode ListNodes CreateNode CreateBlobNode UpdateNode UpsertNode DeleteNode
		GetEdge ListEdges CreateEdge UpdateEdge DeleteEdge ListChildren GetParent
		MoveSubtree ReorderChildren ApplyGraphOperations
	`,
	"mycel.client.v1.QueryService": `
		ExecuteQuery ExecuteGQL ExplainQuery ExplainGQL ExecuteGQLScript
		GetQueryCapabilities ExecuteBoundedQuery ExplainBoundedQuery
	`,
	"mycel.admin.v1.AdminInferenceAttemptService": `GetInferenceAttempt ListInferenceAttempts WatchInferenceAttempts`,
	"mycel.admin.v1.AdminInferenceAuthorizationService": `
		CreateInferenceCredentialGrant GetInferenceCredentialGrant ListInferenceCredentialGrants
		RevokeInferenceCredentialGrant CreateInferenceAuthorizationPolicy
		GetInferenceAuthorizationPolicy ListInferenceAuthorizationPolicies
		ExpireInferenceAuthorizationPolicy
	`,
	"mycel.admin.v1.AdminInferenceBudgetService": `
		CreateInferenceBudgetPolicy GetInferenceBudgetPolicy ListInferenceBudgetPolicies
		CreateInferenceBudgetPolicyVersion GetInferenceBudgetPolicyVersion
		ListInferenceBudgetPolicyVersions ActivateInferenceBudgetPolicyVersion GetInferenceBudgetUsage
	`,
	"mycel.admin.v1.AdminInferenceCatalogService": `
		CreateInferenceEndpoint GetInferenceEndpoint ListInferenceEndpoints
		CreateInferenceModel GetInferenceModel ListInferenceModels
		CreateInferenceCapability GetInferenceCapability ListInferenceCapabilities
		CreateInferencePriceDefinition GetInferencePriceDefinition ListInferencePriceDefinitions
		CreateInferenceCatalogVersion GetInferenceCatalogVersion ListInferenceCatalogVersions
		ActivateInferenceCatalogVersion RetireInferenceCatalogVersion ApplyInferencePackage
		ListInferencePackages ListModelEndpoints ListModels ListVectorStores
		ListModelEndpointCapabilities SetModelEndpointEnabled SetVectorStoreEnabled
		SetModelEndpointCapabilityEnabled DeleteModelEndpoint DeleteModel DeleteVectorStore
		DeleteModelEndpointCapability
	`,
	"mycel.admin.v1.AdminInferenceCredentialService": `
		CreateInferenceCredential GetInferenceCredentialMetadata ListInferenceCredentials
		RotateInferenceCredential SetInferenceCredentialStatus DeleteInferenceCredential
	`,
	"mycel.admin.v1.AdminInferenceProfileService": `
		CreateInferenceProfile GetInferenceProfile ListInferenceProfiles
		CreateInferenceProfileVersion GetInferenceProfileVersion ListInferenceProfileVersions
		ActivateInferenceProfileVersion DeprecateInferenceProfileVersion
		ReactivateInferenceProfileVersion RetireInferenceProfileVersion DeleteInferenceProfile
		ListInferenceProfileUsage
	`,
}

// Services outside #465's GraphService/QueryService and inference control-plane
// scope are explicitly excluded. Their methods are still enumerated below so
// the inventory test accounts for the complete public client/admin/auth surface.
type leaderRoutingServiceContract struct {
	owner         string
	route         string
	nonReadReason string
}

var leaderRoutingServiceContracts = map[string]leaderRoutingServiceContract{
	"mycel.client.v1.GraphService": {
		owner:         "space partition",
		route:         "forward committed reads to the current partition leader and preserve the graph read barrier; never use a follower-local fallback",
		nonReadReason: "mutating graph operations are outside issue #465's read-routing contract",
	},
	"mycel.client.v1.QueryService": {
		owner:         "space partition",
		route:         "route transaction-scoped execution to the current partition leader and preserve committed-read consistency; never use a follower-local fallback",
		nonReadReason: "planner and capability methods do not execute committed graph reads",
	},
	"mycel.admin.v1.AdminInferenceAttemptService": {
		owner:         "System Raft group",
		route:         "forward authenticated inference-state reads to the System leader, reauthorize at the target, and do not serve a follower-local replica",
		nonReadReason: "this service has no non-read RPCs in the current descriptor",
	},
	"mycel.admin.v1.AdminInferenceAuthorizationService": {
		owner:         "System Raft group",
		route:         "forward authenticated inference-state reads to the System leader, reauthorize at the target, and do not serve a follower-local replica",
		nonReadReason: "authorization mutations are outside issue #465's read-routing contract",
	},
	"mycel.admin.v1.AdminInferenceBudgetService": {
		owner:         "System Raft group",
		route:         "forward authenticated inference-state reads to the System leader, reauthorize at the target, and do not serve a follower-local replica",
		nonReadReason: "budget policy mutations are outside issue #465's read-routing contract",
	},
	"mycel.admin.v1.AdminInferenceCatalogService": {
		owner:         "System Raft group",
		route:         "forward authenticated inference-state reads to the System leader, reauthorize at the target, and do not serve a follower-local replica",
		nonReadReason: "catalog mutations are outside issue #465's read-routing contract",
	},
	"mycel.admin.v1.AdminInferenceCredentialService": {
		owner:         "System Raft group",
		route:         "forward authenticated inference-state reads to the System leader, reauthorize at the target, and do not serve a follower-local replica",
		nonReadReason: "credential mutations are outside issue #465's read-routing contract",
	},
	"mycel.admin.v1.AdminInferenceProfileService": {
		owner:         "System Raft group",
		route:         "forward authenticated inference-state reads to the System leader, reauthorize at the target, and do not serve a follower-local replica",
		nonReadReason: "profile mutations are outside issue #465's read-routing contract",
	},
}

var excludedLeaderRoutingServices = map[string]string{
	"mycel.common.v1.AuthService":                     "authentication operations are outside graph and inference read routing",
	"mycel.client.v1.AutomationService":               "automation operations have a separate routing contract",
	"mycel.client.v1.BlobService":                     "blob operations have a separate transaction-home routing contract",
	"mycel.client.v1.DerivedDataService":              "derived-data publication and work APIs are outside #465 read scope",
	"mycel.client.v1.DomainService":                   "domain catalog operations are outside #465 graph-read scope",
	"mycel.client.v1.EmbeddingService":                "embedding-set operations have a separate ownership contract",
	"mycel.client.v1.GraphChangeService":              "change streams have a separate subscription and routing contract",
	"mycel.client.v1.ImportExportService":             "import/export operations have a separate ownership contract",
	"mycel.client.v1.MetadataCatalogService":          "metadata catalog operations are outside #465 read scope",
	"mycel.client.v1.RetrievalService":                "retrieval/index serving has a separate routing contract",
	"mycel.client.v1.SchemaService":                   "schema operations are outside #465 graph-read scope",
	"mycel.client.v1.SessionService":                  "session ownership routing is a supporting but separate contract",
	"mycel.client.v1.SpaceService":                    "space catalog operations are outside #465 graph-read scope",
	"mycel.client.v1.TransactionService":              "transaction ownership routing is a supporting but separate contract",
	"mycel.admin.v1.AdminActivityService":             "activity audit operations are outside #465 read scope",
	"mycel.admin.v1.AdminAnalyzerService":             "analyzer control-plane operations are outside inference routing scope",
	"mycel.admin.v1.AdminAutomationService":           "automation control-plane operations have a separate routing contract",
	"mycel.admin.v1.AdminBackupService":               "backup operations have a separate ownership contract",
	"mycel.admin.v1.AdminClusterService":              "cluster diagnostics and operations are not graph/inference data reads",
	"mycel.admin.v1.AdminDomainService":               "domain catalog operations are outside #465 graph-read scope",
	"mycel.admin.v1.AdminEmbeddingDefinitionService":  "embedding-definition operations are outside inference control-plane read scope",
	"mycel.admin.v1.AdminEmbeddingTypeService":        "embedding-type operations are outside inference control-plane read scope",
	"mycel.admin.v1.AdminIndexService":                "index control-plane operations have a separate routing contract",
	"mycel.admin.v1.AdminPrincipalService":            "principal and session operations are outside #465 read scope",
	"mycel.admin.v1.AdminRetrievalMaintenanceService": "maintenance LRO operations have a separate node-local/leader-routing contract",
	"mycel.admin.v1.AdminRetrievalStorageService":     "retrieval storage operations have a separate routing contract",
	"mycel.admin.v1.AdminSchemaService":               "schema operations are outside #465 graph-read scope",
	"mycel.admin.v1.AdminSearchProfileService":        "search-profile control-plane operations are outside inference routing scope",
	"mycel.admin.v1.AdminSpaceService":                "space catalog operations are outside #465 graph-read scope",
	"mycel.admin.v1.AdminUsageAccountingService":      "usage accounting reads have a separate ownership contract",
	"mycel.admin.v1.AdminUsageAdmissionService":       "usage admission mutations are outside #465 read scope",
}

// excludedLeaderRoutingServiceMethods pins the complete descriptor method set
// for every out-of-scope service. A public RPC addition or rename in any API
// package now requires an explicit inventory update rather than silently
// inheriting an old exclusion.
var excludedLeaderRoutingServiceMethods = map[string]string{
	"mycel.common.v1.AuthService": `GetMyAccess GetServerCompatibility ListAuthSessions Login Logout Refresh RevokeAuthSession RevokeOtherAuthSessions WhoAmI`,
	"mycel.client.v1.AutomationService": `
		CancelAutomationInvocation CancelGraphAutomationReconciliation CreateAutomation CreateGraphAutomationBinding
		CreateGraphProcedure DeleteAutomation DeleteGraphAutomationBinding DeleteGraphProcedure
		DisableAutomation DisableGraphAutomationBinding DisableGraphProcedure
		EnableAutomation EnableGraphAutomationBinding EnableGraphProcedure GetAutomation GetAutomationRun
		GetGraphAutomationBinding GetGraphAutomationReconciliation GetGraphProcedure GetProcedureInferenceAttempt
		ListAutomationInvocations ListAutomations ListGraphAutomationBindings ListGraphProcedures
		ListProcedureInferenceAttemptChanges ListProcedureInferenceAttempts RetryAutomationInvocation
		StartGraphAutomationReconciliation UpdateAutomation UpdateGraphAutomationBinding UpdateGraphProcedure
		ValidateAutomation ValidateGraphAutomationBinding ValidateGraphProcedure
	`,
	"mycel.client.v1.BlobService":            `DeleteBlob DownloadBlob GetBlob UploadBlob`,
	"mycel.client.v1.DerivedDataService":     `GetDerivedSourceSnapshot ListDerivedDataWork PublishDerivedData SubscribeDerivedDataInvalidations`,
	"mycel.client.v1.DomainService":          `CreateDomain DeleteDomain GetDomain ListDomains UpdateDomain`,
	"mycel.client.v1.EmbeddingService":       `AbortEmbeddingSet CreateEmbeddingSet DeleteEmbeddingSet ExportEmbeddingSet FinalizeEmbeddingSet GetEmbeddingSet ListEmbeddingSets PublishEmbeddingSet PutEmbeddingBatch ReplaceEmbedding`,
	"mycel.client.v1.GraphChangeService":     `WatchGraphChanges`,
	"mycel.client.v1.ImportExportService":    `CreateSpaceExport DeleteSpaceExport DownloadSpaceExport ExportDomain GetSpaceExport ImportDomain ListSpaceExports`,
	"mycel.client.v1.MetadataCatalogService": `ListPropertyNames ListTags`,
	"mycel.client.v1.RetrievalService":       `ExecuteRetrieval ExecuteSearchProfile ExplainRetrieval ExplainSearchProfile`,
	"mycel.client.v1.SchemaService":          `DeleteDomainSchema GetDomainSchema PutDomainSchema ValidateGraph ValidateSchema`,
	"mycel.client.v1.SessionService":         `CloseSession GetSession HeartbeatSession OpenSession`,
	"mycel.client.v1.SpaceService":           `GetSpace ListSpaces`,
	"mycel.client.v1.TransactionService":     `BeginTransaction CloseTransaction CommitTransaction GetCommitOutcome GetTransaction RollbackTransaction`,
	"mycel.admin.v1.AdminActivityService":    `AppendActivityEvent GetActivityEvent ListActivityEvents`,
	"mycel.admin.v1.AdminAnalyzerService":    `ActivateAnalyzerVersion CreateAnalyzer CreateAnalyzerVersion DeleteAnalyzer DeprecateAnalyzerVersion GetAnalyzer GetAnalyzerVersion ListAnalyzerUsage ListAnalyzerVersions ListAnalyzers ReactivateAnalyzerVersion RetireAnalyzerVersion`,
	"mycel.admin.v1.AdminAutomationService": `
		CancelAutomationInvocation CreateAutomation CreateGraphAutomationBinding CreateGraphProcedure DeleteAutomation
		DeleteGraphAutomationBinding DeleteGraphProcedure DisableAutomation DisableGraphAutomationBinding
		DisableGraphProcedure EnableAutomation EnableGraphAutomationBinding EnableGraphProcedure GetAutomation
		GetAutomationRun GetGraphAutomationBinding GetGraphProcedure GetProcedureInferenceAttempt
		ListAutomationInvocations ListAutomations ListGraphAutomationBindings ListGraphProcedures
		ListProcedureInferenceAttemptChanges ListProcedureInferenceAttempts RetryAutomationInvocation
		UpdateAutomation UpdateGraphAutomationBinding UpdateGraphProcedure ValidateAutomation
		ValidateGraphAutomationBinding ValidateGraphProcedure
	`,
	"mycel.admin.v1.AdminBackupService": `
		ApplyRepositoryRetention CancelBackupOperation CancelRestoreOperation CreateBackupRepository DeleteBackupRepository
		DeleteBackupSet GetBackupObservability GetBackupOperation GetBackupPolicy GetBackupRepository GetBackupSet
		GetRestoreOperation ListBackupOperations ListBackupRepositories ListBackupSets ListRestoreOperations
		PlanRepositoryRetention PlanRestore StartBackup StartRestore UpdateBackupPolicy UpdateBackupRepository
		ValidateBackupRepository ValidateBackupSet
	`,
	"mycel.admin.v1.AdminClusterService": `
		CreateGraphCheckpoint CreateRaftSnapshot GetClusterHealth GetClusterRuntimeStatus GetClusterStatus
		GetGraphCheckpointStatus GetGraphConsistencyReport GetLocalGraphConsistency GetLocalGraphForensicExport
		ListClusterMembers ListRaftGroups LookupSpaceRoute
	`,
	"mycel.admin.v1.AdminDomainService":              `GetDomain ListDomains`,
	"mycel.admin.v1.AdminEmbeddingDefinitionService": `ActivateEmbeddingDefinitionVersion CreateEmbeddingDefinition CreateEmbeddingDefinitionVersion DeleteEmbeddingDefinition DeprecateEmbeddingDefinitionVersion GetEmbeddingDefinition GetEmbeddingDefinitionVersion ListEmbeddingDefinitionUsage ListEmbeddingDefinitionVersions ListEmbeddingDefinitions ReactivateEmbeddingDefinitionVersion RetireEmbeddingDefinitionVersion`,
	"mycel.admin.v1.AdminEmbeddingTypeService":       `CreateEmbeddingType DeleteEmbeddingType DeprecateEmbeddingType GetEmbeddingType ListEmbeddingTypeUsageClaims ListEmbeddingTypes ReactivateEmbeddingType ReconcileEmbeddingTypeUsageClaims RetireEmbeddingType UpdateEmbeddingTypeMetadata`,
	"mycel.admin.v1.AdminIndexService":               `ActivateIndexVersion CreateIndex CreateIndexVersion DeleteIndex DeprecateIndexVersion GetIndex GetIndexGeneration GetIndexVersion ListIndexGenerations ListIndexUsage ListIndexVersions ListIndexes ReactivateIndexVersion RetireIndexVersion`,
	"mycel.admin.v1.AdminPrincipalService": `
		CreatePrincipal CreatePrincipalSession DeletePrincipal DisablePrincipal EnablePrincipal FindPrincipal GetPrincipal
		GrantPrincipalCapability GrantPrincipalRole ListPrincipalCapabilities ListPrincipalRoles ListPrincipalSessions
		ListPrincipals RevokePrincipalCapability RevokePrincipalRole RevokePrincipalSession RevokePrincipalSessions
		SetPrincipalCapabilitiesForScope SetPrincipalPassword SetPrincipalRolesForScope UpdatePrincipal
	`,
	"mycel.admin.v1.AdminRetrievalMaintenanceService": `
		CancelRetrievalMaintenanceOperation GetRetrievalMaintenanceOperation InspectRetrievalMaintenance
		ListRetrievalMaintenanceOperations RetryRetrievalMaintenanceOperation StartEmbeddingBackfill
		StartManagedEmbeddingGeneration StartRetrievalCompaction StartRetrievalRebuild StartRetrievalReconciliation
		ValidateRetrievalMaintenance WatchRetrievalMaintenanceOperation
	`,
	"mycel.admin.v1.AdminRetrievalStorageService": `ApplyRetrievalStorageAction CancelRetrievalStorageOperation GetRetrievalStorageOperation InspectRetrievalStorage ListRetrievalStorageOperations PlanRetrievalStorageAction WatchRetrievalStorageOperation`,
	"mycel.admin.v1.AdminSchemaService":           `ApplySchema DeleteDomainSchema GetDomainSchema PlanSchema ValidateSchema`,
	"mycel.admin.v1.AdminSearchProfileService":    `ActivateSearchProfileVersion CreateSearchProfile CreateSearchProfileVersion DeleteSearchProfile DeprecateSearchProfileVersion GetSearchProfile GetSearchProfileVersion ListSearchProfileUsage ListSearchProfileVersions ListSearchProfiles ReactivateSearchProfileVersion RetireSearchProfileVersion ValidateSearchProfileVersion`,
	"mycel.admin.v1.AdminSpaceService":            `CreateSpace DeleteSpace GetSpace ListSpaces`,
	"mycel.admin.v1.AdminUsageAccountingService":  `BatchGetUsage GetUsage GetUsageAccountingHealth ListUsage`,
	"mycel.admin.v1.AdminUsageAdmissionService":   `DeleteUsageLimit GetUsageLimit ListUsageLimits UpsertUsageLimit`,
}

// leaderRoutingReadMethods lists every candidate RPC in the target services.
// Each one must have an explicit evidence row, even when that row records a gap.
var leaderRoutingReadMethods = map[string]leaderRoutingEvidence{
	"/mycel.client.v1.GraphService/GetNode": {
		status: leaderRoutingStatusPartial,
		tests:  "TestPhaseFQueryThroughNonHomeIngressRoutesToLeaderStrongRead",
	},
	"/mycel.client.v1.GraphService/ListNodes": {
		status:    leaderRoutingStatusGap,
		gapReason: "no method-specific public follower-ingress strong-read test is mapped",
	},
	"/mycel.client.v1.GraphService/GetEdge": {
		status:    leaderRoutingStatusGap,
		gapReason: "no method-specific public follower-ingress strong-read test is mapped",
	},
	"/mycel.client.v1.GraphService/ListEdges": {
		status:    leaderRoutingStatusGap,
		gapReason: "no method-specific public follower-ingress strong-read test is mapped",
	},
	"/mycel.client.v1.GraphService/ListChildren": {
		status:    leaderRoutingStatusGap,
		gapReason: "no method-specific public follower-ingress strong-read test is mapped",
	},
	"/mycel.client.v1.GraphService/GetParent": {
		status:    leaderRoutingStatusGap,
		gapReason: "no method-specific public follower-ingress strong-read test is mapped",
	},
	"/mycel.client.v1.QueryService/ExecuteQuery": {
		status: leaderRoutingStatusPartial,
		tests:  "TestPhaseFQueryThroughNonHomeIngressRoutesToLeaderStrongRead",
	},
	"/mycel.client.v1.QueryService/ExecuteGQL": {
		status:    leaderRoutingStatusGap,
		gapReason: "no method-specific public follower-ingress query-routing test is mapped",
	},
	"/mycel.client.v1.QueryService/ExecuteGQLScript": {
		status:    leaderRoutingStatusGap,
		gapReason: "no method-specific public follower-ingress query-routing test is mapped",
	},
	"/mycel.client.v1.QueryService/ExecuteBoundedQuery": {
		status:        leaderRoutingStatusUnsupported,
		tests:         "TestPhaseFQueryThroughNonHomeIngressRoutesToLeaderStrongRead",
		gapReason:     "Raft mode rejects this unsupported query contract rather than serving a local read",
		routeOverride: "return Unimplemented before graph access; do not forward or fall back to a follower-local read",
	},
	"/mycel.admin.v1.AdminInferenceAttemptService/GetInferenceAttempt": {
		status:    leaderRoutingStatusGap,
		gapReason: "no public API follower-ingress test is mapped for this control-plane read",
	},
	"/mycel.admin.v1.AdminInferenceAttemptService/ListInferenceAttempts": {
		status:    leaderRoutingStatusGap,
		gapReason: "no public API follower-ingress test is mapped for this control-plane read",
	},
	"/mycel.admin.v1.AdminInferenceAttemptService/WatchInferenceAttempts": {
		status:    leaderRoutingStatusGap,
		gapReason: "stream routing and leader-change behavior remain uncharacterized",
	},
	"/mycel.admin.v1.AdminInferenceAuthorizationService/GetInferenceCredentialGrant": {
		status:    leaderRoutingStatusGap,
		gapReason: "no public API follower-ingress test is mapped for this control-plane read",
	},
	"/mycel.admin.v1.AdminInferenceAuthorizationService/ListInferenceCredentialGrants": {
		status:    leaderRoutingStatusGap,
		gapReason: "no public API follower-ingress test is mapped for this control-plane read",
	},
	"/mycel.admin.v1.AdminInferenceAuthorizationService/GetInferenceAuthorizationPolicy": {
		status:    leaderRoutingStatusGap,
		gapReason: "no public API follower-ingress test is mapped for this control-plane read",
	},
	"/mycel.admin.v1.AdminInferenceAuthorizationService/ListInferenceAuthorizationPolicies": {
		status:    leaderRoutingStatusGap,
		gapReason: "no public API follower-ingress test is mapped for this control-plane read",
	},
	"/mycel.admin.v1.AdminInferenceBudgetService/GetInferenceBudgetPolicy": {
		status:    leaderRoutingStatusGap,
		gapReason: "no public API follower-ingress test is mapped for this control-plane read",
	},
	"/mycel.admin.v1.AdminInferenceBudgetService/ListInferenceBudgetPolicies": {
		status:    leaderRoutingStatusGap,
		gapReason: "no public API follower-ingress test is mapped for this control-plane read",
	},
	"/mycel.admin.v1.AdminInferenceBudgetService/GetInferenceBudgetPolicyVersion": {
		status:    leaderRoutingStatusGap,
		gapReason: "no public API follower-ingress test is mapped for this control-plane read",
	},
	"/mycel.admin.v1.AdminInferenceBudgetService/ListInferenceBudgetPolicyVersions": {
		status:    leaderRoutingStatusGap,
		gapReason: "no public API follower-ingress test is mapped for this control-plane read",
	},
	"/mycel.admin.v1.AdminInferenceBudgetService/GetInferenceBudgetUsage": {
		status:    leaderRoutingStatusGap,
		gapReason: "no public API follower-ingress test is mapped for this control-plane read",
	},
	"/mycel.admin.v1.AdminInferenceCatalogService/GetInferenceEndpoint": {
		status:    leaderRoutingStatusGap,
		gapReason: "no public API follower-ingress test is mapped for this control-plane read",
	},
	"/mycel.admin.v1.AdminInferenceCatalogService/ListInferenceEndpoints": {
		status:    leaderRoutingStatusGap,
		gapReason: "no public API follower-ingress test is mapped for this control-plane read",
	},
	"/mycel.admin.v1.AdminInferenceCatalogService/GetInferenceModel": {
		status:    leaderRoutingStatusGap,
		gapReason: "no public API follower-ingress test is mapped for this control-plane read",
	},
	"/mycel.admin.v1.AdminInferenceCatalogService/ListInferenceModels": {
		status:    leaderRoutingStatusGap,
		gapReason: "no public API follower-ingress test is mapped for this control-plane read",
	},
	"/mycel.admin.v1.AdminInferenceCatalogService/GetInferenceCapability": {
		status:    leaderRoutingStatusGap,
		gapReason: "no public API follower-ingress test is mapped for this control-plane read",
	},
	"/mycel.admin.v1.AdminInferenceCatalogService/ListInferenceCapabilities": {
		status:    leaderRoutingStatusGap,
		gapReason: "no public API follower-ingress test is mapped for this control-plane read",
	},
	"/mycel.admin.v1.AdminInferenceCatalogService/GetInferencePriceDefinition": {
		status:    leaderRoutingStatusGap,
		gapReason: "no public API follower-ingress test is mapped for this control-plane read",
	},
	"/mycel.admin.v1.AdminInferenceCatalogService/ListInferencePriceDefinitions": {
		status:    leaderRoutingStatusGap,
		gapReason: "no public API follower-ingress test is mapped for this control-plane read",
	},
	"/mycel.admin.v1.AdminInferenceCatalogService/GetInferenceCatalogVersion": {
		status:    leaderRoutingStatusGap,
		gapReason: "no public API follower-ingress test is mapped for this control-plane read",
	},
	"/mycel.admin.v1.AdminInferenceCatalogService/ListInferenceCatalogVersions": {
		status:    leaderRoutingStatusGap,
		gapReason: "no public API follower-ingress test is mapped for this control-plane read",
	},
	"/mycel.admin.v1.AdminInferenceCatalogService/ListInferencePackages": {
		status:    leaderRoutingStatusGap,
		gapReason: "no public API follower-ingress test is mapped for this control-plane read",
	},
	"/mycel.admin.v1.AdminInferenceCatalogService/ListModelEndpoints": {
		status:    leaderRoutingStatusGap,
		gapReason: "no public API follower-ingress test is mapped for this control-plane read",
	},
	"/mycel.admin.v1.AdminInferenceCatalogService/ListModels": {
		status:    leaderRoutingStatusGap,
		gapReason: "no public API follower-ingress test is mapped for this control-plane read",
	},
	"/mycel.admin.v1.AdminInferenceCatalogService/ListVectorStores": {
		status:    leaderRoutingStatusGap,
		gapReason: "no public API follower-ingress test is mapped for this control-plane read",
	},
	"/mycel.admin.v1.AdminInferenceCatalogService/ListModelEndpointCapabilities": {
		status:    leaderRoutingStatusGap,
		gapReason: "no public API follower-ingress test is mapped for this control-plane read",
	},
	"/mycel.admin.v1.AdminInferenceCredentialService/GetInferenceCredentialMetadata": {
		status:    leaderRoutingStatusGap,
		gapReason: "no public API follower-ingress test is mapped for this control-plane read",
	},
	"/mycel.admin.v1.AdminInferenceCredentialService/ListInferenceCredentials": {
		status:    leaderRoutingStatusGap,
		gapReason: "no public API follower-ingress test is mapped for this control-plane read",
	},
	"/mycel.admin.v1.AdminInferenceProfileService/GetInferenceProfile": {
		status: leaderRoutingStatusPartial,
		tests:  "TestControlPlaneReadForwardingRoutesFollowerToSystemLeader; TestReadForwardedInferenceControlPlaneReauthorizesTargetRead",
	},
	"/mycel.admin.v1.AdminInferenceProfileService/ListInferenceProfiles": {
		status:    leaderRoutingStatusGap,
		gapReason: "no public API follower-ingress test is mapped for this control-plane read",
	},
	"/mycel.admin.v1.AdminInferenceProfileService/GetInferenceProfileVersion": {
		status:    leaderRoutingStatusGap,
		gapReason: "no public API follower-ingress test is mapped for this control-plane read",
	},
	"/mycel.admin.v1.AdminInferenceProfileService/ListInferenceProfileVersions": {
		status:    leaderRoutingStatusGap,
		gapReason: "no public API follower-ingress test is mapped for this control-plane read",
	},
	"/mycel.admin.v1.AdminInferenceProfileService/ListInferenceProfileUsage": {
		status:    leaderRoutingStatusGap,
		gapReason: "no public API follower-ingress test is mapped for this control-plane read",
	},
}

var graphReadMethodNames = methodNameSet("GetNode ListNodes GetEdge ListEdges ListChildren GetParent")
var graphQueryExecutionMethodNames = methodNameSet("ExecuteQuery ExecuteGQL ExecuteGQLScript ExecuteBoundedQuery")
var inferenceControlPlaneServiceNames = methodNameSet(`
	mycel.admin.v1.AdminInferenceAttemptService
	mycel.admin.v1.AdminInferenceAuthorizationService
	mycel.admin.v1.AdminInferenceBudgetService
	mycel.admin.v1.AdminInferenceCatalogService
	mycel.admin.v1.AdminInferenceCredentialService
	mycel.admin.v1.AdminInferenceProfileService
`)

func TestLeaderRoutingCoverageInventoryCoversPublicRPCSurface(t *testing.T) {
	services := publicAPIServices(t)
	seenPolicy := make(map[string]bool, len(services))
	seenMethods := make(map[string]bool, len(leaderRoutingReadMethods))
	var inventoryRows int

	for serviceName, methods := range services {
		if serviceMethods, target := targetLeaderRoutingServices[serviceName]; target {
			seenPolicy[serviceName] = true
			expected := methodNameSet(serviceMethods)
			if diff := methodSetDiff(expected, methods); diff != "" {
				t.Errorf("%s descriptor changed; update the #465 inventory: %s", serviceName, diff)
			}

			for methodName := range methods {
				fullMethod := "/" + serviceName + "/" + methodName
				candidate := isLeaderRoutingReadCandidate(serviceName, methodName)
				entry, hasEntry := leaderRoutingReadMethods[fullMethod]
				if candidate != hasEntry {
					t.Errorf("%s candidate=%t has explicit routing evidence row=%t", fullMethod, candidate, hasEntry)
					continue
				}
				contract, ok := leaderRoutingServiceContracts[serviceName]
				if !ok || strings.TrimSpace(contract.owner) == "" || strings.TrimSpace(contract.route) == "" {
					t.Errorf("%s has no owner/route contract", serviceName)
				}
				if !candidate {
					if strings.TrimSpace(contract.nonReadReason) == "" {
						t.Errorf("%s has no explicit non-read exclusion reason", fullMethod)
					}
					inventoryRows++
					continue
				}
				seenMethods[fullMethod] = true
				inventoryRows++
				t.Run(strings.ReplaceAll(strings.TrimPrefix(fullMethod, "/"), "/", "_"), func(t *testing.T) {
					validateLeaderRoutingEvidence(t, fullMethod, entry)
				})
			}
			continue
		}

		reason, excluded := excludedLeaderRoutingServices[serviceName]
		if !excluded || strings.TrimSpace(reason) == "" {
			t.Errorf("public API service %s has no leader-routing inventory policy", serviceName)
			continue
		}
		seenPolicy[serviceName] = true
		expected, listed := excludedLeaderRoutingServiceMethods[serviceName]
		if !listed {
			t.Errorf("excluded public service %s has no pinned method inventory", serviceName)
		} else if diff := methodSetDiff(methodNameSet(expected), methods); diff != "" {
			t.Errorf("%s descriptor changed; update the #465 inventory: %s", serviceName, diff)
		}
		inventoryRows += len(methods)
	}

	for serviceName := range targetLeaderRoutingServices {
		if !seenPolicy[serviceName] {
			t.Errorf("inventory service %s is not present in the public protobuf descriptors", serviceName)
		}
	}
	for serviceName := range excludedLeaderRoutingServices {
		if !seenPolicy[serviceName] {
			t.Errorf("excluded service %s is not present in the public protobuf descriptors", serviceName)
		}
		if _, ok := excludedLeaderRoutingServiceMethods[serviceName]; !ok {
			t.Errorf("excluded service %s has no pinned method inventory", serviceName)
		}
	}
	for serviceName := range excludedLeaderRoutingServiceMethods {
		if _, ok := excludedLeaderRoutingServices[serviceName]; !ok {
			t.Errorf("pinned excluded-service inventory %s has no exclusion policy", serviceName)
		}
	}
	for serviceName := range leaderRoutingServiceContracts {
		if _, ok := targetLeaderRoutingServices[serviceName]; !ok {
			t.Errorf("leader-routing contract %s has no target service method inventory", serviceName)
		}
	}
	for fullMethod := range leaderRoutingReadMethods {
		if !seenMethods[fullMethod] {
			t.Errorf("routing evidence row %s does not match a public RPC descriptor", fullMethod)
		}
	}
	if inventoryRows == 0 {
		t.Fatal("public RPC inventory is empty")
	}
	t.Logf("accounted for %d public client/admin/auth RPCs; %d graph/inference read candidates", inventoryRows, len(leaderRoutingReadMethods))
}

func validateLeaderRoutingEvidence(t *testing.T, fullMethod string, evidence leaderRoutingEvidence) {
	t.Helper()
	if strings.TrimSpace(evidence.status) == "" {
		t.Errorf("%s has no coverage status", fullMethod)
	}
	switch evidence.status {
	case leaderRoutingStatusPartial:
		if strings.TrimSpace(evidence.tests) == "" {
			t.Errorf("%s is partial without an evidence test reference", fullMethod)
		}
	case leaderRoutingStatusGap:
		if strings.TrimSpace(evidence.gapReason) == "" {
			t.Errorf("%s is a gap without a reason", fullMethod)
		}
	case leaderRoutingStatusUnsupported:
		if strings.TrimSpace(evidence.tests) == "" || strings.TrimSpace(evidence.gapReason) == "" || strings.TrimSpace(evidence.routeOverride) == "" {
			t.Errorf("%s unsupported contract must identify its test, route behavior, and fail-closed reason", fullMethod)
		}
	default:
		t.Errorf("%s has unknown coverage status %q", fullMethod, evidence.status)
	}
}

func isLeaderRoutingReadCandidate(serviceName, methodName string) bool {
	switch serviceName {
	case "mycel.client.v1.GraphService":
		return graphReadMethodNames[methodName]
	case "mycel.client.v1.QueryService":
		return graphQueryExecutionMethodNames[methodName]
	default:
		if !inferenceControlPlaneServiceNames[serviceName] {
			return false
		}
		return strings.HasPrefix(methodName, "Get") || strings.HasPrefix(methodName, "List") || strings.HasPrefix(methodName, "Watch")
	}
}

func publicAPIServices(t *testing.T) map[string]map[string]bool {
	t.Helper()
	services := map[string]map[string]bool{}
	protoregistry.GlobalFiles.RangeFiles(func(file protoreflect.FileDescriptor) bool {
		pkg := string(file.Package())
		if pkg != "mycel.client.v1" && pkg != "mycel.admin.v1" && pkg != "mycel.common.v1" {
			return true
		}
		for i := 0; i < file.Services().Len(); i++ {
			service := file.Services().Get(i)
			name := string(service.FullName())
			if _, exists := services[name]; exists {
				t.Errorf("public service descriptor %s is registered more than once", name)
				continue
			}
			methods := make(map[string]bool, service.Methods().Len())
			for j := 0; j < service.Methods().Len(); j++ {
				methods[string(service.Methods().Get(j).Name())] = true
			}
			services[name] = methods
		}
		return true
	})
	if len(services) == 0 {
		t.Fatal("no public client/admin/auth service descriptors registered")
	}
	return services
}

func methodNameSet(raw string) map[string]bool {
	out := map[string]bool{}
	for _, name := range strings.Fields(raw) {
		out[name] = true
	}
	return out
}

func methodSetDiff(expected, actual map[string]bool) string {
	var missing, unexpected []string
	for name := range expected {
		if !actual[name] {
			missing = append(missing, name)
		}
	}
	for name := range actual {
		if !expected[name] {
			unexpected = append(unexpected, name)
		}
	}
	if len(missing) == 0 && len(unexpected) == 0 {
		return ""
	}
	sort.Strings(missing)
	sort.Strings(unexpected)
	return fmt.Sprintf("missing=%v unexpected=%v", missing, unexpected)
}
