package principal

import (
	"fmt"
	"strings"
)

func CanonicalRole(role string) string {
	return canonicalRole(role)
}

func CanonicalCapability(capability string) string {
	return canonicalCapability(capability)
}

func RoleCapabilities(role string) []string {
	return append([]string(nil), roleCapabilities(role)...)
}

func ScopeApplies(grant AccessScope, requested AccessScope) bool {
	return scopeApplies(grant, requested)
}

func canonicalRole(role string) string {
	switch strings.ToLower(strings.TrimSpace(role)) {
	case "system_admin", "system.admin":
		return RoleSystemAdmin
	case "user_admin", "identity.admin", "operator_admin":
		return RoleIdentityAdmin
	case "space_admin", "space.admin", "space_owner", "space.owner":
		return RoleSpaceAdmin
	case "semantic_admin", "semantic.admin":
		return RoleSemanticAdmin
	case "inference_admin", "inference.admin":
		return RoleInferenceAdmin
	case "automation_admin", "automation.admin":
		return RoleAutomationAdmin
	case "automation_worker", "automation.worker":
		return RoleAutomationWorker
	case "managed_generation_worker", "managed-generation.worker":
		return RoleManagedGeneration
	case "storage_admin", "backup.operator":
		return RoleBackupOperator
	case "mesh_admin", "cluster.operator":
		return RoleClusterOperator
	case "audit_reader", "audit.reader":
		return RoleAuditReader
	default:
		return strings.TrimSpace(role)
	}
}

func canonicalCapability(capability string) string {
	switch strings.TrimSpace(capability) {
	case "CAPABILITY_USER_CREATE", "CAPABILITY_OPERATOR_CREATE", "CAPABILITY_IDENTITY_PRINCIPAL_CREATE", "identity.principal.create":
		return "identity.principal.create"
	case "CAPABILITY_USER_MANAGE", "CAPABILITY_OPERATOR_MANAGE", "CAPABILITY_IDENTITY_PRINCIPAL_UPDATE", "identity.principal.update":
		return "identity.principal.update"
	case "CAPABILITY_IDENTITY_PRINCIPAL_READ", "identity.principal.read":
		return "identity.principal.read"
	case "CAPABILITY_IDENTITY_GRANT_MANAGE", "identity.grant.manage":
		return "identity.grant.manage"
	case "CAPABILITY_IDENTITY_CREDENTIAL_SET", "identity.credential.set":
		return "identity.credential.set"
	case "CAPABILITY_IDENTITY_SESSION_MANAGE", "identity.session.manage":
		return "identity.session.manage"
	case "CAPABILITY_USER_SESSION_DELEGATE", "CAPABILITY_IDENTITY_SESSION_DELEGATE", "identity.session.delegate":
		return "identity.session.delegate"
	case "CAPABILITY_SPACE_CREATE", "space.create":
		return "space.create"
	case "CAPABILITY_SPACE_READ", "space.read":
		return "space.read"
	case "CAPABILITY_SPACE_UPDATE", "space.update":
		return "space.update"
	case "CAPABILITY_SPACE_MANAGE_ACCESS", "space.manage_access":
		return "space.manage_access"
	case "CAPABILITY_SPACE_ARCHIVE", "space.archive":
		return "space.archive"
	case "CAPABILITY_SPACE_DELETE", "space.delete":
		return "space.delete"
	case "CAPABILITY_DOMAIN_READ", "domain.read":
		return "domain.read"
	case "CAPABILITY_DOMAIN_CREATE", "domain.create":
		return "domain.create"
	case "CAPABILITY_DOMAIN_UPDATE", "domain.update":
		return "domain.update"
	case "CAPABILITY_DOMAIN_DELETE", "domain.delete":
		return "domain.delete"
	case "CAPABILITY_GRAPH_READ", "graph.read":
		return "graph.read"
	case "CAPABILITY_GRAPH_WRITE", "graph.write":
		return "graph.write"
	case "CAPABILITY_GRAPH_DELETE", "graph.delete":
		return "graph.delete"
	case "CAPABILITY_TEMPLATE_READ", "template.read":
		return "template.read"
	case "CAPABILITY_TEMPLATE_MANAGE", "template.manage":
		return "template.manage"
	case "CAPABILITY_BLOB_READ", "blob.read":
		return "blob.read"
	case "CAPABILITY_BLOB_WRITE", "blob.write":
		return "blob.write"
	case "CAPABILITY_BLOB_DELETE", "blob.delete":
		return "blob.delete"
	case "CAPABILITY_METADATA_READ", "metadata.read":
		return "metadata.read"
	case "CAPABILITY_METADATA_WRITE", "metadata.write":
		return "metadata.write"
	case "CAPABILITY_QUERY_RUN", "query.run":
		return "query.run"
	case "CAPABILITY_SEMANTIC_SEARCH", "semantic.search":
		return "semantic.search"
	case "CAPABILITY_SEMANTIC_MANAGE", "semantic.manage":
		return "semantic.manage"
	case "CAPABILITY_INDEX_READ", "index.read":
		return "index.read"
	case "CAPABILITY_INDEX_MANAGE", "index.manage":
		return "index.manage"
	case "CAPABILITY_RETRIEVAL_EXECUTE", "retrieval.execute":
		return "retrieval.execute"
	case "CAPABILITY_RETRIEVAL_EXPLAIN", "retrieval.explain":
		return "retrieval.explain"
	case "CAPABILITY_RETRIEVAL_MAINTENANCE_READ", "retrieval.maintenance.read":
		return "retrieval.maintenance.read"
	case "CAPABILITY_RETRIEVAL_MAINTENANCE_MANAGE", "retrieval.maintenance.manage":
		return "retrieval.maintenance.manage"
	case "CAPABILITY_RETRIEVAL_STORAGE_INSPECT", "retrieval.storage.inspect":
		return "retrieval.storage.inspect"
	case "CAPABILITY_RETRIEVAL_STORAGE_APPLY", "retrieval.storage.apply":
		return "retrieval.storage.apply"
	case "CAPABILITY_SEARCH_PROFILE_READ", "search.profile.read":
		return "search.profile.read"
	case "CAPABILITY_SEARCH_PROFILE_MANAGE", "search.profile.manage":
		return "search.profile.manage"
	case "CAPABILITY_SEARCH_PROFILE_EXECUTE", "search.profile.execute":
		return "search.profile.execute"
	case "CAPABILITY_INFERENCE_CATALOG_READ", "inference.catalog.read":
		return "inference.catalog.read"
	case "CAPABILITY_INFERENCE_CATALOG_MANAGE", "inference.catalog.manage":
		return "inference.catalog.manage"
	case "CAPABILITY_INFERENCE_PROFILE_READ", "inference.profile.read":
		return "inference.profile.read"
	case "CAPABILITY_INFERENCE_PROFILE_MANAGE", "inference.profile.manage":
		return "inference.profile.manage"
	case "CAPABILITY_INFERENCE_CREDENTIAL_READ", "inference.credential.read":
		return "inference.credential.read"
	case "CAPABILITY_INFERENCE_CREDENTIAL_MANAGE", "inference.credential.manage":
		return "inference.credential.manage"
	case "CAPABILITY_INFERENCE_GRANT_MANAGE", "inference.grant.manage":
		return "inference.grant.manage"
	case "CAPABILITY_INFERENCE_POLICY_MANAGE", "inference.policy.manage":
		return "inference.policy.manage"
	case "CAPABILITY_INFERENCE_AUDIT_READ", "inference.audit.read":
		return "inference.audit.read"
	case "CAPABILITY_AUDIT_READ", "audit.read":
		return "audit.read"
	case "CAPABILITY_AUDIT_WRITE", "audit.write":
		return "audit.write"
	case "CAPABILITY_INFERENCE_INVOKE", "inference.invoke":
		return "inference.invoke"
	case "CAPABILITY_EMBEDDING_TYPE_READ", "embedding.type.read":
		return "embedding.type.read"
	case "CAPABILITY_EMBEDDING_SET_READ", "embedding.set.read":
		return "embedding.set.read"
	case "CAPABILITY_EMBEDDING_SET_WRITE", "embedding.set.write":
		return "embedding.set.write"
	case "CAPABILITY_EMBEDDING_SET_DELETE", "embedding.set.delete":
		return "embedding.set.delete"
	case "CAPABILITY_DERIVED_DATA_READ", "derived.data.read":
		return "derived.data.read"
	case "CAPABILITY_DERIVED_DATA_PUBLISH", "derived.data.publish":
		return "derived.data.publish"
	case "CAPABILITY_DERIVED_DATA_SUBSCRIBE", "derived.data.subscribe":
		return "derived.data.subscribe"
	case "CAPABILITY_EMBEDDING_TYPE_MANAGE", "embedding.type.manage":
		return "embedding.type.manage"
	case "CAPABILITY_EMBEDDING_DEFINITION_READ", "embedding.definition.read":
		return "embedding.definition.read"
	case "CAPABILITY_EMBEDDING_DEFINITION_MANAGE", "embedding.definition.manage":
		return "embedding.definition.manage"
	case "CAPABILITY_ANALYZER_READ", "analyzer.read":
		return "analyzer.read"
	case "CAPABILITY_ANALYZER_MANAGE", "analyzer.manage":
		return "analyzer.manage"
	case "CAPABILITY_SCHEMA_READ", "schema.read":
		return "schema.read"
	case "CAPABILITY_SCHEMA_MANAGE", "schema.manage":
		return "schema.manage"
	case "CAPABILITY_INFERENCE_AUTHORIZATION_READ", "inference.authorization.read":
		return "inference.authorization.read"
	case "CAPABILITY_INFERENCE_AUTHORIZATION_MANAGE", "inference.authorization.manage":
		return "inference.authorization.manage"
	case "CAPABILITY_INFERENCE_BUDGET_READ", "inference.budget.read":
		return "inference.budget.read"
	case "CAPABILITY_INFERENCE_BUDGET_MANAGE", "inference.budget.manage":
		return "inference.budget.manage"
	case "CAPABILITY_INFERENCE_ATTEMPT_READ", "inference.attempt.read":
		return "inference.attempt.read"
	case "CAPABILITY_AUTOMATION_READ", "automation.read":
		return "automation.read"
	case "CAPABILITY_AUTOMATION_MANAGE", "automation.manage":
		return "automation.manage"
	case "CAPABILITY_AUTOMATION_RUN", "automation.run":
		return "automation.run"
	case "CAPABILITY_AUTOMATION_WORKER", "automation.worker":
		return "automation.worker"
	case "CAPABILITY_DAEMON_CONFIGURE", "daemon.configure":
		return "daemon.configure"
	case "CAPABILITY_CLUSTER_READ", "cluster.read":
		return "cluster.read"
	case "CAPABILITY_MESH_MANAGE", "cluster.manage":
		return "cluster.manage"
	case "CAPABILITY_SYSTEM_COMPACT_SPACE", "system.compact_space":
		return "system.compact_space"
	case "CAPABILITY_SYSTEM_MAINTAIN_SPACE", "system.maintain_space":
		return "system.maintain_space"
	case "CAPABILITY_SYSTEM_BACKUP_SPACE", "backup.manage":
		return "backup.manage"
	case "CAPABILITY_USAGE_READ", "usage.read":
		return "usage.read"
	case "CAPABILITY_USAGE_DIAGNOSTIC_READ", "usage.diagnostic.read":
		return "usage.diagnostic.read"
	case "CAPABILITY_USAGE_RECONCILE", "usage.reconcile":
		return "usage.reconcile"
	case "CAPABILITY_USAGE_LIMIT_MANAGE", "usage.limit.manage":
		return "usage.limit.manage"
	case "CAPABILITY_USAGE_LIMIT_OVERRIDE", "usage.limit.override":
		return "usage.limit.override"
	default:
		return strings.TrimSpace(capability)
	}
}

func roleCapabilities(role string) []string {
	switch canonicalRole(role) {
	case RoleSystemAdmin:
		return []string{"*"}
	case RoleIdentityAdmin:
		return []string{"identity.principal.read", "identity.principal.create", "identity.principal.update", "identity.credential.set", "identity.session.manage", "identity.session.delegate", "identity.grant.manage"}
	case RoleSpaceAdmin:
		return []string{"space.read", "space.create", "space.update", "space.manage_access", "space.archive", "space.delete", "domain.read", "domain.create", "domain.update", "domain.delete"}
	case RoleSemanticAdmin:
		return []string{"semantic.search", "semantic.manage", "index.read", "index.manage", "retrieval.execute", "retrieval.explain", "search.profile.read", "search.profile.manage", "search.profile.execute", "embedding.set.read", "embedding.set.write", "embedding.set.delete", "derived.data.read", "derived.data.publish", "derived.data.subscribe", "inference.profile.read", "inference.audit.read"}
	case RoleInferenceAdmin:
		return []string{"embedding.type.read", "embedding.type.manage", "embedding.definition.read", "embedding.definition.manage", "analyzer.read", "analyzer.manage", "schema.read", "schema.manage", "inference.catalog.read", "inference.catalog.manage", "inference.profile.read", "inference.profile.manage", "inference.credential.read", "inference.credential.manage", "inference.authorization.read", "inference.authorization.manage", "inference.budget.read", "inference.budget.manage", "inference.attempt.read", "inference.grant.manage", "inference.policy.manage", "inference.audit.read"}
	case RoleAutomationAdmin:
		return []string{"automation.read", "automation.manage", "automation.run", "inference.profile.read", "inference.audit.read"}
	case RoleBackupOperator:
		return []string{"backup.manage"}
	case RoleClusterOperator:
		return []string{"cluster.read", "cluster.manage"}
	case RoleAuditReader:
		return []string{"audit.read"}
	case RoleSpaceEditor:
		return []string{"space.read", "domain.read", "graph.read", "graph.write", "query.run", "blob.read", "blob.write", "metadata.read", "metadata.write", "semantic.search", "index.read", "retrieval.execute", "retrieval.explain", "search.profile.read", "search.profile.execute", "embedding.set.read", "embedding.set.write", "embedding.type.read", "derived.data.read", "derived.data.publish", "derived.data.subscribe"}
	case RoleSpaceViewer:
		return []string{"space.read", "domain.read", "graph.read", "query.run", "blob.read", "metadata.read", "semantic.search", "index.read", "retrieval.execute", "retrieval.explain", "search.profile.read", "search.profile.execute", "embedding.set.read", "embedding.type.read", "derived.data.read", "derived.data.subscribe"}
	case RoleAutomationWorker:
		return []string{"automation.worker"}
	case RoleManagedGeneration:
		return []string{"managed-generation.worker", "space.read", "embedding.set.read", "embedding.set.write", "derived.data.read", "derived.data.publish", "inference.profile.read"}
	case RoleSemanticMaintenance:
		return []string{"semantic.manage", "index.read", "retrieval.maintenance.read", "retrieval.maintenance.manage", "retrieval.storage.inspect", "retrieval.storage.apply", "graph.read", "query.run", "embedding.set.read", "embedding.set.write", "embedding.set.delete", "derived.data.read", "derived.data.publish", "derived.data.subscribe"}
	case RoleImportWorker:
		return []string{"graph.read", "graph.write", "blob.read", "blob.write", "query.run", "embedding.set.read", "embedding.set.write", "derived.data.read", "derived.data.publish"}
	default:
		return nil
	}
}

func scopeApplies(grant AccessScope, requested AccessScope) bool {
	grant = normalizeScope(grant)
	requested = normalizeScope(requested)
	if grant.Type == "system" {
		return true
	}
	if grant.Type != requested.Type {
		// Space grants apply to domain-scoped requests in the same space.
		if !(grant.Type == "space" && requested.Type == "domain") {
			return false
		}
	}
	if grant.SpaceID != "" {
		if requested.SpaceID == "" || grant.SpaceID != requested.SpaceID {
			return false
		}
	}
	if grant.DomainID != "" {
		if requested.DomainID == "" || grant.DomainID != requested.DomainID {
			return false
		}
	}
	return true
}

func capabilityMatches(granted string, requested string) bool {
	granted = canonicalCapability(granted)
	requested = canonicalCapability(requested)
	return granted == "*" || granted == requested
}

func permissionDenied(capability string) error {
	return fmt.Errorf("capability %s is required", capability)
}
