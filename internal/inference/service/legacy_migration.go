package service

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/google/uuid"
	catalogmodel "github.com/myceldb/mycel/internal/catalog/model"
	inference "github.com/myceldb/mycel/internal/inference/model"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const legacyInferenceMigrationVersion = "legacy-inference-v1"

type LegacyInferenceMigrationBlocker struct {
	ResourceType string `json:"resource_type"`
	ResourceID   string `json:"resource_id,omitempty"`
	Reason       string `json:"reason"`
}

type LegacyInferenceMigrationReport struct {
	LegacyCounts        map[string]int                    `json:"legacy_counts"`
	MigratedResourceIDs []string                          `json:"migrated_resource_ids,omitempty"`
	ExistingResourceIDs []string                          `json:"existing_resource_ids,omitempty"`
	Blockers            []LegacyInferenceMigrationBlocker `json:"blockers,omitempty"`
}

type legacyInferenceMigrationCandidate struct {
	input CreateInferenceCatalogResourceInput
}

// MigrateLegacyInferenceResources inventories the mutable legacy inference
// stores and creates deterministic version-one replacement catalog resources
// only when every observed mapping is unambiguous. Legacy data is retained.
// Space-scoped mutable profiles, grants and policies are blockers because their
// aliases cannot establish exact immutable version relationships.
func (m *Module) MigrateLegacyInferenceResources(ctx context.Context, spaceIDs []string) (LegacyInferenceMigrationReport, error) {
	report := LegacyInferenceMigrationReport{LegacyCounts: map[string]int{}}
	global := m.baseGlobalManager()
	if global == nil {
		return report, status.Error(codes.FailedPrecondition, "legacy inference storage is unavailable")
	}
	packages, err := global.ListPackages(ctx)
	if err != nil {
		return report, err
	}
	endpoints, err := global.ListEndpoints(ctx)
	if err != nil {
		return report, err
	}
	models, err := global.ListModels(ctx)
	if err != nil {
		return report, err
	}
	capabilities, err := global.ListCapabilities(ctx)
	if err != nil {
		return report, err
	}
	vectorStores, err := global.ListVectorStores(ctx)
	if err != nil {
		return report, err
	}
	secrets, err := global.ListSecrets(ctx)
	if err != nil {
		return report, err
	}
	credentials, err := global.ListCredentials(ctx)
	if err != nil {
		return report, err
	}
	report.LegacyCounts["packages"] = len(packages)
	report.LegacyCounts["endpoints"] = len(endpoints)
	report.LegacyCounts["models"] = len(models)
	report.LegacyCounts["capabilities"] = len(capabilities)
	report.LegacyCounts["vector_stores_deferred_to_phase_4"] = len(vectorStores)
	report.LegacyCounts["secrets"] = len(secrets)
	report.LegacyCounts["credentials"] = len(credentials)
	for _, item := range secrets {
		report.Blockers = append(report.Blockers, legacyInferenceBlocker("secret", item.ID.String(), "legacy secret versions require explicit credential recreation"))
	}
	for _, item := range credentials {
		report.Blockers = append(report.Blockers, legacyInferenceBlocker("credential", item.ID.String(), "legacy credentials do not expose a reusable replacement secret-version contract"))
	}

	discoveredSpaceIDs, discoveryBlockers, err := m.discoverLegacyInferenceSpaceIDs()
	if err != nil {
		return report, err
	}
	report.Blockers = append(report.Blockers, discoveryBlockers...)
	spaceIDs = append(append([]string(nil), spaceIDs...), discoveredSpaceIDs...)
	for index := range spaceIDs {
		spaceIDs[index] = strings.TrimSpace(spaceIDs[index])
	}
	sort.Strings(spaceIDs)
	spaceIDs = compactLegacyInferenceStrings(spaceIDs)
	for _, spaceID := range spaceIDs {
		if _, err := uuid.Parse(spaceID); err != nil {
			report.Blockers = append(report.Blockers, legacyInferenceBlocker("space", spaceID, "legacy inference inventory space id is invalid"))
			continue
		}
		space, err := m.baseSpaceManager(ctx, spaceID)
		if err != nil {
			return report, err
		}
		profiles, err := space.ListProfiles(ctx)
		if err != nil {
			return report, err
		}
		grants, err := space.ListCredentialGrants(ctx)
		if err != nil {
			return report, err
		}
		policies, err := space.ListPolicies(ctx)
		if err != nil {
			return report, err
		}
		decisions, err := space.ListPolicyDecisions(ctx)
		if err != nil {
			return report, err
		}
		report.LegacyCounts["profiles"] += len(profiles)
		report.LegacyCounts["credential_grants"] += len(grants)
		report.LegacyCounts["authorization_policies"] += len(policies)
		report.LegacyCounts["policy_decisions"] += len(decisions)
		for _, item := range profiles {
			report.Blockers = append(report.Blockers, legacyInferenceBlocker("profile", item.ID.String(), "legacy profile aliases do not identify exact endpoint, model, preprocessing and output-contract versions"))
		}
		for _, item := range grants {
			report.Blockers = append(report.Blockers, legacyInferenceBlocker("credential_grant", item.ID.String(), "legacy grants reference mutable resource aliases"))
		}
		for _, item := range policies {
			report.Blockers = append(report.Blockers, legacyInferenceBlocker("authorization_policy", item.ID.String(), "legacy policies reference mutable resource aliases"))
		}
		for _, item := range decisions {
			report.Blockers = append(report.Blockers, legacyInferenceBlocker("policy_decision", item.ID.String(), "legacy decision evidence cannot be attached to an exact replacement attempt without immutable route versions"))
		}
	}

	m.mu.Lock()
	ledger := m.usageBase
	m.mu.Unlock()
	if ledger != nil {
		budgetScopes, err := ledger.ListBudgetScopes(ctx)
		if err != nil {
			return report, err
		}
		usageEvents, err := ledger.ListUsageEvents(ctx)
		if err != nil {
			return report, err
		}
		report.LegacyCounts["budget_scopes"] = len(budgetScopes)
		report.LegacyCounts["usage_events"] = len(usageEvents)
		for _, item := range budgetScopes {
			report.Blockers = append(report.Blockers, legacyInferenceBlocker("budget_scope", string(item.ID), "legacy mutable budget scopes do not identify an immutable replacement budget-policy version"))
		}
		for _, item := range usageEvents {
			report.Blockers = append(report.Blockers, legacyInferenceBlocker("usage_event", item.ID.String(), "legacy usage evidence does not identify an exact replacement attempt and price version"))
		}
	}

	endpointVersions := map[string]bool{}
	modelVersions := map[string]inference.InferenceCatalogVersion{}
	candidates := make([]legacyInferenceMigrationCandidate, 0, len(endpoints)+len(models)+len(capabilities))
	sort.Slice(endpoints, func(i, j int) bool { return endpoints[i].ID.String() < endpoints[j].ID.String() })
	for _, item := range endpoints {
		candidate, blocker := legacyEndpointMigrationCandidate(item)
		if blocker != nil {
			report.Blockers = append(report.Blockers, *blocker)
			continue
		}
		endpointVersions[item.ID.String()] = true
		candidates = append(candidates, candidate)
	}
	sort.Slice(models, func(i, j int) bool { return models[i].ID.String() < models[j].ID.String() })
	for _, item := range models {
		candidate, version, blocker := legacyModelMigrationCandidate(item)
		if blocker != nil {
			report.Blockers = append(report.Blockers, *blocker)
			continue
		}
		modelVersions[item.ID.String()] = version
		candidates = append(candidates, candidate)
	}
	sort.Slice(capabilities, func(i, j int) bool { return capabilities[i].ID.String() < capabilities[j].ID.String() })
	for _, item := range capabilities {
		candidate, blocker := legacyCapabilityMigrationCandidate(item, endpointVersions, modelVersions)
		if blocker != nil {
			report.Blockers = append(report.Blockers, *blocker)
			continue
		}
		candidates = append(candidates, candidate)
	}

	candidateKeys := map[string]string{}
	for _, candidate := range candidates {
		key := string(candidate.input.Kind) + "\x00" + scopeKey(candidate.input.Scope) + "\x00" + strings.ToLower(candidate.input.Key)
		if existingID, ok := candidateKeys[key]; ok && existingID != candidate.input.ID {
			report.Blockers = append(report.Blockers, legacyInferenceBlocker(strings.ToLower(string(candidate.input.Kind)), candidate.input.ID, "multiple legacy resources map to the same replacement key"))
			continue
		}
		candidateKeys[key] = candidate.input.ID
	}
	m.controlMu.RLock()
	for _, candidate := range candidates {
		if blocker, exists := legacyInferenceReplacementConflict(m.controlState, candidate.input); blocker != nil {
			report.Blockers = append(report.Blockers, *blocker)
		} else if exists {
			report.ExistingResourceIDs = append(report.ExistingResourceIDs, candidate.input.ID)
		}
	}
	m.controlMu.RUnlock()
	legacySortMigrationReport(&report)
	if len(report.Blockers) > 0 {
		return report, status.Errorf(codes.FailedPrecondition, "legacy inference migration is blocked by %d ambiguous resource(s)", len(report.Blockers))
	}
	missingCandidates := len(candidates) - len(report.ExistingResourceIDs)
	if missingCandidates > 0 && !m.isLocalInferenceControlLeader() {
		return report, status.Error(codes.Unavailable, "legacy inference migration is waiting for the system-Raft leader")
	}
	existing := make(map[string]bool, len(report.ExistingResourceIDs))
	for _, id := range report.ExistingResourceIDs {
		existing[id] = true
	}
	for _, candidate := range candidates {
		if existing[candidate.input.ID] {
			continue
		}
		if _, _, err := m.CreateInferenceCatalogResource(ctx, candidate.input); err != nil {
			return report, err
		}
		report.MigratedResourceIDs = append(report.MigratedResourceIDs, candidate.input.ID)
	}
	legacySortMigrationReport(&report)
	return report, nil
}

func (m *Module) discoverLegacyInferenceSpaceIDs() ([]string, []LegacyInferenceMigrationBlocker, error) {
	m.mu.Lock()
	dataDir := m.dataDir
	m.mu.Unlock()
	entries, err := os.ReadDir(filepath.Join(dataDir, "graphs"))
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil, nil
	}
	if err != nil {
		return nil, nil, err
	}
	var ids []string
	var blockers []LegacyInferenceMigrationBlocker
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		inferenceDir := filepath.Join(dataDir, "graphs", entry.Name(), "inference")
		if _, err := os.Stat(inferenceDir); errors.Is(err, os.ErrNotExist) {
			continue
		} else if err != nil {
			return nil, nil, err
		}
		if _, err := uuid.Parse(entry.Name()); err != nil {
			blockers = append(blockers, legacyInferenceBlocker("space", entry.Name(), "legacy inference storage directory does not have a UUID space identity"))
			continue
		}
		ids = append(ids, entry.Name())
	}
	return ids, blockers, nil
}

func legacyEndpointMigrationCandidate(item inference.Endpoint) (legacyInferenceMigrationCandidate, *LegacyInferenceMigrationBlocker) {
	id := item.ID.String()
	if item.ID == uuid.Nil {
		return legacyInferenceMigrationCandidate{}, legacyInferenceBlockerPtr("endpoint", id, "legacy endpoint identity is missing")
	}
	if !item.Enabled {
		return legacyInferenceMigrationCandidate{}, legacyInferenceBlockerPtr("endpoint", id, "disabled legacy endpoints require an explicit lifecycle decision")
	}
	if len(item.Metadata) > 0 {
		return legacyInferenceMigrationCandidate{}, legacyInferenceBlockerPtr("endpoint", id, "legacy endpoint metadata may contain unmapped provider configuration")
	}
	key := strings.TrimSpace(item.Key)
	if key == "" {
		return legacyInferenceMigrationCandidate{}, legacyInferenceBlockerPtr("endpoint", id, "legacy endpoint key is missing")
	}
	authTypes := make([]string, 0, len(item.AuthTypes))
	for _, value := range item.AuthTypes {
		authTypes = append(authTypes, strings.ToUpper(string(value)))
	}
	sort.Strings(authTypes)
	authTypes = compactLegacyInferenceStrings(authTypes)
	contract := &inference.EndpointVersionContract{ConnectorType: string(item.ConnectorType), EndpointURL: strings.TrimSpace(item.BaseURL), NetworkClass: strings.ToUpper(string(item.NetworkClass)), PrivacyClass: strings.ToUpper(string(item.PrivacyClass)), CredentialAuthTypes: authTypes}
	version := legacyInferenceVersion(id, inference.CatalogResourceEndpoint)
	version.Endpoint = contract
	if err := validateInferenceCatalogVersionShape(version); err != nil {
		return legacyInferenceMigrationCandidate{}, legacyInferenceBlockerPtr("endpoint", id, "legacy endpoint contract is not an exact replacement endpoint: "+status.Convert(err).Message())
	}
	return legacyInferenceMigrationCandidate{input: legacyInferenceResourceInput(id, inference.CatalogResourceEndpoint, key, item.DisplayName, version)}, nil
}

func legacyModelMigrationCandidate(item inference.Model) (legacyInferenceMigrationCandidate, inference.InferenceCatalogVersion, *LegacyInferenceMigrationBlocker) {
	id := item.ID.String()
	if item.ID == uuid.Nil {
		return legacyInferenceMigrationCandidate{}, inference.InferenceCatalogVersion{}, legacyInferenceBlockerPtr("model", id, "legacy model identity is missing")
	}
	if !item.Enabled {
		return legacyInferenceMigrationCandidate{}, inference.InferenceCatalogVersion{}, legacyInferenceBlockerPtr("model", id, "disabled legacy models require an explicit lifecycle decision")
	}
	if len(item.Metadata) > 0 || len(item.ConnectorTypes) > 0 {
		return legacyInferenceMigrationCandidate{}, inference.InferenceCatalogVersion{}, legacyInferenceBlockerPtr("model", id, "legacy model metadata or connector restrictions have no exact replacement contract")
	}
	if item.Kind == inference.ModelKindEmbedding {
		return legacyInferenceMigrationCandidate{}, inference.InferenceCatalogVersion{}, legacyInferenceBlockerPtr("model", id, "legacy embedding models do not identify an exact embedding type and structural fingerprint")
	}
	if item.EmbeddingDims != 0 || strings.TrimSpace(item.VectorSpace) != "" {
		return legacyInferenceMigrationCandidate{}, inference.InferenceCatalogVersion{}, legacyInferenceBlockerPtr("model", id, "legacy non-embedding model contains vector output fields")
	}
	if item.ContextTokens < 0 || item.MaxOutputTokens < 0 {
		return legacyInferenceMigrationCandidate{}, inference.InferenceCatalogVersion{}, legacyInferenceBlockerPtr("model", id, "legacy model token limits are invalid")
	}
	key := strings.TrimSpace(item.Key)
	if key == "" {
		return legacyInferenceMigrationCandidate{}, inference.InferenceCatalogVersion{}, legacyInferenceBlockerPtr("model", id, "legacy model key is missing")
	}
	preprocessing := inference.PreprocessingContract{ContractID: legacyInferenceMigrationVersion + ":passthrough", ContractVersion: 1}
	preprocessing.StructuralFingerprint = inferenceControlHash(preprocessing)
	output := inference.OutputContract{OutputSchemaID: legacyInferenceMigrationVersion + ":output:" + id}
	output.StructuralFingerprint = inferenceControlHash(struct {
		Version          string
		ModelID          string
		Kind             inference.ModelKind
		OutputModalities []string
	}{legacyInferenceMigrationVersion, id, item.Kind, item.OutputModalities})
	contract := &inference.ModelVersionContract{Kind: string(item.Kind), ProviderModelName: strings.TrimSpace(item.ProviderModelName), InputModalities: append([]string(nil), item.InputModalities...), OutputModalities: append([]string(nil), item.OutputModalities...), ContextTokens: uint32(item.ContextTokens), MaximumOutputTokens: uint32(item.MaxOutputTokens), Preprocessing: preprocessing, Output: output}
	version := legacyInferenceVersion(id, inference.CatalogResourceModel)
	version.Model = contract
	if err := validateInferenceCatalogVersionShape(version); err != nil {
		return legacyInferenceMigrationCandidate{}, inference.InferenceCatalogVersion{}, legacyInferenceBlockerPtr("model", id, "legacy model contract is not an exact replacement model: "+status.Convert(err).Message())
	}
	version.StructuralFingerprint = inferenceCatalogVersionFingerprint(version)
	return legacyInferenceMigrationCandidate{input: legacyInferenceResourceInput(id, inference.CatalogResourceModel, key, item.DisplayName, version)}, version, nil
}

func legacyCapabilityMigrationCandidate(item inference.Capability, endpoints map[string]bool, models map[string]inference.InferenceCatalogVersion) (legacyInferenceMigrationCandidate, *LegacyInferenceMigrationBlocker) {
	id := item.ID.String()
	if item.ID == uuid.Nil {
		return legacyInferenceMigrationCandidate{}, legacyInferenceBlockerPtr("capability", id, "legacy capability identity is missing")
	}
	if !item.Enabled {
		return legacyInferenceMigrationCandidate{}, legacyInferenceBlockerPtr("capability", id, "disabled legacy capabilities require an explicit lifecycle decision")
	}
	if len(item.Metadata) > 0 || len(item.DefaultParameters) > 0 || strings.TrimSpace(item.ProviderModelOverride) != "" {
		return legacyInferenceMigrationCandidate{}, legacyInferenceBlockerPtr("capability", id, "legacy capability provider overrides, metadata or untyped defaults have no exact replacement contract")
	}
	if item.MaxBatchItems < 0 || item.MaxInputTokens < 0 || item.MaxOutputTokens < 0 {
		return legacyInferenceMigrationCandidate{}, legacyInferenceBlockerPtr("capability", id, "legacy capability limits are invalid")
	}
	if !endpoints[item.EndpointID.String()] {
		return legacyInferenceMigrationCandidate{}, legacyInferenceBlockerPtr("capability", id, "legacy capability endpoint is missing or blocked")
	}
	model, ok := models[item.ModelID.String()]
	if !ok {
		return legacyInferenceMigrationCandidate{}, legacyInferenceBlockerPtr("capability", id, "legacy capability model is missing or blocked")
	}
	batchingMode := strings.ToUpper(string(item.BatchingMode))
	contract := &inference.CapabilityVersionContract{EndpointVersionID: legacyInferenceVersionID(item.EndpointID.String()), ModelVersionID: legacyInferenceVersionID(item.ModelID.String()), Operation: string(item.Operation), SupportsJSONMode: item.SupportsJSONMode, SupportsToolCalls: item.SupportsToolCalls, BatchingMode: batchingMode, MaximumBatchItems: uint32(item.MaxBatchItems), MaximumInputTokens: uint32(item.MaxInputTokens), MaximumOutputTokens: uint32(item.MaxOutputTokens)}
	version := legacyInferenceVersion(id, inference.CatalogResourceCapability)
	version.Capability = contract
	if err := validateInferenceCatalogVersionShape(version); err != nil {
		return legacyInferenceMigrationCandidate{}, legacyInferenceBlockerPtr("capability", id, "legacy capability contract is not an exact replacement capability: "+status.Convert(err).Message())
	}
	if err := validateCapabilityModelCompatibility(*contract, model); err != nil {
		return legacyInferenceMigrationCandidate{}, legacyInferenceBlockerPtr("capability", id, "legacy capability and model are incompatible: "+status.Convert(err).Message())
	}
	key := strings.TrimSpace(item.Key)
	if key == "" {
		key = "legacy-capability-" + id
	}
	return legacyInferenceMigrationCandidate{input: legacyInferenceResourceInput(id, inference.CatalogResourceCapability, key, key, version)}, nil
}

func legacyInferenceVersion(resourceID string, kind inference.CatalogResourceKind) inference.InferenceCatalogVersion {
	return inference.InferenceCatalogVersion{ID: legacyInferenceVersionID(resourceID), ResourceID: resourceID, Kind: kind, Version: 1, Lifecycle: catalogmodel.LifecycleActive, Readiness: catalogmodel.ReadinessReady}
}

func legacyInferenceVersionID(resourceID string) string {
	return uuid.NewSHA1(inferenceCatalogVersionNamespace, []byte(resourceID+"\x00"+legacyInferenceMigrationVersion)).String()
}

func legacyInferenceResourceInput(id string, kind inference.CatalogResourceKind, key, displayName string, version inference.InferenceCatalogVersion) CreateInferenceCatalogResourceInput {
	displayName = strings.TrimSpace(displayName)
	if displayName == "" {
		displayName = key
	}
	return CreateInferenceCatalogResourceInput{ID: id, Kind: kind, Key: key, DisplayName: displayName, Labels: map[string]string{"migration_source": legacyInferenceMigrationVersion, "legacy_resource_id": id}, InitialVersion: version, IdempotencyKey: "migrate:" + legacyInferenceMigrationVersion + ":" + string(kind) + ":" + id}
}

func legacyInferenceReplacementConflict(state inferenceControlState, input CreateInferenceCatalogResourceInput) (*LegacyInferenceMigrationBlocker, bool) {
	for id, existing := range state.Resources {
		if id != input.ID && existing.Kind == input.Kind && existing.Scope == input.Scope && strings.EqualFold(existing.Key, input.Key) {
			return legacyInferenceBlockerPtr(strings.ToLower(string(input.Kind)), input.ID, "replacement key is already owned by a different resource identity"), false
		}
	}
	resource, resourceOK := state.Resources[input.ID]
	version, versionOK := state.CatalogVersions[input.InitialVersion.ID]
	if !resourceOK && !versionOK {
		return nil, false
	}
	if !resourceOK || !versionOK || resource.Kind != input.Kind || resource.Scope != input.Scope || resource.Key != input.Key || resource.ActiveVersionID != input.InitialVersion.ID || version.ResourceID != input.ID || version.Kind != input.Kind || version.Scope != input.Scope || version.Version != 1 || version.Lifecycle != catalogmodel.LifecycleActive || version.Readiness != catalogmodel.ReadinessReady || inferenceControlHash(version.Endpoint) != inferenceControlHash(input.InitialVersion.Endpoint) || inferenceControlHash(version.Model) != inferenceControlHash(input.InitialVersion.Model) || inferenceControlHash(version.Capability) != inferenceControlHash(input.InitialVersion.Capability) {
		return legacyInferenceBlockerPtr(strings.ToLower(string(input.Kind)), input.ID, "deterministic replacement identity already exists with a different contract"), true
	}
	return nil, true
}

func legacyInferenceBlocker(resourceType, resourceID, reason string) LegacyInferenceMigrationBlocker {
	return LegacyInferenceMigrationBlocker{ResourceType: resourceType, ResourceID: resourceID, Reason: reason}
}

func legacyInferenceBlockerPtr(resourceType, resourceID, reason string) *LegacyInferenceMigrationBlocker {
	value := legacyInferenceBlocker(resourceType, resourceID, reason)
	return &value
}

func legacySortMigrationReport(report *LegacyInferenceMigrationReport) {
	sort.Strings(report.MigratedResourceIDs)
	sort.Strings(report.ExistingResourceIDs)
	sort.Slice(report.Blockers, func(i, j int) bool {
		left := fmt.Sprintf("%s\x00%s\x00%s", report.Blockers[i].ResourceType, report.Blockers[i].ResourceID, report.Blockers[i].Reason)
		right := fmt.Sprintf("%s\x00%s\x00%s", report.Blockers[j].ResourceType, report.Blockers[j].ResourceID, report.Blockers[j].Reason)
		return left < right
	})
}

func compactLegacyInferenceStrings(values []string) []string {
	out := values[:0]
	for _, value := range values {
		if value == "" || (len(out) > 0 && out[len(out)-1] == value) {
			continue
		}
		out = append(out, value)
	}
	return out
}
