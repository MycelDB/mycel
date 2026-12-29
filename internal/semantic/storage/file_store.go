package semantic

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"time"

	"github.com/myceldb/mycel/internal/fsperm"

	"github.com/google/uuid"

	"github.com/myceldb/mycel/internal/filestore"
	graphmodel "github.com/myceldb/mycel/internal/graph/model"
	domainsemantic "github.com/myceldb/mycel/internal/semantic/model"
	domainspace "github.com/myceldb/mycel/internal/space/model"
)

const (
	inferenceDirName                        = "inference"
	secretsDirName                          = "secrets"
	credentialsDirName                      = "credentials"
	packagesFileName                        = "packages.json"
	modelEndpointsFileName                  = "model_endpoints.json"
	modelsFileName                          = "models.json"
	modelEndpointCapsFileName               = "model_endpoint_capabilities.json"
	vectorStoresFileName                    = "vector_stores.json"
	secretsFileName                         = "secrets.json"
	credentialsFileName                     = "credentials.json"
	credentialLifecycleIntentFileName       = "lifecycle_intent.json"
	authorizationRevisionFileName           = "authorization_revision.json"
	semanticRulesFileName                   = "rules.json"
	semanticIndexesFileName                 = "indexes.json"
	intelligenceProfilesFileName            = "intelligence_profiles.json"
	credentialGrantsFileName                = "credential_grants.json"
	inferencePoliciesFileName               = "inference_policies.json"
	dirtyQueueFileName                      = "dirty_queue.json"
	ruleStateFileName                       = "rule_state.json"
	searchIndexStateFileName                = "search_index_state.json"
	indexStateFileName                      = "index_state.json"
	policyDecisionsFileName                 = "policy_decisions.json"
	maintenanceDirName                      = "maintenance"
	graphDirtyEventsDirName                 = "dirty"
	graphDirtyEventsFileName                = "graph-dirty-000001.ksem"
	workStateDirName                        = "work"
	workStateFileName                       = "state.json"
	workEventsFileName                      = "work-000001.ksem"
	checkpointsFileName                     = "checkpoints.json"
	maxRetainedDirtyEvents                  = 100000
	maxRetainedDirtyWorkItems               = 100000
	maxWorkLogMutationRecords               = 4096
	maxWorkLogBytes                   int64 = 8 << 20
	maxWorkLogCheckpointBytes               = 256 << 20
	defaultVectorStoreKey                   = "mycel-file"
	defaultVectorStoreName                  = "Mycel embedded file vector store"
)

var defaultVectorStoreID = domainsemantic.VectorStoreID(uuid.MustParse("e9f64137-0c57-5cd2-9486-d20e013a616f"))

type packagesState struct {
	Packages []domainsemantic.InferencePackage `json:"packages"`
}

type modelEndpointsState struct {
	ModelEndpoints []domainsemantic.ModelEndpoint `json:"model_endpoints"`
}

type modelsState struct {
	Models []domainsemantic.InferenceModel `json:"models"`
}

type modelEndpointCapabilitiesState struct {
	Capabilities []domainsemantic.ModelEndpointCapability `json:"capabilities"`
}

type vectorStoresState struct {
	VectorStores []domainsemantic.VectorStoreBackend `json:"vector_stores"`
}

type secretsState struct {
	Secrets []domainsemantic.Secret `json:"secrets"`
}

type credentialsState struct {
	Credentials []domainsemantic.InferenceCredential `json:"credentials"`
}

type authorizationRevisionState struct {
	Revision uint64 `json:"revision"`
}

type semanticRulesState struct {
	Rules []domainsemantic.SemanticGenerationRule `json:"rules"`
}

type semanticIndexesState struct {
	Indexes []domainsemantic.SemanticIndex `json:"indexes"`
}

type intelligenceProfilesState struct {
	Profiles []domainsemantic.IntelligenceProfile `json:"profiles"`
}

type credentialGrantsState struct {
	Grants []domainsemantic.CredentialGrant `json:"grants"`
}

type inferencePoliciesState struct {
	Policies []domainsemantic.InferencePolicy `json:"policies"`
}

type dirtyQueueState struct {
	Items []domainsemantic.SemanticDirtyWorkItem `json:"items"`
}

type maintenanceCheckpointState struct {
	Checkpoints []MaintenanceCheckpoint `json:"checkpoints"`
}

type workLogRecord struct {
	Kind  string                                 `json:"kind"`
	At    time.Time                              `json:"at"`
	Item  domainsemantic.SemanticDirtyWorkItem   `json:"item,omitempty"`
	Items []domainsemantic.SemanticDirtyWorkItem `json:"items,omitempty"`
}

type semanticRuleStatesState struct {
	States []domainsemantic.SemanticRuleState `json:"states"`
}

type semanticSearchIndexStatesState struct {
	States []domainsemantic.SemanticSearchIndexState `json:"states"`
}

type indexStatesState struct {
	States []domainsemantic.SemanticIndexState `json:"states"`
}

type policyDecisionsState struct {
	Decisions []domainsemantic.PolicyDecision `json:"decisions"`
}

type globalManager struct {
	mu                 sync.RWMutex
	metaDir            string
	packages           packagesState
	endpoints          modelEndpointsState
	models             modelsState
	capabilities       modelEndpointCapabilitiesState
	vectorStores       vectorStoresState
	secrets            secretsState
	credentials        credentialsState
	authorization      authorizationRevisionState
	persistFailureHook func(operation, path string) error
}

func (m *globalManager) Init(ctx context.Context, metaDir string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if strings.TrimSpace(metaDir) == "" {
		return fmt.Errorf("%w: metaDir is required", ErrInvalidInput)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.metaDir = metaDir
	if err := os.MkdirAll(filepath.Join(metaDir, inferenceDirName), fsperm.SharedDir); err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Join(metaDir, secretsDirName), fsperm.SharedDir); err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Join(metaDir, credentialsDirName), fsperm.SharedDir); err != nil {
		return err
	}
	if err := loadJSON(m.path(packagesFileName), &m.packages, packagesState{Packages: []domainsemantic.InferencePackage{}}); err != nil {
		return err
	}
	if err := loadJSON(m.path(modelEndpointsFileName), &m.endpoints, modelEndpointsState{ModelEndpoints: []domainsemantic.ModelEndpoint{}}); err != nil {
		return err
	}
	if err := loadJSON(m.path(modelsFileName), &m.models, modelsState{Models: []domainsemantic.InferenceModel{}}); err != nil {
		return err
	}
	if err := loadJSON(m.path(modelEndpointCapsFileName), &m.capabilities, modelEndpointCapabilitiesState{Capabilities: []domainsemantic.ModelEndpointCapability{}}); err != nil {
		return err
	}
	if err := loadJSON(m.path(vectorStoresFileName), &m.vectorStores, vectorStoresState{VectorStores: []domainsemantic.VectorStoreBackend{}}); err != nil {
		return err
	}
	if err := loadJSON(m.path(secretsFileName), &m.secrets, secretsState{Secrets: []domainsemantic.Secret{}}); err != nil {
		return err
	}
	if err := loadJSON(m.path(credentialsFileName), &m.credentials, credentialsState{Credentials: []domainsemantic.InferenceCredential{}}); err != nil {
		return err
	}
	if err := loadJSON(m.path(authorizationRevisionFileName), &m.authorization, authorizationRevisionState{Revision: 1}); err != nil {
		return err
	}
	if m.authorization.Revision == 0 {
		m.authorization.Revision = 1
		if err := persistJSON(m.path(authorizationRevisionFileName), m.authorization); err != nil {
			return err
		}
	}
	_, err := m.recoverCredentialLifecycleLocked(ctx)
	return err
}

// ValidateVectorStoreCatalog checks the authoritative identity and uniqueness
// invariants required for snapshot and backup restore. Live startup deliberately
// does not call this validator so a legacy catalog remains readable for
// UUID-directed remediation.
func ValidateVectorStoreCatalog(stores []domainsemantic.VectorStoreBackend) error {
	ids := make(map[uuid.UUID]struct{}, len(stores))
	keys := make(map[string][]uuid.UUID, len(stores))
	names := make(map[string][]uuid.UUID, len(stores))
	for _, store := range stores {
		if store.ID == uuid.Nil {
			return fmt.Errorf("%w: vector store id is required for restore", ErrInvalidInput)
		}
		if _, exists := ids[store.ID]; exists {
			return fmt.Errorf("%w: duplicate vector store id %s", ErrInvalidInput, store.ID)
		}
		ids[store.ID] = struct{}{}
		key := normalizeKey(store.Key)
		if key == "" {
			return fmt.Errorf("%w: vector store key is required for restore", ErrInvalidInput)
		}
		name := normalizeKey(store.Name)
		if name == "" {
			return fmt.Errorf("%w: vector store name is required for restore", ErrInvalidInput)
		}
		keys[key] = append(keys[key], store.ID)
		names[name] = append(names[name], store.ID)
	}
	for key, conflictingIDs := range keys {
		if len(conflictingIDs) > 1 {
			return NewVectorStoreConflict(VectorStoreConflictKey, key, conflictingIDs, true)
		}
	}
	for name, conflictingIDs := range names {
		if len(conflictingIDs) > 1 {
			return NewVectorStoreConflict(VectorStoreConflictName, name, conflictingIDs, true)
		}
	}
	return nil
}

// ValidatePersistedVectorStoreCatalog validates the optional catalog stored
// beneath a daemon meta directory without creating or modifying any files.
func ValidatePersistedVectorStoreCatalog(metaDir string) error {
	path := filepath.Join(metaDir, inferenceDirName, vectorStoresFileName)
	raw, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	var state vectorStoresState
	if err := json.Unmarshal(raw, &state); err != nil {
		return fmt.Errorf("decode vector-store catalog: %w", err)
	}
	return ValidateVectorStoreCatalog(state.VectorStores)
}

func (m *globalManager) EnsureDefaultVectorStore(ctx context.Context) (domainsemantic.VectorStoreBackend, error) {
	if err := ctx.Err(); err != nil {
		return domainsemantic.VectorStoreBackend{}, err
	}
	m.mu.Lock()
	matches := make([]int, 0, 1)
	for i, existing := range m.vectorStores.VectorStores {
		if normalizeKey(existing.Key) == defaultVectorStoreKey {
			matches = append(matches, i)
		}
	}
	if len(matches) == 1 {
		store := m.vectorStores.VectorStores[matches[0]]
		if store.ID == defaultVectorStoreID {
			m.mu.Unlock()
			return store, nil
		}
		for i, existing := range m.vectorStores.VectorStores {
			if i != matches[0] && existing.ID == defaultVectorStoreID {
				m.mu.Unlock()
				return domainsemantic.VectorStoreBackend{}, NewVectorStoreConflict(VectorStoreConflictKey, defaultVectorStoreKey, []uuid.UUID{uuid.UUID(store.ID), uuid.UUID(defaultVectorStoreID)}, true)
			}
		}
		store.ID = defaultVectorStoreID
		if store.UpdatedAt.IsZero() {
			store.UpdatedAt = time.Now().UTC()
		}
		next := vectorStoresState{VectorStores: append([]domainsemantic.VectorStoreBackend(nil), m.vectorStores.VectorStores...)}
		next.VectorStores[matches[0]] = store
		if err := m.persistLocked(m.path(vectorStoresFileName), next); err != nil {
			m.mu.Unlock()
			return domainsemantic.VectorStoreBackend{}, err
		}
		m.vectorStores = next
		m.mu.Unlock()
		return store, nil
	}
	if len(matches) > 1 {
		ids := make([]uuid.UUID, 0, len(matches))
		for _, index := range matches {
			ids = append(ids, m.vectorStores.VectorStores[index].ID)
		}
		m.mu.Unlock()
		return domainsemantic.VectorStoreBackend{}, NewVectorStoreConflict(VectorStoreConflictKey, defaultVectorStoreKey, ids, true)
	}
	m.mu.Unlock()
	return m.UpsertVectorStore(ctx, domainsemantic.VectorStoreBackend{
		ID:           defaultVectorStoreID,
		Key:          defaultVectorStoreKey,
		Name:         defaultVectorStoreName,
		Type:         domainsemantic.VectorStoreMycelFile,
		Config:       map[string]any{},
		PrivacyClass: domainsemantic.PrivacyClassLocalOnly,
		Enabled:      true,
	})
}

func (m *globalManager) UpsertPackage(ctx context.Context, pkg domainsemantic.InferencePackage) (domainsemantic.InferencePackage, error) {
	if err := validatePackage(ctx, pkg); err != nil {
		return domainsemantic.InferencePackage{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	now := time.Now().UTC()
	pkg.Name = normalizeKey(pkg.Name)
	pkg.Version = strings.TrimSpace(pkg.Version)
	if pkg.ID == uuid.Nil {
		pkg.ID = newID()
	}
	if pkg.InstalledAt.IsZero() {
		pkg.InstalledAt = now
	}
	for i, existing := range m.packages.Packages {
		if normalizeKey(existing.Name) == pkg.Name && strings.TrimSpace(existing.Version) == pkg.Version {
			pkg.ID = existing.ID
			m.packages.Packages[i] = pkg
			return pkg, m.persistLocked(m.path(packagesFileName), m.packages)
		}
	}
	m.packages.Packages = append(m.packages.Packages, pkg)
	return pkg, m.persistLocked(m.path(packagesFileName), m.packages)
}

func (m *globalManager) ListPackages(ctx context.Context) ([]domainsemantic.InferencePackage, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	return append([]domainsemantic.InferencePackage(nil), m.packages.Packages...), nil
}

func (m *globalManager) UpsertModelEndpoint(ctx context.Context, endpoint domainsemantic.ModelEndpoint) (domainsemantic.ModelEndpoint, error) {
	if err := validateModelEndpoint(ctx, endpoint); err != nil {
		return domainsemantic.ModelEndpoint{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	now := time.Now().UTC()
	endpoint.Key = normalizeKey(endpoint.Key)
	if endpoint.Name == "" {
		endpoint.Name = endpoint.Key
	}
	if endpoint.ID == uuid.Nil {
		endpoint.ID = newID()
	}
	if endpoint.CreatedAt.IsZero() {
		endpoint.CreatedAt = now
	}
	if endpoint.UpdatedAt.IsZero() {
		endpoint.UpdatedAt = now
	}
	for i, existing := range m.endpoints.ModelEndpoints {
		if normalizeKey(existing.Key) == endpoint.Key {
			endpoint.ID = existing.ID
			endpoint.CreatedAt = existing.CreatedAt
			for _, credential := range m.credentials.Credentials {
				if credential.ModelEndpointID == endpoint.ID && !endpointSupportsCredentialAuth(endpoint, credential.AuthType) {
					return domainsemantic.ModelEndpoint{}, fmt.Errorf("%w: endpoint auth modes would invalidate credential %s", ErrConflict, credential.ID)
				}
			}
			m.endpoints.ModelEndpoints[i] = endpoint
			return endpoint, m.persistLocked(m.path(modelEndpointsFileName), m.endpoints)
		}
	}
	m.endpoints.ModelEndpoints = append(m.endpoints.ModelEndpoints, endpoint)
	return endpoint, m.persistLocked(m.path(modelEndpointsFileName), m.endpoints)
}

func (m *globalManager) ListModelEndpoints(ctx context.Context) ([]domainsemantic.ModelEndpoint, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	return append([]domainsemantic.ModelEndpoint(nil), m.endpoints.ModelEndpoints...), nil
}

func (m *globalManager) UpsertModel(ctx context.Context, model domainsemantic.InferenceModel) (domainsemantic.InferenceModel, error) {
	if err := validateModel(ctx, model); err != nil {
		return domainsemantic.InferenceModel{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	now := time.Now().UTC()
	model.Key = normalizeKey(model.Key)
	if strings.TrimSpace(model.ModelName) == "" {
		model.ModelName = model.Key
	}
	if model.ID == uuid.Nil {
		model.ID = newID()
	}
	if model.CreatedAt.IsZero() {
		model.CreatedAt = now
	}
	if model.UpdatedAt.IsZero() {
		model.UpdatedAt = now
	}
	for i, existing := range m.models.Models {
		if normalizeKey(existing.Key) == model.Key {
			model.ID = existing.ID
			model.CreatedAt = existing.CreatedAt
			m.models.Models[i] = model
			return model, m.persistLocked(m.path(modelsFileName), m.models)
		}
	}
	m.models.Models = append(m.models.Models, model)
	return model, m.persistLocked(m.path(modelsFileName), m.models)
}

func (m *globalManager) ListModels(ctx context.Context) ([]domainsemantic.InferenceModel, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	return append([]domainsemantic.InferenceModel(nil), m.models.Models...), nil
}

func (m *globalManager) UpsertModelEndpointCapability(ctx context.Context, capability domainsemantic.ModelEndpointCapability) (domainsemantic.ModelEndpointCapability, error) {
	if err := validateCapability(ctx, capability); err != nil {
		return domainsemantic.ModelEndpointCapability{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	now := time.Now().UTC()
	if capability.ID == uuid.Nil {
		capability.ID = newID()
	}
	if capability.CreatedAt.IsZero() {
		capability.CreatedAt = now
	}
	if capability.UpdatedAt.IsZero() {
		capability.UpdatedAt = now
	}
	for i, existing := range m.capabilities.Capabilities {
		if existing.ModelEndpointID == capability.ModelEndpointID && existing.ModelID == capability.ModelID && existing.Operation == capability.Operation {
			capability.ID = existing.ID
			capability.CreatedAt = existing.CreatedAt
			m.capabilities.Capabilities[i] = capability
			return capability, m.persistLocked(m.path(modelEndpointCapsFileName), m.capabilities)
		}
	}
	m.capabilities.Capabilities = append(m.capabilities.Capabilities, capability)
	return capability, m.persistLocked(m.path(modelEndpointCapsFileName), m.capabilities)
}

func (m *globalManager) ListModelEndpointCapabilities(ctx context.Context) ([]domainsemantic.ModelEndpointCapability, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	return append([]domainsemantic.ModelEndpointCapability(nil), m.capabilities.Capabilities...), nil
}

func (m *globalManager) UpsertVectorStore(ctx context.Context, vectorStore domainsemantic.VectorStoreBackend) (domainsemantic.VectorStoreBackend, error) {
	if err := validateVectorStore(ctx, vectorStore); err != nil {
		return domainsemantic.VectorStoreBackend{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()

	now := time.Now().UTC()
	vectorStore.Key = normalizeKey(vectorStore.Key)
	vectorStore.Name = strings.TrimSpace(vectorStore.Name)
	normalizedName := normalizeKey(vectorStore.Name)

	idIndex := -1
	keyMatchIndexes := make([]int, 0, 1)
	for i, existing := range m.vectorStores.VectorStores {
		if vectorStore.ID != uuid.Nil && existing.ID == vectorStore.ID {
			idIndex = i
		}
		if normalizeKey(existing.Key) == vectorStore.Key {
			keyMatchIndexes = append(keyMatchIndexes, i)
		}
	}
	if vectorStore.ID == uuid.Nil {
		if len(keyMatchIndexes) > 1 {
			return domainsemantic.VectorStoreBackend{}, vectorStoreConflictForIndexes(m.vectorStores.VectorStores, VectorStoreConflictKey, vectorStore.Key, keyMatchIndexes, true)
		}
		if len(keyMatchIndexes) == 1 {
			idIndex = keyMatchIndexes[0]
			vectorStore.ID = m.vectorStores.VectorStores[idIndex].ID
		}
	}

	keyConflicts := make([]int, 0, 1)
	nameConflicts := make([]int, 0, 1)
	for i, existing := range m.vectorStores.VectorStores {
		if i == idIndex {
			continue
		}
		if normalizeKey(existing.Key) == vectorStore.Key {
			keyConflicts = append(keyConflicts, i)
		}
		if normalizeKey(existing.Name) == normalizedName {
			nameConflicts = append(nameConflicts, i)
		}
	}
	if len(keyConflicts) > 0 {
		legacy := len(keyConflicts) > 1 || (idIndex >= 0 && normalizeKey(m.vectorStores.VectorStores[idIndex].Key) == vectorStore.Key)
		return domainsemantic.VectorStoreBackend{}, vectorStoreConflictForIndexes(m.vectorStores.VectorStores, VectorStoreConflictKey, vectorStore.Key, keyConflicts, legacy)
	}
	if len(nameConflicts) > 0 {
		legacy := len(nameConflicts) > 1 || (idIndex >= 0 && normalizeKey(m.vectorStores.VectorStores[idIndex].Name) == normalizedName)
		return domainsemantic.VectorStoreBackend{}, vectorStoreConflictForIndexes(m.vectorStores.VectorStores, VectorStoreConflictName, normalizedName, nameConflicts, legacy)
	}

	if idIndex >= 0 {
		existing := m.vectorStores.VectorStores[idIndex]
		vectorStore.ID = existing.ID
		vectorStore.CreatedAt = existing.CreatedAt
		if vectorStore.UpdatedAt.IsZero() {
			vectorStore.UpdatedAt = now
		}
		next := vectorStoresState{VectorStores: append([]domainsemantic.VectorStoreBackend(nil), m.vectorStores.VectorStores...)}
		next.VectorStores[idIndex] = vectorStore
		if err := m.persistLocked(m.path(vectorStoresFileName), next); err != nil {
			return domainsemantic.VectorStoreBackend{}, err
		}
		m.vectorStores = next
		return vectorStore, nil
	}
	if vectorStore.ID == uuid.Nil {
		vectorStore.ID = newID()
	}
	if vectorStore.CreatedAt.IsZero() {
		vectorStore.CreatedAt = now
	}
	if vectorStore.UpdatedAt.IsZero() {
		vectorStore.UpdatedAt = now
	}
	next := vectorStoresState{VectorStores: append([]domainsemantic.VectorStoreBackend(nil), m.vectorStores.VectorStores...)}
	next.VectorStores = append(next.VectorStores, vectorStore)
	if err := m.persistLocked(m.path(vectorStoresFileName), next); err != nil {
		return domainsemantic.VectorStoreBackend{}, err
	}
	m.vectorStores = next
	return vectorStore, nil
}

func vectorStoreConflictForIndexes(stores []domainsemantic.VectorStoreBackend, field VectorStoreConflictField, normalizedValue string, indexes []int, legacy bool) error {
	ids := make([]uuid.UUID, 0, len(indexes))
	for _, index := range indexes {
		ids = append(ids, stores[index].ID)
	}
	return NewVectorStoreConflict(field, normalizedValue, ids, legacy)
}

func (m *globalManager) ListVectorStores(ctx context.Context) ([]domainsemantic.VectorStoreBackend, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	return append([]domainsemantic.VectorStoreBackend(nil), m.vectorStores.VectorStores...), nil
}

func (m *globalManager) UpsertSecret(ctx context.Context, secret domainsemantic.Secret) (domainsemantic.Secret, error) {
	if err := validateSecret(ctx, secret); err != nil {
		return domainsemantic.Secret{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	now := time.Now().UTC()
	if secret.ID == uuid.Nil {
		secret.ID = newID()
	}
	if secret.CreatedAt.IsZero() {
		secret.CreatedAt = now
	}
	if secret.UpdatedAt.IsZero() {
		secret.UpdatedAt = now
	}
	for i, existing := range m.secrets.Secrets {
		if existing.ID == secret.ID {
			secret.CreatedAt = existing.CreatedAt
			m.secrets.Secrets[i] = secret
			return secret, m.persistLocked(m.path(secretsFileName), m.secrets)
		}
	}
	m.secrets.Secrets = append(m.secrets.Secrets, secret)
	return secret, m.persistLocked(m.path(secretsFileName), m.secrets)
}

func (m *globalManager) ListSecrets(ctx context.Context) ([]domainsemantic.Secret, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	return append([]domainsemantic.Secret(nil), m.secrets.Secrets...), nil
}

func (m *globalManager) UpsertCredential(ctx context.Context, credential domainsemantic.InferenceCredential) (domainsemantic.InferenceCredential, error) {
	if err := validateCredential(ctx, credential); err != nil {
		return domainsemantic.InferenceCredential{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	now := time.Now().UTC()
	credential.Key = normalizeKey(credential.Key)
	if credential.Name == "" {
		credential.Name = credential.Key
	}
	if credential.Status == "" {
		credential.Status = domainsemantic.CredentialStatusActive
	}
	if credential.ID == uuid.Nil {
		credential.ID = newID()
	}
	if credential.CreatedAt.IsZero() {
		credential.CreatedAt = now
	}
	if credential.UpdatedAt.IsZero() {
		credential.UpdatedAt = now
	}
	for i, existing := range m.credentials.Credentials {
		if normalizeKey(existing.Key) == credential.Key {
			credential.ID = existing.ID
			credential.CreatedAt = existing.CreatedAt
			m.credentials.Credentials[i] = credential
			return credential, m.persistLocked(m.path(credentialsFileName), m.credentials)
		}
	}
	m.credentials.Credentials = append(m.credentials.Credentials, credential)
	return credential, m.persistLocked(m.path(credentialsFileName), m.credentials)
}

func (m *globalManager) ListCredentials(ctx context.Context) ([]domainsemantic.InferenceCredential, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	return append([]domainsemantic.InferenceCredential(nil), m.credentials.Credentials...), nil
}

func (m *globalManager) DeleteModelEndpoint(ctx context.Context, id domainsemantic.ModelEndpointID) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, credential := range m.credentials.Credentials {
		if credential.ModelEndpointID == id {
			return fmt.Errorf("%w: model endpoint is referenced by credential %s", ErrConflict, credential.ID)
		}
	}
	for i, item := range m.endpoints.ModelEndpoints {
		if item.ID == id {
			m.endpoints.ModelEndpoints = append(m.endpoints.ModelEndpoints[:i], m.endpoints.ModelEndpoints[i+1:]...)
			return m.persistLocked(m.path(modelEndpointsFileName), m.endpoints)
		}
	}
	return ErrNotFound
}

func (m *globalManager) DeleteModel(ctx context.Context, id domainsemantic.InferenceModelID) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	for i, item := range m.models.Models {
		if item.ID == id {
			m.models.Models = append(m.models.Models[:i], m.models.Models[i+1:]...)
			return m.persistLocked(m.path(modelsFileName), m.models)
		}
	}
	return ErrNotFound
}

func (m *globalManager) DeleteModelEndpointCapability(ctx context.Context, id domainsemantic.ModelEndpointCapabilityID) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	for i, item := range m.capabilities.Capabilities {
		if item.ID == id {
			m.capabilities.Capabilities = append(m.capabilities.Capabilities[:i], m.capabilities.Capabilities[i+1:]...)
			return m.persistLocked(m.path(modelEndpointCapsFileName), m.capabilities)
		}
	}
	return ErrNotFound
}

func (m *globalManager) DeleteVectorStore(ctx context.Context, id domainsemantic.VectorStoreID) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	for i, item := range m.vectorStores.VectorStores {
		if item.ID == id {
			next := vectorStoresState{VectorStores: make([]domainsemantic.VectorStoreBackend, 0, len(m.vectorStores.VectorStores)-1)}
			next.VectorStores = append(next.VectorStores, m.vectorStores.VectorStores[:i]...)
			next.VectorStores = append(next.VectorStores, m.vectorStores.VectorStores[i+1:]...)
			if err := m.persistLocked(m.path(vectorStoresFileName), next); err != nil {
				return err
			}
			m.vectorStores = next
			return nil
		}
	}
	return ErrNotFound
}

func (m *globalManager) DeleteSecret(ctx context.Context, id domainsemantic.SecretID) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	for i, item := range m.secrets.Secrets {
		if item.ID == id {
			m.secrets.Secrets = append(m.secrets.Secrets[:i], m.secrets.Secrets[i+1:]...)
			return m.persistLocked(m.path(secretsFileName), m.secrets)
		}
	}
	return ErrNotFound
}

func (m *globalManager) DeleteCredential(ctx context.Context, id domainsemantic.InferenceCredentialID) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	for i, item := range m.credentials.Credentials {
		if item.ID == id {
			m.credentials.Credentials = append(m.credentials.Credentials[:i], m.credentials.Credentials[i+1:]...)
			return m.persistLocked(m.path(credentialsFileName), m.credentials)
		}
	}
	return ErrNotFound
}

func (m *globalManager) path(name string) string {
	switch name {
	case packagesFileName, modelEndpointsFileName, modelsFileName, modelEndpointCapsFileName, vectorStoresFileName, credentialLifecycleIntentFileName:
		return filepath.Join(m.metaDir, inferenceDirName, name)
	case secretsFileName:
		return filepath.Join(m.metaDir, secretsDirName, name)
	case credentialsFileName:
		return filepath.Join(m.metaDir, credentialsDirName, name)
	default:
		return filepath.Join(m.metaDir, name)
	}
}

func (m *globalManager) persistLocked(path string, v any) error {
	if m.persistFailureHook != nil {
		if err := m.persistFailureHook("write", path); err != nil {
			return err
		}
	}
	return persistJSON(path, v)
}

func (m *globalManager) SetCredentialLifecyclePersistenceFaultInjector(inject func(operation, path string) error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.persistFailureHook = inject
}

var spaceManagerLocks sync.Map

func sharedSpaceManagerLock(location string) *sync.RWMutex {
	key, err := filepath.Abs(filepath.Clean(location))
	if err != nil {
		key = filepath.Clean(location)
	}
	lock, _ := spaceManagerLocks.LoadOrStore(key, &sync.RWMutex{})
	return lock.(*sync.RWMutex)
}

type spaceManager struct {
	mu                *sync.RWMutex
	location          string
	spaceID           domainspace.SpaceID
	rules             semanticRulesState
	indexes           semanticIndexesState
	profiles          intelligenceProfilesState
	grants            credentialGrantsState
	policies          inferencePoliciesState
	ruleStates        semanticRuleStatesState
	searchIndexStates semanticSearchIndexStatesState
	indexStates       indexStatesState
	policyDecisions   policyDecisionsState
	authorization     authorizationRevisionState
	persistOverride   func(string, any) error
}

type dirtyWorkKey struct {
	semanticRuleID      domainsemantic.SemanticRuleID
	embeddingBindingKey string
	targetNodeID        graphmodel.NodeID
}

type maintenanceManager struct {
	mu                         sync.RWMutex
	location                   string
	spaceID                    domainspace.SpaceID
	dirtyQueue                 dirtyQueueState
	checkpoints                maintenanceCheckpointState
	dirtyEvents                []domainsemantic.GraphDirtyEvent
	dirtyEventByTxnID          map[uuid.UUID]int
	checkpointByConsumer       map[string]int
	workItemByKey              map[dirtyWorkKey]int
	workLogRecords             int
	workLogMutationRecordLimit int
	workLogByteLimit           int64
}

func (m *spaceManager) Init(ctx context.Context, location string, spaceID domainspace.SpaceID) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if strings.TrimSpace(location) == "" {
		return fmt.Errorf("%w: location is required", ErrInvalidInput)
	}
	if spaceID == uuid.Nil {
		return fmt.Errorf("%w: space_id is required", ErrInvalidInput)
	}
	m.mu = sharedSpaceManagerLock(location)
	m.mu.Lock()
	defer m.mu.Unlock()
	m.location = location
	m.spaceID = spaceID
	if err := os.MkdirAll(location, fsperm.SharedDir); err != nil {
		return err
	}
	if err := loadJSON(m.path(semanticRulesFileName), &m.rules, semanticRulesState{Rules: []domainsemantic.SemanticGenerationRule{}}); err != nil {
		return err
	}
	rulesChanged := false
	for i, rule := range m.rules.Rules {
		normalized := domainsemantic.NormalizeSemanticGenerationRule(rule)
		if !reflect.DeepEqual(rule, normalized) {
			rulesChanged = true
		}
		m.rules.Rules[i] = normalized
	}
	if err := ValidateSemanticRuleCatalog(m.rules.Rules); err != nil {
		return err
	}
	if rulesChanged {
		if err := persistJSON(m.path(semanticRulesFileName), m.rules); err != nil {
			return err
		}
	}
	if err := loadJSON(m.path(semanticIndexesFileName), &m.indexes, semanticIndexesState{Indexes: []domainsemantic.SemanticIndex{}}); err != nil {
		return err
	}
	if err := loadJSON(m.path(intelligenceProfilesFileName), &m.profiles, intelligenceProfilesState{Profiles: []domainsemantic.IntelligenceProfile{}}); err != nil {
		return err
	}
	profilesChanged := false
	for i, profile := range m.profiles.Profiles {
		normalized := domainsemantic.NormalizeIntelligenceProfile(profile)
		if !reflect.DeepEqual(profile, normalized) {
			profilesChanged = true
		}
		m.profiles.Profiles[i] = normalized
	}
	if profilesChanged {
		if err := persistJSON(m.path(intelligenceProfilesFileName), m.profiles); err != nil {
			return err
		}
	}
	if err := loadJSON(m.path(credentialGrantsFileName), &m.grants, credentialGrantsState{Grants: []domainsemantic.CredentialGrant{}}); err != nil {
		return err
	}
	if err := loadJSON(m.path(inferencePoliciesFileName), &m.policies, inferencePoliciesState{Policies: []domainsemantic.InferencePolicy{}}); err != nil {
		return err
	}
	if err := loadJSON(m.path(authorizationRevisionFileName), &m.authorization, authorizationRevisionState{Revision: 1}); err != nil {
		return err
	}
	if m.authorization.Revision == 0 {
		m.authorization.Revision = 1
		if err := persistJSON(m.path(authorizationRevisionFileName), m.authorization); err != nil {
			return err
		}
	}
	if err := loadJSON(m.path(ruleStateFileName), &m.ruleStates, semanticRuleStatesState{States: []domainsemantic.SemanticRuleState{}}); err != nil {
		return err
	}
	if err := loadJSON(m.path(searchIndexStateFileName), &m.searchIndexStates, semanticSearchIndexStatesState{States: []domainsemantic.SemanticSearchIndexState{}}); err != nil {
		return err
	}
	if err := loadJSON(m.path(indexStateFileName), &m.indexStates, indexStatesState{States: []domainsemantic.SemanticIndexState{}}); err != nil {
		return err
	}
	if err := loadJSON(m.path(policyDecisionsFileName), &m.policyDecisions, policyDecisionsState{Decisions: []domainsemantic.PolicyDecision{}}); err != nil {
		return err
	}
	return os.MkdirAll(filepath.Join(location, maintenanceDirName), fsperm.SharedDir)
}

// ValidateSemanticRuleCatalog rejects duplicate non-empty normalized display
// names within a space/domain scope. It intentionally does not infer or repair
// names: rule UUIDs remain authoritative and invalid catalogs fail closed.
func ValidateSemanticRuleCatalog(rules []domainsemantic.SemanticGenerationRule) error {
	type displayNameScope struct {
		spaceID     domainspace.SpaceID
		domainID    graphmodel.DomainID
		displayName string
	}
	seen := make(map[displayNameScope][]uuid.UUID, len(rules))
	for _, rule := range rules {
		displayName := domainsemantic.NormalizeSemanticRuleDisplayName(rule.DisplayName)
		if displayName == "" {
			continue
		}
		scope := displayNameScope{spaceID: rule.SpaceID, domainID: rule.DomainID, displayName: displayName}
		if ids := seen[scope]; len(ids) > 0 {
			return NewSemanticRuleDisplayNameConflict(displayName, append(ids, rule.ID))
		}
		seen[scope] = []uuid.UUID{rule.ID}
	}
	return nil
}

func semanticRuleDisplayNameConflict(rules []domainsemantic.SemanticGenerationRule, candidate domainsemantic.SemanticGenerationRule, self int) error {
	displayName := domainsemantic.NormalizeSemanticRuleDisplayName(candidate.DisplayName)
	if displayName == "" {
		return nil
	}
	ids := make([]uuid.UUID, 0, 1)
	for i, existing := range rules {
		if i == self || existing.SpaceID != candidate.SpaceID || existing.DomainID != candidate.DomainID {
			continue
		}
		if domainsemantic.NormalizeSemanticRuleDisplayName(existing.DisplayName) == displayName {
			ids = append(ids, existing.ID)
		}
	}
	if len(ids) > 0 {
		return NewSemanticRuleDisplayNameConflict(displayName, ids)
	}
	return nil
}

func (m *spaceManager) UpsertSemanticRule(ctx context.Context, rule domainsemantic.SemanticGenerationRule) (domainsemantic.SemanticGenerationRule, error) {
	if err := ctx.Err(); err != nil {
		return domainsemantic.SemanticGenerationRule{}, err
	}
	validation := domainsemantic.ValidateSemanticGenerationRuleForStorage(m.spaceID, rule)
	if !validation.Valid {
		return domainsemantic.SemanticGenerationRule{}, fmt.Errorf("%w: %s", ErrInvalidInput, semanticValidationMessage(validation.Diagnostics))
	}
	rule = validation.Rule
	m.mu.Lock()
	defer m.mu.Unlock()
	var latest semanticRulesState
	if err := loadJSON(m.path(semanticRulesFileName), &latest, semanticRulesState{Rules: []domainsemantic.SemanticGenerationRule{}}); err != nil {
		return domainsemantic.SemanticGenerationRule{}, err
	}
	if err := ValidateSemanticRuleCatalog(latest.Rules); err != nil {
		return domainsemantic.SemanticGenerationRule{}, err
	}
	m.rules = latest
	if err := validateSemanticRuleProfileDependencies(validation.Rule, m.profiles.Profiles); err != nil {
		return domainsemantic.SemanticGenerationRule{}, err
	}
	now := time.Now().UTC()
	if rule.ID == uuid.Nil {
		rule.ID = newID()
	}
	if rule.CreatedAt.IsZero() {
		rule.CreatedAt = now
	}
	if rule.UpdatedAt.IsZero() {
		rule.UpdatedAt = now
	}
	match := -1
	for i, existing := range latest.Rules {
		if existing.ID == rule.ID {
			match = i
			break
		}
	}
	for i, existing := range latest.Rules {
		if existing.SpaceID == rule.SpaceID && existing.DomainID == rule.DomainID && normalizeKey(existing.Key) == rule.Key {
			if match >= 0 && i != match {
				return domainsemantic.SemanticGenerationRule{}, fmt.Errorf("%w: semantic rule key conflicts with existing rule", ErrInvalidInput)
			}
			match = i
			break
		}
	}
	if err := semanticRuleDisplayNameConflict(latest.Rules, rule, match); err != nil {
		return domainsemantic.SemanticGenerationRule{}, err
	}
	next := semanticRulesState{Rules: append([]domainsemantic.SemanticGenerationRule(nil), latest.Rules...)}
	if match >= 0 {
		rule.ID = latest.Rules[match].ID
		rule.CreatedAt = latest.Rules[match].CreatedAt
		next.Rules[match] = rule
	} else {
		next.Rules = append(next.Rules, rule)
	}
	if err := m.persist(m.path(semanticRulesFileName), next); err != nil {
		return domainsemantic.SemanticGenerationRule{}, err
	}
	m.rules = next
	return rule, nil
}

func semanticRuleStateEqual(left, right domainsemantic.SemanticGenerationRule) (bool, error) {
	leftJSON, err := json.Marshal(left)
	if err != nil {
		return false, err
	}
	rightJSON, err := json.Marshal(right)
	if err != nil {
		return false, err
	}
	return string(leftJSON) == string(rightJSON), nil
}

func (m *spaceManager) SetSemanticRuleEnabled(ctx context.Context, expected domainsemantic.SemanticGenerationRule, desired domainsemantic.SemanticGenerationRule) (domainsemantic.SemanticGenerationRule, error) {
	if err := ctx.Err(); err != nil {
		return domainsemantic.SemanticGenerationRule{}, err
	}
	if expected.ID == uuid.Nil || desired.ID != expected.ID {
		return domainsemantic.SemanticGenerationRule{}, fmt.Errorf("%w: matching semantic_rule_id values are required", ErrInvalidInput)
	}
	expected = domainsemantic.NormalizeSemanticGenerationRule(expected)
	validation := domainsemantic.ValidateSemanticGenerationRuleForStorage(m.spaceID, desired)
	if !validation.Valid {
		return domainsemantic.SemanticGenerationRule{}, fmt.Errorf("%w: %s", ErrInvalidInput, semanticValidationMessage(validation.Diagnostics))
	}
	desired = validation.Rule
	expected.UpdatedAt = expected.UpdatedAt.UTC()
	desired.UpdatedAt = desired.UpdatedAt.UTC()
	if expected.UpdatedAt.IsZero() || desired.UpdatedAt.IsZero() || !desired.UpdatedAt.After(expected.UpdatedAt) {
		return domainsemantic.SemanticGenerationRule{}, fmt.Errorf("%w: semantic rule timestamps must advance", ErrInvalidInput)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	var latest semanticRulesState
	if err := loadJSON(m.path(semanticRulesFileName), &latest, semanticRulesState{Rules: []domainsemantic.SemanticGenerationRule{}}); err != nil {
		return domainsemantic.SemanticGenerationRule{}, err
	}
	if err := ValidateSemanticRuleCatalog(latest.Rules); err != nil {
		return domainsemantic.SemanticGenerationRule{}, err
	}
	m.rules = latest
	if err := validateSemanticRuleProfileDependencies(desired, m.profiles.Profiles); err != nil {
		return domainsemantic.SemanticGenerationRule{}, err
	}
	for i, rule := range m.rules.Rules {
		if rule.ID != expected.ID {
			continue
		}
		equal, err := semanticRuleStateEqual(rule, desired)
		if err != nil {
			return domainsemantic.SemanticGenerationRule{}, err
		}
		if equal {
			return rule, nil
		}
		equal, err = semanticRuleStateEqual(rule, expected)
		if err != nil {
			return domainsemantic.SemanticGenerationRule{}, err
		}
		if !equal {
			return domainsemantic.SemanticGenerationRule{}, fmt.Errorf("%w: semantic rule changed since it was read", ErrConflict)
		}
		if err := semanticRuleDisplayNameConflict(m.rules.Rules, desired, i); err != nil {
			return domainsemantic.SemanticGenerationRule{}, err
		}
		m.rules.Rules[i] = desired
		if err := m.persist(m.path(semanticRulesFileName), m.rules); err != nil {
			m.rules.Rules[i] = rule
			return domainsemantic.SemanticGenerationRule{}, err
		}
		return desired, nil
	}
	return domainsemantic.SemanticGenerationRule{}, fmt.Errorf("%w: semantic rule not found", ErrNotFound)
}

func (m *spaceManager) ListSemanticRules(ctx context.Context) ([]domainsemantic.SemanticGenerationRule, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	return append([]domainsemantic.SemanticGenerationRule(nil), m.rules.Rules...), nil
}

func (m *spaceManager) DeleteSemanticRule(ctx context.Context, id domainsemantic.SemanticRuleID, purgeDependents bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if id == uuid.Nil {
		return fmt.Errorf("%w: semantic_rule_id is required", ErrInvalidInput)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.deleteSemanticRuleLocked(id, purgeDependents)
}

func (m *spaceManager) DeleteSemanticRuleConditional(ctx context.Context, expected domainsemantic.SemanticGenerationRule, purgeDependents bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if expected.ID == uuid.Nil || expected.UpdatedAt.IsZero() {
		return fmt.Errorf("%w: semantic rule identity and version are required", ErrInvalidInput)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	var latest semanticRulesState
	if err := loadJSON(m.path(semanticRulesFileName), &latest, semanticRulesState{Rules: []domainsemantic.SemanticGenerationRule{}}); err != nil {
		return err
	}
	m.rules = latest
	for _, current := range m.rules.Rules {
		if current.ID != expected.ID {
			continue
		}
		equal, err := semanticRuleStateEqual(current, expected)
		if err != nil {
			return err
		}
		if !equal {
			return fmt.Errorf("%w: semantic rule changed since it was read", ErrConflict)
		}
		return m.deleteSemanticRuleLocked(expected.ID, purgeDependents)
	}
	return ErrNotFound
}

func (m *spaceManager) persist(path string, value any) error {
	if m.persistOverride != nil {
		return m.persistOverride(path, value)
	}
	return persistJSON(path, value)
}

func (m *spaceManager) deleteSemanticRuleLocked(id domainsemantic.SemanticRuleID, purgeDependents bool) error {
	nextRules := semanticRulesState{Rules: make([]domainsemantic.SemanticGenerationRule, 0, len(m.rules.Rules))}
	found := false
	for _, item := range m.rules.Rules {
		if item.ID == id {
			found = true
			continue
		}
		nextRules.Rules = append(nextRules.Rules, item)
	}
	if !found {
		return ErrNotFound
	}
	if !purgeDependents {
		if err := m.persist(m.path(semanticRulesFileName), nextRules); err != nil {
			return err
		}
		m.rules = nextRules
		return nil
	}
	nextGrants := credentialGrantsState{Grants: make([]domainsemantic.CredentialGrant, 0, len(m.grants.Grants))}
	for _, grant := range m.grants.Grants {
		if !scopeMatchesSemanticRule(grant.Scope, id) {
			nextGrants.Grants = append(nextGrants.Grants, grant)
		}
	}
	nextPolicies := inferencePoliciesState{Policies: make([]domainsemantic.InferencePolicy, 0, len(m.policies.Policies))}
	for _, policy := range m.policies.Policies {
		if !scopeMatchesSemanticRule(policy.Scope, id) {
			nextPolicies.Policies = append(nextPolicies.Policies, policy)
		}
	}
	nextRuleStates := semanticRuleStatesState{States: make([]domainsemantic.SemanticRuleState, 0, len(m.ruleStates.States))}
	for _, state := range m.ruleStates.States {
		if state.SemanticRuleID != id {
			nextRuleStates.States = append(nextRuleStates.States, state)
		}
	}
	nextSearchStates := semanticSearchIndexStatesState{States: make([]domainsemantic.SemanticSearchIndexState, 0, len(m.searchIndexStates.States))}
	for _, state := range m.searchIndexStates.States {
		if state.SemanticRuleID != id {
			nextSearchStates.States = append(nextSearchStates.States, state)
		}
	}
	nextIndexStates := indexStatesState{States: make([]domainsemantic.SemanticIndexState, 0, len(m.indexStates.States))}
	for _, state := range m.indexStates.States {
		if state.SemanticIndexID != domainsemantic.SemanticIndexID(id) && state.SemanticRuleID != id {
			nextIndexStates.States = append(nextIndexStates.States, state)
		}
	}
	nextDecisions := policyDecisionsState{Decisions: make([]domainsemantic.PolicyDecision, 0, len(m.policyDecisions.Decisions))}
	for _, decision := range m.policyDecisions.Decisions {
		if !scopeMatchesSemanticRule(decision.Scope, id) {
			nextDecisions.Decisions = append(nextDecisions.Decisions, decision)
		}
	}
	// Persist idempotent dependent cleanup before deleting the rule that owns
	// the durable transition journal. A partial failure therefore remains
	// discoverable and can be rolled forward after restart.
	for _, item := range []struct {
		path  string
		value any
	}{
		{m.path(credentialGrantsFileName), nextGrants},
		{m.path(inferencePoliciesFileName), nextPolicies},
		{m.path(ruleStateFileName), nextRuleStates},
		{m.path(searchIndexStateFileName), nextSearchStates},
		{m.path(indexStateFileName), nextIndexStates},
		{m.path(policyDecisionsFileName), nextDecisions},
		{m.path(semanticRulesFileName), nextRules},
	} {
		if err := m.persist(item.path, item.value); err != nil {
			return err
		}
	}
	m.grants = nextGrants
	m.policies = nextPolicies
	m.ruleStates = nextRuleStates
	m.searchIndexStates = nextSearchStates
	m.indexStates = nextIndexStates
	m.policyDecisions = nextDecisions
	m.rules = nextRules
	return nil
}

func (m *spaceManager) UpsertSemanticIndex(ctx context.Context, index domainsemantic.SemanticIndex) (domainsemantic.SemanticIndex, error) {
	index.Purpose = domainsemantic.NormalizeSemanticIndexPurpose(index.Purpose)
	if err := validateSemanticIndex(ctx, m.spaceID, index); err != nil {
		return domainsemantic.SemanticIndex{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	now := time.Now().UTC()
	index.Key = normalizeKey(index.Key)
	if index.Name == "" {
		index.Name = index.Key
	}
	if index.ID == uuid.Nil {
		index.ID = newID()
	}
	if index.CreatedAt.IsZero() {
		index.CreatedAt = now
	}
	if index.UpdatedAt.IsZero() {
		index.UpdatedAt = now
	}
	for i, existing := range m.indexes.Indexes {
		if existing.SpaceID == index.SpaceID && existing.DomainID == index.DomainID && normalizeKey(existing.Key) == index.Key {
			index.ID = existing.ID
			index.CreatedAt = existing.CreatedAt
			m.indexes.Indexes[i] = index
			return index, persistJSON(m.path(semanticIndexesFileName), m.indexes)
		}
	}
	m.indexes.Indexes = append(m.indexes.Indexes, index)
	return index, persistJSON(m.path(semanticIndexesFileName), m.indexes)
}

func (m *spaceManager) ListSemanticIndexes(ctx context.Context) ([]domainsemantic.SemanticIndex, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	return append([]domainsemantic.SemanticIndex(nil), m.indexes.Indexes...), nil
}

func (m *spaceManager) UpsertIntelligenceProfile(ctx context.Context, profile domainsemantic.IntelligenceProfile) (domainsemantic.IntelligenceProfile, error) {
	if err := validateIntelligenceProfile(ctx, m.spaceID, profile); err != nil {
		return domainsemantic.IntelligenceProfile{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	now := time.Now().UTC()
	profile = domainsemantic.NormalizeIntelligenceProfile(profile)
	if profile.ID == uuid.Nil {
		profile.ID = newID()
	}
	if profile.CreatedAt.IsZero() {
		profile.CreatedAt = now
	}
	if profile.UpdatedAt.IsZero() {
		profile.UpdatedAt = now
	}
	match := -1
	for i, existing := range m.profiles.Profiles {
		if existing.ID == profile.ID {
			match = i
			break
		}
	}
	for i, existing := range m.profiles.Profiles {
		if existing.SpaceID == profile.SpaceID && normalizeKey(existing.Key) == profile.Key {
			if match >= 0 && i != match {
				return domainsemantic.IntelligenceProfile{}, fmt.Errorf("%w: intelligence profile key conflicts with existing profile", ErrInvalidInput)
			}
			match = i
			break
		}
	}
	if match >= 0 {
		previous := m.profiles.Profiles[match]
		profile.ID = previous.ID
		profile.CreatedAt = previous.CreatedAt
		var latestRules semanticRulesState
		if err := loadJSON(m.path(semanticRulesFileName), &latestRules, semanticRulesState{Rules: []domainsemantic.SemanticGenerationRule{}}); err != nil {
			return domainsemantic.IntelligenceProfile{}, err
		}
		if err := ValidateSemanticRuleCatalog(latestRules.Rules); err != nil {
			return domainsemantic.IntelligenceProfile{}, err
		}
		m.rules = latestRules
		nextProfiles := intelligenceProfilesState{Profiles: append([]domainsemantic.IntelligenceProfile(nil), m.profiles.Profiles...)}
		nextProfiles.Profiles[match] = profile
		for _, rule := range latestRules.Rules {
			if !semanticRuleReferencesProfile(rule, previous) && !semanticRuleReferencesProfile(rule, profile) {
				continue
			}
			if err := validateSemanticRuleProfileDependencies(rule, nextProfiles.Profiles); err != nil {
				return domainsemantic.IntelligenceProfile{}, err
			}
		}
		if err := persistJSON(m.path(intelligenceProfilesFileName), nextProfiles); err != nil {
			return domainsemantic.IntelligenceProfile{}, err
		}
		m.profiles = nextProfiles
		return profile, nil
	}
	next := intelligenceProfilesState{Profiles: append([]domainsemantic.IntelligenceProfile(nil), m.profiles.Profiles...)}
	next.Profiles = append(next.Profiles, profile)
	if err := persistJSON(m.path(intelligenceProfilesFileName), next); err != nil {
		return domainsemantic.IntelligenceProfile{}, err
	}
	m.profiles = next
	return profile, nil
}

func (m *spaceManager) ListIntelligenceProfiles(ctx context.Context) ([]domainsemantic.IntelligenceProfile, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	return append([]domainsemantic.IntelligenceProfile(nil), m.profiles.Profiles...), nil
}

func (m *spaceManager) DeleteIntelligenceProfile(ctx context.Context, id domainsemantic.IntelligenceProfileID) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if id == uuid.Nil {
		return fmt.Errorf("%w: intelligence_profile_id is required", ErrInvalidInput)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	var profile domainsemantic.IntelligenceProfile
	profileIndex := -1
	for i, item := range m.profiles.Profiles {
		if item.ID == id {
			profile = item
			profileIndex = i
			break
		}
	}
	if profileIndex < 0 {
		return ErrNotFound
	}
	var latestRules semanticRulesState
	if err := loadJSON(m.path(semanticRulesFileName), &latestRules, semanticRulesState{Rules: []domainsemantic.SemanticGenerationRule{}}); err != nil {
		return err
	}
	if err := ValidateSemanticRuleCatalog(latestRules.Rules); err != nil {
		return err
	}
	m.rules = latestRules
	for _, rule := range latestRules.Rules {
		if !semanticRuleReferencesProfile(rule, profile) {
			continue
		}
		for _, binding := range rule.Embeddings {
			binding = domainsemantic.NormalizeSemanticEmbeddingBinding(binding)
			if (binding.IntelligenceProfileID != uuid.Nil && binding.IntelligenceProfileID == profile.ID) || (binding.IntelligenceProfileID == uuid.Nil && strings.EqualFold(binding.IntelligenceProfile, profile.Key)) {
				return semanticProfileDeleteDependencyError(rule, profile, binding)
			}
		}
	}
	next := intelligenceProfilesState{Profiles: append([]domainsemantic.IntelligenceProfile(nil), m.profiles.Profiles...)}
	next.Profiles = append(next.Profiles[:profileIndex], next.Profiles[profileIndex+1:]...)
	if err := persistJSON(m.path(intelligenceProfilesFileName), next); err != nil {
		return err
	}
	m.profiles = next
	return nil
}

func (m *spaceManager) UpsertCredentialGrant(ctx context.Context, grant domainsemantic.CredentialGrant) (domainsemantic.CredentialGrant, error) {
	if err := validateGrant(ctx, m.spaceID, grant); err != nil {
		return domainsemantic.CredentialGrant{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if grant.ID == uuid.Nil {
		grant.ID = newID()
	}
	if grant.CreatedAt.IsZero() {
		grant.CreatedAt = time.Now().UTC()
	}
	for i, existing := range m.grants.Grants {
		if existing.ID == grant.ID {
			m.grants.Grants[i] = grant
			return grant, persistJSON(m.path(credentialGrantsFileName), m.grants)
		}
	}
	m.grants.Grants = append(m.grants.Grants, grant)
	return grant, persistJSON(m.path(credentialGrantsFileName), m.grants)
}

func (m *spaceManager) ListCredentialGrants(ctx context.Context) ([]domainsemantic.CredentialGrant, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	return append([]domainsemantic.CredentialGrant(nil), m.grants.Grants...), nil
}

func (m *spaceManager) UpsertInferencePolicy(ctx context.Context, policy domainsemantic.InferencePolicy) (domainsemantic.InferencePolicy, error) {
	if err := validatePolicy(ctx, m.spaceID, policy); err != nil {
		return domainsemantic.InferencePolicy{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if policy.ID == uuid.Nil {
		policy.ID = newID()
	}
	if policy.CreatedAt.IsZero() {
		policy.CreatedAt = time.Now().UTC()
	}
	for i, existing := range m.policies.Policies {
		if existing.ID == policy.ID {
			m.policies.Policies[i] = policy
			return policy, persistJSON(m.path(inferencePoliciesFileName), m.policies)
		}
	}
	m.policies.Policies = append(m.policies.Policies, policy)
	return policy, persistJSON(m.path(inferencePoliciesFileName), m.policies)
}

func (m *spaceManager) ListInferencePolicies(ctx context.Context) ([]domainsemantic.InferencePolicy, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	return append([]domainsemantic.InferencePolicy(nil), m.policies.Policies...), nil
}

func (m *spaceManager) DeleteSemanticIndex(ctx context.Context, id domainsemantic.SemanticIndexID, purgeDependents bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	found := false
	for i, item := range m.indexes.Indexes {
		if item.ID == id {
			m.indexes.Indexes = append(m.indexes.Indexes[:i], m.indexes.Indexes[i+1:]...)
			found = true
			break
		}
	}
	if !found {
		return ErrNotFound
	}
	if purgeDependents {
		grants := m.grants.Grants[:0]
		for _, grant := range m.grants.Grants {
			if !scopeMatchesSemanticRule(grant.Scope, domainsemantic.SemanticRuleID(id)) {
				grants = append(grants, grant)
			}
		}
		m.grants.Grants = grants
		policies := m.policies.Policies[:0]
		for _, policy := range m.policies.Policies {
			if !scopeMatchesSemanticRule(policy.Scope, domainsemantic.SemanticRuleID(id)) {
				policies = append(policies, policy)
			}
		}
		m.policies.Policies = policies
		states := m.indexStates.States[:0]
		for _, state := range m.indexStates.States {
			if state.SemanticIndexID != id && state.SemanticRuleID != domainsemantic.SemanticRuleID(id) {
				states = append(states, state)
			}
		}
		m.indexStates.States = states
		decisions := m.policyDecisions.Decisions[:0]
		for _, decision := range m.policyDecisions.Decisions {
			if !scopeMatchesSemanticRule(decision.Scope, domainsemantic.SemanticRuleID(id)) {
				decisions = append(decisions, decision)
			}
		}
		m.policyDecisions.Decisions = decisions
	}
	if err := persistJSON(m.path(semanticIndexesFileName), m.indexes); err != nil {
		return err
	}
	if purgeDependents {
		if err := persistJSON(m.path(credentialGrantsFileName), m.grants); err != nil {
			return err
		}
		if err := persistJSON(m.path(inferencePoliciesFileName), m.policies); err != nil {
			return err
		}
		if err := persistJSON(m.path(indexStateFileName), m.indexStates); err != nil {
			return err
		}
		if err := persistJSON(m.path(policyDecisionsFileName), m.policyDecisions); err != nil {
			return err
		}
	}
	return nil
}

func (m *spaceManager) DeleteCredentialGrant(ctx context.Context, id domainsemantic.CredentialGrantID) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	for i, item := range m.grants.Grants {
		if item.ID == id {
			m.grants.Grants = append(m.grants.Grants[:i], m.grants.Grants[i+1:]...)
			return persistJSON(m.path(credentialGrantsFileName), m.grants)
		}
	}
	return ErrNotFound
}

func (m *spaceManager) DeleteInferencePolicy(ctx context.Context, id domainsemantic.InferencePolicyID) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	for i, item := range m.policies.Policies {
		if item.ID == id {
			m.policies.Policies = append(m.policies.Policies[:i], m.policies.Policies[i+1:]...)
			return persistJSON(m.path(inferencePoliciesFileName), m.policies)
		}
	}
	return ErrNotFound
}

func (m *maintenanceManager) Init(ctx context.Context, location string, spaceID domainspace.SpaceID) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if strings.TrimSpace(location) == "" {
		return fmt.Errorf("%w: location is required", ErrInvalidInput)
	}
	if spaceID == uuid.Nil {
		return fmt.Errorf("%w: space_id is required", ErrInvalidInput)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.location = location
	m.spaceID = spaceID
	if m.workLogMutationRecordLimit <= 0 {
		m.workLogMutationRecordLimit = maxWorkLogMutationRecords
	}
	if m.workLogByteLimit <= 0 {
		m.workLogByteLimit = maxWorkLogBytes
	}
	if err := os.MkdirAll(filepath.Join(location, graphDirtyEventsDirName), fsperm.SharedDir); err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Join(location, workStateDirName), fsperm.SharedDir); err != nil {
		return err
	}
	if err := loadJSON(m.checkpointsPath(), &m.checkpoints, maintenanceCheckpointState{Checkpoints: []MaintenanceCheckpoint{}}); err != nil {
		return err
	}
	persistRebuiltWork := false
	if err := loadJSON(m.workStatePath(), &m.dirtyQueue, dirtyQueueState{Items: []domainsemantic.SemanticDirtyWorkItem{}}); err != nil {
		m.dirtyQueue = dirtyQueueState{Items: []domainsemantic.SemanticDirtyWorkItem{}}
		persistRebuiltWork = true
	}
	// The append-only work event log is the durable mutation stream for dirty
	// work. Replay it on every load so state.json can act as a compacted
	// snapshot without becoming more authoritative than later log records.
	rebuilt, workLogRecords, err := readWorkItemsFromLog(m.workEventsPath())
	if err != nil {
		return err
	}
	m.workLogRecords = workLogRecords
	if workLogRecords > 0 {
		m.dirtyQueue = dirtyQueueState{Items: rebuilt}
		persistRebuiltWork = true
	}
	events, err := readGraphDirtyEvents(m.graphDirtyEventsPath())
	if err != nil {
		return err
	}
	m.dirtyEvents = events
	for i, item := range m.dirtyQueue.Items {
		m.dirtyQueue.Items[i] = normalizeDirtyWorkItem(item)
	}
	m.rebuildMaintenanceIndexesLocked()
	if persistRebuiltWork {
		if err := persistJSON(m.workStatePath(), m.dirtyQueue); err != nil {
			return err
		}
	}
	workLogSize := int64(0)
	if info, err := os.Stat(m.workEventsPath()); err == nil {
		workLogSize = info.Size()
	} else if !os.IsNotExist(err) {
		return err
	}
	if (m.workLogRecords == 0 && len(m.dirtyQueue.Items) > 0) || m.workLogRecords >= m.workLogMutationRecordLimit || workLogSize > m.workLogByteLimit {
		return m.rewriteWorkLogLocked(m.dirtyQueue.Items)
	}
	return nil
}

func (m *maintenanceManager) rebuildMaintenanceIndexesLocked() {
	m.rebuildDirtyEventIndexLocked()
	m.rebuildCheckpointIndexLocked()
	m.rebuildWorkItemIndexLocked()
}

func (m *maintenanceManager) rebuildDirtyEventIndexLocked() {
	m.dirtyEventByTxnID = map[uuid.UUID]int{}
	for i, event := range m.dirtyEvents {
		if event.TxnID != uuid.Nil {
			m.dirtyEventByTxnID[event.TxnID] = i
		}
	}
}

func (m *maintenanceManager) rebuildCheckpointIndexLocked() {
	m.checkpointByConsumer = map[string]int{}
	for i, checkpoint := range m.checkpoints.Checkpoints {
		consumer := strings.TrimSpace(checkpoint.Consumer)
		if consumer != "" {
			m.checkpointByConsumer[consumer] = i
		}
	}
}

func (m *maintenanceManager) rebuildWorkItemIndexLocked() {
	m.workItemByKey = map[dirtyWorkKey]int{}
	for i, item := range m.dirtyQueue.Items {
		item = normalizeDirtyWorkItem(item)
		m.dirtyQueue.Items[i] = item
		if item.EffectiveSemanticRuleID() != uuid.Nil && item.TargetNodeID != uuid.Nil {
			m.workItemByKey[dirtyWorkKey{semanticRuleID: item.EffectiveSemanticRuleID(), embeddingBindingKey: strings.TrimSpace(item.EmbeddingBindingKey), targetNodeID: item.TargetNodeID}] = i
		}
	}
}

func cloneMaintenanceCheckpointState(in maintenanceCheckpointState) maintenanceCheckpointState {
	return maintenanceCheckpointState{Checkpoints: append([]MaintenanceCheckpoint(nil), in.Checkpoints...)}
}

func (m *maintenanceManager) Close() error { return nil }

func (m *maintenanceManager) AppendGraphDirtyEvent(ctx context.Context, event domainsemantic.GraphDirtyEvent) (domainsemantic.GraphDirtyEvent, error) {
	out, _, err := m.AppendGraphDirtyEventWithTiming(ctx, event)
	return out, err
}

func (m *maintenanceManager) AppendGraphDirtyEventWithTiming(ctx context.Context, event domainsemantic.GraphDirtyEvent) (domainsemantic.GraphDirtyEvent, GraphDirtyEventAppendTiming, error) {
	timing := GraphDirtyEventAppendTiming{}
	traceStart := time.Now()
	stepStart := time.Now()
	if err := ctx.Err(); err != nil {
		timing.Context = time.Since(stepStart)
		timing.Total = time.Since(traceStart)
		return domainsemantic.GraphDirtyEvent{}, timing, err
	}
	timing.Context = time.Since(stepStart)
	if event.TxnID == uuid.Nil || event.SpaceID != m.spaceID {
		timing.Total = time.Since(traceStart)
		return domainsemantic.GraphDirtyEvent{}, timing, fmt.Errorf("%w: txn_id and matching space_id are required", ErrInvalidInput)
	}
	stepStart = time.Now()
	m.mu.Lock()
	timing.WaitLock = time.Since(stepStart)
	defer m.mu.Unlock()
	stepStart = time.Now()
	if idx, ok := m.dirtyEventByTxnID[event.TxnID]; ok && idx >= 0 && idx < len(m.dirtyEvents) {
		timing.Deduplicate = time.Since(stepStart)
		timing.Total = time.Since(traceStart)
		return m.dirtyEvents[idx], timing, nil
	}
	if len(m.dirtyEvents) >= maxRetainedDirtyEvents {
		timing.Deduplicate = time.Since(stepStart)
		timing.Total = time.Since(traceStart)
		return domainsemantic.GraphDirtyEvent{}, timing, fmt.Errorf("semantic dirty-event retention capacity exhausted; analysis required")
	}
	timing.Deduplicate = time.Since(stepStart)
	if event.ID == uuid.Nil {
		event.ID = newID()
	}
	if event.CommittedAt.IsZero() {
		event.CommittedAt = time.Now().UTC()
	}
	stepStart = time.Now()
	if err := os.MkdirAll(filepath.Dir(m.graphDirtyEventsPath()), fsperm.SharedDir); err != nil {
		timing.Mkdir = time.Since(stepStart)
		timing.Total = time.Since(traceStart)
		return domainsemantic.GraphDirtyEvent{}, timing, err
	}
	timing.Mkdir = time.Since(stepStart)
	stepStart = time.Now()
	raw, err := json.Marshal(event)
	if err != nil {
		timing.Marshal = time.Since(stepStart)
		timing.Total = time.Since(traceStart)
		return domainsemantic.GraphDirtyEvent{}, timing, err
	}
	timing.Marshal = time.Since(stepStart)
	stepStart = time.Now()
	f, err := os.OpenFile(m.graphDirtyEventsPath(), os.O_CREATE|os.O_APPEND|os.O_WRONLY, fsperm.PrivateFile)
	if err != nil {
		timing.Open = time.Since(stepStart)
		timing.Total = time.Since(traceStart)
		return domainsemantic.GraphDirtyEvent{}, timing, err
	}
	timing.Open = time.Since(stepStart)
	defer f.Close()
	stepStart = time.Now()
	if _, err := f.Write(append(raw, '\n')); err != nil {
		timing.Write = time.Since(stepStart)
		timing.Total = time.Since(traceStart)
		return domainsemantic.GraphDirtyEvent{}, timing, err
	}
	timing.Write = time.Since(stepStart)
	stepStart = time.Now()
	if err := f.Sync(); err != nil {
		timing.Sync = time.Since(stepStart)
		timing.Total = time.Since(traceStart)
		return domainsemantic.GraphDirtyEvent{}, timing, err
	}
	timing.Sync = time.Since(stepStart)
	stepStart = time.Now()
	m.dirtyEvents = append(m.dirtyEvents, event)
	if m.dirtyEventByTxnID == nil {
		m.dirtyEventByTxnID = map[uuid.UUID]int{}
	}
	m.dirtyEventByTxnID[event.TxnID] = len(m.dirtyEvents) - 1
	timing.MemoryIndex = time.Since(stepStart)
	timing.Total = time.Since(traceStart)
	return event, timing, nil
}

func (m *maintenanceManager) ListGraphDirtyEvents(ctx context.Context) ([]domainsemantic.GraphDirtyEvent, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	return append([]domainsemantic.GraphDirtyEvent(nil), m.dirtyEvents...), nil
}

func (m *maintenanceManager) GetCheckpoint(ctx context.Context, consumer string) (MaintenanceCheckpoint, error) {
	if err := ctx.Err(); err != nil {
		return MaintenanceCheckpoint{}, err
	}
	consumer = strings.TrimSpace(consumer)
	if consumer == "" {
		return MaintenanceCheckpoint{}, fmt.Errorf("%w: consumer is required", ErrInvalidInput)
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	if idx, ok := m.checkpointByConsumer[consumer]; ok && idx >= 0 && idx < len(m.checkpoints.Checkpoints) {
		return m.checkpoints.Checkpoints[idx], nil
	}
	return MaintenanceCheckpoint{Consumer: consumer, SpaceID: m.spaceID}, nil
}

func (m *maintenanceManager) SaveCheckpoint(ctx context.Context, checkpoint MaintenanceCheckpoint) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	checkpoint.Consumer = strings.TrimSpace(checkpoint.Consumer)
	if checkpoint.Consumer == "" || checkpoint.SpaceID != m.spaceID {
		return fmt.Errorf("%w: consumer and matching space_id are required", ErrInvalidInput)
	}
	if checkpoint.UpdatedAt.IsZero() {
		checkpoint.UpdatedAt = time.Now().UTC()
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if idx, ok := m.checkpointByConsumer[checkpoint.Consumer]; ok && idx >= 0 && idx < len(m.checkpoints.Checkpoints) {
		updated := cloneMaintenanceCheckpointState(m.checkpoints)
		updated.Checkpoints[idx] = checkpoint
		if err := persistJSON(m.checkpointsPath(), updated); err != nil {
			return err
		}
		m.checkpoints = updated
		m.rebuildCheckpointIndexLocked()
		return nil
	}
	updated := cloneMaintenanceCheckpointState(m.checkpoints)
	updated.Checkpoints = append(updated.Checkpoints, checkpoint)
	if err := persistJSON(m.checkpointsPath(), updated); err != nil {
		return err
	}
	m.checkpoints = updated
	m.rebuildCheckpointIndexLocked()
	return nil
}

func (m *maintenanceManager) UpsertDirtyWorkItem(ctx context.Context, item domainsemantic.SemanticDirtyWorkItem) (domainsemantic.SemanticDirtyWorkItem, error) {
	if err := ctx.Err(); err != nil {
		return domainsemantic.SemanticDirtyWorkItem{}, err
	}
	if err := m.validateDirtyWorkItem(item); err != nil {
		return domainsemantic.SemanticDirtyWorkItem{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	normalized := normalizeDirtyWorkItem(item)
	key := dirtyWorkKey{semanticRuleID: normalized.EffectiveSemanticRuleID(), embeddingBindingKey: strings.TrimSpace(normalized.EmbeddingBindingKey), targetNodeID: normalized.TargetNodeID}
	if _, exists := m.workItemByKey[key]; !exists && len(m.dirtyQueue.Items) >= maxRetainedDirtyWorkItems {
		return domainsemantic.SemanticDirtyWorkItem{}, fmt.Errorf("semantic dirty-work retention capacity exhausted; analysis required")
	}
	originalItems := append([]domainsemantic.SemanticDirtyWorkItem(nil), m.dirtyQueue.Items...)
	originalIndex := cloneDirtyWorkIndex(m.workItemByKey)
	updated := m.upsertDirtyWorkItemLocked(item, time.Now().UTC())
	if err := m.appendWorkLogRecord("upsert", updated); err != nil {
		m.dirtyQueue.Items = originalItems
		m.workItemByKey = originalIndex
		return domainsemantic.SemanticDirtyWorkItem{}, err
	}
	return updated, nil
}

func (m *maintenanceManager) UpsertDirtyWorkItems(ctx context.Context, items []domainsemantic.SemanticDirtyWorkItem) ([]domainsemantic.SemanticDirtyWorkItem, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(items) == 0 {
		return []domainsemantic.SemanticDirtyWorkItem{}, nil
	}
	for _, item := range items {
		if err := m.validateDirtyWorkItem(item); err != nil {
			return nil, err
		}
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	newKeys := map[dirtyWorkKey]struct{}{}
	for _, item := range items {
		normalized := normalizeDirtyWorkItem(item)
		key := dirtyWorkKey{semanticRuleID: normalized.EffectiveSemanticRuleID(), embeddingBindingKey: strings.TrimSpace(normalized.EmbeddingBindingKey), targetNodeID: normalized.TargetNodeID}
		if _, exists := m.workItemByKey[key]; exists {
			continue
		}
		newKeys[key] = struct{}{}
	}
	if len(m.dirtyQueue.Items)+len(newKeys) > maxRetainedDirtyWorkItems {
		return nil, fmt.Errorf("semantic dirty-work retention capacity exhausted; analysis required")
	}
	originalItems := append([]domainsemantic.SemanticDirtyWorkItem(nil), m.dirtyQueue.Items...)
	originalIndex := cloneDirtyWorkIndex(m.workItemByKey)
	now := time.Now().UTC()
	updated := make([]domainsemantic.SemanticDirtyWorkItem, 0, len(items))
	for _, item := range items {
		updated = append(updated, m.upsertDirtyWorkItemLocked(item, now))
	}
	if err := m.appendWorkLogBatchRecord("upsert_batch", updated); err != nil {
		m.dirtyQueue.Items = originalItems
		m.workItemByKey = originalIndex
		return nil, err
	}
	return updated, nil
}

func (m *maintenanceManager) validateDirtyWorkItem(item domainsemantic.SemanticDirtyWorkItem) error {
	item = normalizeDirtyWorkItem(item)
	if item.EffectiveSemanticRuleID() == uuid.Nil || item.SpaceID != m.spaceID || item.TargetNodeID == uuid.Nil {
		return fmt.Errorf("%w: semantic_rule_id, matching space_id, and target_node_id are required", ErrInvalidInput)
	}
	return nil
}

func (m *maintenanceManager) upsertDirtyWorkItemLocked(item domainsemantic.SemanticDirtyWorkItem, now time.Time) domainsemantic.SemanticDirtyWorkItem {
	item = normalizeDirtyWorkItem(item)
	if item.ID == uuid.Nil {
		item.ID = newID()
	}
	if item.Status == "" {
		item.Status = domainsemantic.SemanticDirtyWorkStatusPending
	}
	if item.Action == "" {
		item.Action = domainsemantic.SemanticDirtyWorkActionRefresh
	}
	if item.CreatedAt.IsZero() {
		item.CreatedAt = now
	}
	if item.Generation <= 0 {
		item.Generation = 1
	}
	if item.Status == domainsemantic.SemanticDirtyWorkStatusPending {
		item.ClaimedBy = ""
		item.ClaimedUntil = nil
		item.CompletedAt = nil
		item.FailedAt = nil
	}
	if item.UpdatedAt.IsZero() {
		item.UpdatedAt = now
	}
	key := dirtyWorkKey{semanticRuleID: item.EffectiveSemanticRuleID(), embeddingBindingKey: strings.TrimSpace(item.EmbeddingBindingKey), targetNodeID: item.TargetNodeID}
	if idx, ok := m.workItemByKey[key]; ok && idx >= 0 && idx < len(m.dirtyQueue.Items) {
		existing := m.dirtyQueue.Items[idx]
		item.ID = existing.ID
		item.CreatedAt = existing.CreatedAt
		item.Generation = existing.Generation + 1
		if item.Generation <= 0 {
			item.Generation = 1
		}
		if existing.Status != domainsemantic.SemanticDirtyWorkStatusComplete && existing.FirstGraphRevision != 0 && (item.FirstGraphRevision == 0 || existing.FirstGraphRevision < item.FirstGraphRevision) {
			item.FirstGraphRevision = existing.FirstGraphRevision
		}
		item.SourceTxnIDs = mergeTxnIDs(existing.SourceTxnIDs, item.SourceTxnIDs)
		m.dirtyQueue.Items[idx] = item
		return item
	}
	m.dirtyQueue.Items = append(m.dirtyQueue.Items, item)
	if m.workItemByKey == nil {
		m.workItemByKey = map[dirtyWorkKey]int{}
	}
	m.workItemByKey[key] = len(m.dirtyQueue.Items) - 1
	return item
}

func cloneDirtyWorkIndex(in map[dirtyWorkKey]int) map[dirtyWorkKey]int {
	out := make(map[dirtyWorkKey]int, len(in))
	for key, value := range in {
		out[key] = value
	}
	return out
}

func (m *maintenanceManager) ListDirtyWorkItems(ctx context.Context) ([]domainsemantic.SemanticDirtyWorkItem, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	return append([]domainsemantic.SemanticDirtyWorkItem(nil), m.dirtyQueue.Items...), nil
}

func (m *maintenanceManager) WouldCompactHistoryChange(ctx context.Context, in CompactHistoryInput) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	retainedEvents, retainedWork, err := compactMaintenanceHistory(m.dirtyEvents, m.dirtyQueue.Items, in)
	if err != nil {
		// Preserve the existing replicated rejection path for capacity failures;
		// a preflight must never turn a deterministic Raft rejection into success.
		return true, nil
	}
	// A multi-record work log still needs its checkpoint rewrite even when its
	// materialized items are unchanged.
	workLogNeedsCheckpoint := (m.workLogRecords == 0 && len(m.dirtyQueue.Items) > 0) || m.workLogRecords > 1
	return !sameMaintenanceEvents(m.dirtyEvents, retainedEvents) || !sameMaintenanceWork(m.dirtyQueue.Items, retainedWork) || workLogNeedsCheckpoint, nil
}

func (m *maintenanceManager) CompactHistory(ctx context.Context, in CompactHistoryInput) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	retainedEvents, retainedWork, err := compactMaintenanceHistory(m.dirtyEvents, m.dirtyQueue.Items, in)
	if err != nil {
		return err
	}
	// Avoid rewriting unchanged state on every analyzer pass. A multi-record
	// append-only work log remains a real compaction target even if its current
	// materialized items are unchanged.
	workLogNeedsCheckpoint := (m.workLogRecords == 0 && len(m.dirtyQueue.Items) > 0) || m.workLogRecords > 1
	if sameMaintenanceEvents(m.dirtyEvents, retainedEvents) && sameMaintenanceWork(m.dirtyQueue.Items, retainedWork) && !workLogNeedsCheckpoint {
		return nil
	}
	eventBytes := make([]byte, 0)
	for _, event := range retainedEvents {
		raw, err := json.Marshal(event)
		if err != nil {
			return err
		}
		eventBytes = append(eventBytes, raw...)
		eventBytes = append(eventBytes, '\n')
	}
	if err := filestore.WriteFileAtomic(m.graphDirtyEventsPath(), eventBytes, fsperm.PrivateFile); err != nil {
		return err
	}
	if err := m.rewriteWorkLogLocked(retainedWork); err != nil {
		return err
	}
	if err := persistJSON(m.workStatePath(), dirtyQueueState{Items: retainedWork}); err != nil {
		return err
	}
	m.dirtyEvents = retainedEvents
	m.dirtyQueue = dirtyQueueState{Items: retainedWork}
	m.rebuildDirtyEventIndexLocked()
	m.rebuildWorkItemIndexLocked()
	return nil
}

func compactMaintenanceHistory(events []domainsemantic.GraphDirtyEvent, workItems []domainsemantic.SemanticDirtyWorkItem, in CompactHistoryInput) ([]domainsemantic.GraphDirtyEvent, []domainsemantic.SemanticDirtyWorkItem, error) {
	maxEvents := in.MaxRetainedEvents
	if maxEvents <= 0 || maxEvents > maxRetainedDirtyEvents {
		maxEvents = maxRetainedDirtyEvents
	}
	maxCompleted := in.MaxRetainedCompletedWork
	if maxCompleted < 0 {
		maxCompleted = 0
	}
	frontierByDomain := map[graphmodel.DomainID]uint64{}
	for _, consumer := range in.Consumers {
		if consumer.DomainID == uuid.Nil {
			continue
		}
		frontier, ok := frontierByDomain[consumer.DomainID]
		if !ok || consumer.LastGraphRevision < frontier {
			frontierByDomain[consumer.DomainID] = consumer.LastGraphRevision
		}
	}
	latestByDomain := map[graphmodel.DomainID]domainsemantic.GraphDirtyEventID{}
	for _, event := range events {
		for _, domainID := range event.DomainIDs {
			latestByDomain[domainID] = event.ID
		}
	}
	retainedEvents := make([]domainsemantic.GraphDirtyEvent, 0, min(len(events), maxEvents))
	for _, event := range events {
		processed := true
		keepLatest := false
		for _, domainID := range event.DomainIDs {
			if latestByDomain[domainID] == event.ID {
				keepLatest = true
			}
			if frontier, ok := frontierByDomain[domainID]; ok && event.GraphRevision > frontier {
				processed = false
			}
		}
		if !processed || keepLatest {
			retainedEvents = append(retainedEvents, event)
		}
	}
	if len(retainedEvents) > maxEvents {
		return nil, nil, fmt.Errorf("semantic dirty-event retention capacity exhausted; analysis required")
	}
	completedToDrop := 0
	for _, item := range workItems {
		if item.Status == domainsemantic.SemanticDirtyWorkStatusComplete {
			completedToDrop++
		}
	}
	if completedToDrop > maxCompleted {
		completedToDrop -= maxCompleted
	} else {
		completedToDrop = 0
	}
	retainedWork := make([]domainsemantic.SemanticDirtyWorkItem, 0, len(workItems)-completedToDrop)
	for _, item := range workItems {
		if item.Status == domainsemantic.SemanticDirtyWorkStatusComplete && completedToDrop > 0 {
			completedToDrop--
			continue
		}
		retainedWork = append(retainedWork, item)
	}
	return retainedEvents, retainedWork, nil
}

func sameMaintenanceEvents(left, right []domainsemantic.GraphDirtyEvent) bool {
	if len(left) != len(right) {
		return false
	}
	for index := range left {
		if !reflect.DeepEqual(left[index], right[index]) {
			return false
		}
	}
	return true
}

func sameMaintenanceWork(left, right []domainsemantic.SemanticDirtyWorkItem) bool {
	if len(left) != len(right) {
		return false
	}
	for index := range left {
		if !reflect.DeepEqual(left[index], right[index]) {
			return false
		}
	}
	return true
}

func (m *maintenanceManager) ClaimReadyWork(ctx context.Context, in ClaimReadyWorkInput) ([]domainsemantic.SemanticDirtyWorkItem, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	now := in.Now
	if now.IsZero() {
		now = time.Now().UTC()
	}
	lease := in.LeaseDuration
	if lease <= 0 {
		lease = time.Minute
	}
	limit := in.Limit
	if limit <= 0 {
		limit = 1
	}
	claimedBy := strings.TrimSpace(in.ClaimedBy)
	if claimedBy == "" {
		claimedBy = "semantic-worker"
	}
	claimedUntil := now.Add(lease)
	m.mu.Lock()
	defer m.mu.Unlock()
	claimed := []domainsemantic.SemanticDirtyWorkItem{}
	for i := range m.dirtyQueue.Items {
		if len(claimed) >= limit {
			break
		}
		item := m.dirtyQueue.Items[i]
		if !workItemReady(item, now) {
			continue
		}
		if item.Generation <= 0 {
			item.Generation = 1
		}
		item.Status = domainsemantic.SemanticDirtyWorkStatusRunning
		item.Attempts++
		item.ClaimedBy = claimedBy
		item.ClaimedUntil = &claimedUntil
		item.UpdatedAt = now
		if err := m.appendWorkLogRecord("claim", item); err != nil {
			return nil, err
		}
		m.dirtyQueue.Items[i] = item
		claimed = append(claimed, item)
	}
	if len(claimed) == 0 {
		return []domainsemantic.SemanticDirtyWorkItem{}, nil
	}
	return claimed, nil
}

func (m *maintenanceManager) CompleteWork(ctx context.Context, id uuid.UUID, result WorkResult) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if id == uuid.Nil {
		return fmt.Errorf("%w: work item id is required", ErrInvalidInput)
	}
	now := result.CompletedAt
	if now.IsZero() {
		now = time.Now().UTC()
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	for i, item := range m.dirtyQueue.Items {
		if item.ID != id {
			continue
		}
		if result.Generation > 0 && item.Generation != result.Generation {
			return nil
		}
		if workItemTerminal(item.Status) {
			return nil
		}
		item.Status = domainsemantic.SemanticDirtyWorkStatusComplete
		item.ClaimedBy = ""
		item.ClaimedUntil = nil
		item.LastError = ""
		item.LastErrorCategory = ""
		item.CompletedAt = &now
		item.FailedAt = nil
		item.UpdatedAt = now
		if err := m.appendWorkLogRecord("complete", item); err != nil {
			return err
		}
		m.dirtyQueue.Items[i] = item
		return nil
	}
	return nil
}

func (m *maintenanceManager) FailWork(ctx context.Context, id uuid.UUID, failure WorkFailure) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if id == uuid.Nil {
		return fmt.Errorf("%w: work item id is required", ErrInvalidInput)
	}
	now := failure.FailedAt
	if now.IsZero() {
		now = time.Now().UTC()
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	for i, item := range m.dirtyQueue.Items {
		if item.ID != id {
			continue
		}
		if failure.Generation > 0 && item.Generation != failure.Generation {
			return nil
		}
		if workItemTerminal(item.Status) {
			return nil
		}
		if failure.Retryable {
			item.Status = domainsemantic.SemanticDirtyWorkStatusPending
			item.EarliestRunAt = failure.NextRunAt
		} else {
			item.Status = domainsemantic.SemanticDirtyWorkStatusFailed
		}
		item.ClaimedBy = ""
		item.ClaimedUntil = nil
		item.LastError = failure.Message
		item.LastErrorCategory = failure.Category
		item.FailedAt = &now
		item.CompletedAt = nil
		item.UpdatedAt = now
		if err := m.appendWorkLogRecord("fail", item); err != nil {
			return err
		}
		m.dirtyQueue.Items[i] = item
		return nil
	}
	return nil
}

func workItemTerminal(status domainsemantic.SemanticDirtyWorkStatus) bool {
	return status == domainsemantic.SemanticDirtyWorkStatusComplete || status == domainsemantic.SemanticDirtyWorkStatusFailed || status == domainsemantic.SemanticDirtyWorkStatusCancelled
}

// HasReadyWorkToClaim reports whether a claim at now could change durable work state.
// It shares the exact eligibility predicate used by ClaimReadyWork so callers can
// avoid proposing an empty Raft claim without duplicating lease/retry semantics.
func HasReadyWorkToClaim(items []domainsemantic.SemanticDirtyWorkItem, now time.Time) bool {
	if now.IsZero() {
		now = time.Now().UTC()
	}
	for _, item := range items {
		if workItemReady(item, now) {
			return true
		}
	}
	return false
}

func workItemReady(item domainsemantic.SemanticDirtyWorkItem, now time.Time) bool {
	if item.Status == domainsemantic.SemanticDirtyWorkStatusPending {
		return item.EarliestRunAt == nil || !item.EarliestRunAt.After(now)
	}
	if item.Status == domainsemantic.SemanticDirtyWorkStatusRunning && item.ClaimedUntil != nil && item.ClaimedUntil.Before(now) {
		return item.EarliestRunAt == nil || !item.EarliestRunAt.After(now)
	}
	return false
}

func (m *spaceManager) UpsertSemanticRuleState(ctx context.Context, state domainsemantic.SemanticRuleState) (domainsemantic.SemanticRuleState, error) {
	if err := ctx.Err(); err != nil {
		return domainsemantic.SemanticRuleState{}, err
	}
	if state.SemanticRuleID == uuid.Nil {
		return domainsemantic.SemanticRuleState{}, fmt.Errorf("%w: semantic_rule_id is required", ErrInvalidInput)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if state.UpdatedAt.IsZero() {
		state.UpdatedAt = time.Now().UTC()
	}
	for i, existing := range m.ruleStates.States {
		if existing.SemanticRuleID == state.SemanticRuleID {
			m.ruleStates.States[i] = state
			return state, persistJSON(m.path(ruleStateFileName), m.ruleStates)
		}
	}
	m.ruleStates.States = append(m.ruleStates.States, state)
	return state, persistJSON(m.path(ruleStateFileName), m.ruleStates)
}

func (m *spaceManager) ListSemanticRuleStates(ctx context.Context) ([]domainsemantic.SemanticRuleState, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	return append([]domainsemantic.SemanticRuleState(nil), m.ruleStates.States...), nil
}

func (m *spaceManager) UpsertSearchIndexState(ctx context.Context, state domainsemantic.SemanticSearchIndexState) (domainsemantic.SemanticSearchIndexState, error) {
	if err := ctx.Err(); err != nil {
		return domainsemantic.SemanticSearchIndexState{}, err
	}
	if state.SemanticRuleID == uuid.Nil || strings.TrimSpace(state.EmbeddingBindingKey) == "" {
		return domainsemantic.SemanticSearchIndexState{}, fmt.Errorf("%w: semantic_rule_id and embedding_binding_key are required", ErrInvalidInput)
	}
	state.EmbeddingBindingKey = strings.TrimSpace(state.EmbeddingBindingKey)
	m.mu.Lock()
	defer m.mu.Unlock()
	if state.ID == uuid.Nil {
		state.ID = newID()
	}
	if state.UpdatedAt.IsZero() {
		state.UpdatedAt = time.Now().UTC()
	}
	for i, existing := range m.searchIndexStates.States {
		if existing.SemanticRuleID == state.SemanticRuleID && strings.TrimSpace(existing.EmbeddingBindingKey) == state.EmbeddingBindingKey {
			state.ID = existing.ID
			m.searchIndexStates.States[i] = state
			return state, persistJSON(m.path(searchIndexStateFileName), m.searchIndexStates)
		}
	}
	m.searchIndexStates.States = append(m.searchIndexStates.States, state)
	return state, persistJSON(m.path(searchIndexStateFileName), m.searchIndexStates)
}

func (m *spaceManager) ListSearchIndexStates(ctx context.Context) ([]domainsemantic.SemanticSearchIndexState, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	return append([]domainsemantic.SemanticSearchIndexState(nil), m.searchIndexStates.States...), nil
}

func (m *spaceManager) UpsertIndexState(ctx context.Context, state domainsemantic.SemanticIndexState) (domainsemantic.SemanticIndexState, error) {
	if err := ctx.Err(); err != nil {
		return domainsemantic.SemanticIndexState{}, err
	}
	if state.SemanticRuleID == uuid.Nil {
		state.SemanticRuleID = domainsemantic.SemanticRuleID(state.SemanticIndexID)
	}
	if state.SemanticIndexID == uuid.Nil {
		state.SemanticIndexID = domainsemantic.SemanticIndexID(state.SemanticRuleID)
	}
	if state.SemanticIndexID == uuid.Nil {
		return domainsemantic.SemanticIndexState{}, fmt.Errorf("%w: semantic_index_id is required", ErrInvalidInput)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if state.UpdatedAt.IsZero() {
		state.UpdatedAt = time.Now().UTC()
	}
	for i, existing := range m.indexStates.States {
		if existing.SemanticIndexID == state.SemanticIndexID {
			m.indexStates.States[i] = state
			return state, persistJSON(m.path(indexStateFileName), m.indexStates)
		}
	}
	m.indexStates.States = append(m.indexStates.States, state)
	return state, persistJSON(m.path(indexStateFileName), m.indexStates)
}

func (m *spaceManager) ListIndexStates(ctx context.Context) ([]domainsemantic.SemanticIndexState, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	return append([]domainsemantic.SemanticIndexState(nil), m.indexStates.States...), nil
}

func (m *spaceManager) UpsertPolicyDecision(ctx context.Context, decision domainsemantic.PolicyDecision) (domainsemantic.PolicyDecision, error) {
	if err := ctx.Err(); err != nil {
		return domainsemantic.PolicyDecision{}, err
	}
	if decision.ID == uuid.Nil {
		decision.ID = newID()
	}
	if decision.CreatedAt.IsZero() {
		decision.CreatedAt = time.Now().UTC()
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	for i, existing := range m.policyDecisions.Decisions {
		if existing.ID == decision.ID {
			m.policyDecisions.Decisions[i] = decision
			return decision, persistJSON(m.path(policyDecisionsFileName), m.policyDecisions)
		}
	}
	m.policyDecisions.Decisions = append(m.policyDecisions.Decisions, decision)
	return decision, persistJSON(m.path(policyDecisionsFileName), m.policyDecisions)
}

func (m *spaceManager) ListPolicyDecisions(ctx context.Context) ([]domainsemantic.PolicyDecision, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	return append([]domainsemantic.PolicyDecision(nil), m.policyDecisions.Decisions...), nil
}

func (m *maintenanceManager) graphDirtyEventsPath() string {
	return filepath.Join(m.location, graphDirtyEventsDirName, graphDirtyEventsFileName)
}

func (m *maintenanceManager) workStatePath() string {
	return filepath.Join(m.location, workStateDirName, workStateFileName)
}

func (m *maintenanceManager) workEventsPath() string {
	return filepath.Join(m.location, workStateDirName, workEventsFileName)
}

func (m *maintenanceManager) checkpointsPath() string {
	return filepath.Join(m.location, checkpointsFileName)
}

func (m *maintenanceManager) appendWorkLogRecord(kind string, item domainsemantic.SemanticDirtyWorkItem) error {
	return m.appendWorkLog(workLogRecord{Kind: kind, At: deterministicWorkLogTime(item), Item: item})
}

func (m *maintenanceManager) appendWorkLogBatchRecord(kind string, items []domainsemantic.SemanticDirtyWorkItem) error {
	if len(items) == 0 {
		return nil
	}
	at := time.Unix(0, 0).UTC()
	for _, item := range items {
		if candidate := deterministicWorkLogTime(item); candidate.After(at) {
			at = candidate
		}
	}
	return m.appendWorkLog(workLogRecord{Kind: kind, At: at, Items: append([]domainsemantic.SemanticDirtyWorkItem(nil), items...)})
}

func deterministicWorkLogTime(item domainsemantic.SemanticDirtyWorkItem) time.Time {
	if !item.UpdatedAt.IsZero() {
		return item.UpdatedAt.UTC()
	}
	if !item.CreatedAt.IsZero() {
		return item.CreatedAt.UTC()
	}
	return time.Unix(0, 0).UTC()
}

func (m *maintenanceManager) appendWorkLog(record workLogRecord) error {
	raw, err := json.Marshal(record)
	if err != nil {
		return err
	}
	raw = append(raw, '\n')
	currentBytes := int64(0)
	if info, err := os.Stat(m.workEventsPath()); err == nil {
		currentBytes = info.Size()
	} else if !os.IsNotExist(err) {
		return err
	}
	if m.workLogRecords >= m.workLogMutationRecordLimit || currentBytes+int64(len(raw)) > m.workLogByteLimit {
		prospective := applyWorkLogRecord(m.dirtyQueue.Items, record)
		return m.rewriteWorkLogLocked(prospective)
	}
	f, err := os.OpenFile(m.workEventsPath(), os.O_CREATE|os.O_APPEND|os.O_WRONLY, fsperm.PrivateFile)
	if err != nil {
		return err
	}
	defer f.Close()
	if _, err := f.Write(raw); err != nil {
		return err
	}
	if err := f.Sync(); err != nil {
		return err
	}
	m.workLogRecords++
	return nil
}

func (m *maintenanceManager) rewriteWorkLogLocked(items []domainsemantic.SemanticDirtyWorkItem) error {
	record := workLogRecord{Kind: "checkpoint", Items: append([]domainsemantic.SemanticDirtyWorkItem(nil), items...)}
	raw, err := json.Marshal(record)
	if err != nil {
		return err
	}
	raw = append(raw, '\n')
	if len(raw) > maxWorkLogCheckpointBytes {
		return fmt.Errorf("semantic dirty-work checkpoint exceeds hard byte capacity")
	}
	if err := filestore.WriteFileAtomic(m.workEventsPath(), raw, fsperm.PrivateFile); err != nil {
		return err
	}
	m.workLogRecords = 1
	return nil
}

func applyWorkLogRecord(existing []domainsemantic.SemanticDirtyWorkItem, record workLogRecord) []domainsemantic.SemanticDirtyWorkItem {
	items := append([]domainsemantic.SemanticDirtyWorkItem(nil), existing...)
	index := make(map[uuid.UUID]int, len(items))
	for i, item := range items {
		index[item.ID] = i
	}
	loggedItems := []domainsemantic.SemanticDirtyWorkItem{record.Item}
	if len(record.Items) > 0 {
		loggedItems = record.Items
	}
	for _, item := range loggedItems {
		item = normalizeDirtyWorkItem(item)
		if item.ID == uuid.Nil {
			continue
		}
		if pos, ok := index[item.ID]; ok {
			items[pos] = item
			continue
		}
		index[item.ID] = len(items)
		items = append(items, item)
	}
	return items
}

func (m *spaceManager) path(name string) string { return filepath.Join(m.location, name) }

func readGraphDirtyEvents(path string) ([]domainsemantic.GraphDirtyEvent, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return []domainsemantic.GraphDirtyEvent{}, nil
		}
		return nil, err
	}
	out := []domainsemantic.GraphDirtyEvent{}
	for _, line := range strings.Split(strings.TrimSpace(string(raw)), "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		var event domainsemantic.GraphDirtyEvent
		if err := json.Unmarshal([]byte(line), &event); err != nil {
			return nil, err
		}
		out = append(out, event)
	}
	return out, nil
}

func readWorkItemsFromLog(path string) ([]domainsemantic.SemanticDirtyWorkItem, int, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return []domainsemantic.SemanticDirtyWorkItem{}, 0, nil
		}
		return nil, 0, err
	}
	items := []domainsemantic.SemanticDirtyWorkItem{}
	records := 0
	for _, line := range strings.Split(strings.TrimSpace(string(raw)), "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		var record workLogRecord
		if err := json.Unmarshal([]byte(line), &record); err != nil {
			return nil, 0, err
		}
		records++
		if record.Kind == "checkpoint" {
			items = append([]domainsemantic.SemanticDirtyWorkItem(nil), record.Items...)
			continue
		}
		items = applyWorkLogRecord(items, record)
	}
	return items, records, nil
}

func mergeTxnIDs(a, b []uuid.UUID) []uuid.UUID {
	seen := map[uuid.UUID]bool{}
	out := []uuid.UUID{}
	for _, id := range append(append([]uuid.UUID{}, a...), b...) {
		if id == uuid.Nil || seen[id] {
			continue
		}
		seen[id] = true
		out = append(out, id)
	}
	return out
}

func loadJSON[T any](path string, target *T, empty T) error {
	if _, err := os.Stat(path); err != nil {
		if os.IsNotExist(err) {
			*target = empty
			return persistJSON(path, empty)
		}
		return err
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	if strings.TrimSpace(string(raw)) == "" {
		*target = empty
		return nil
	}
	return json.Unmarshal(raw, target)
}

func persistJSON(path string, v any) error {
	raw, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	raw = append(raw, '\n')
	return filestore.WriteFileAtomic(path, raw, fsperm.PrivateFile)
}

func newID() uuid.UUID {
	id, err := uuid.NewV7()
	if err == nil {
		return id
	}
	return uuid.New()
}

func normalizeKey(value string) string { return strings.ToLower(strings.TrimSpace(value)) }

func validatePackage(ctx context.Context, pkg domainsemantic.InferencePackage) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if strings.TrimSpace(pkg.Name) == "" {
		return fmt.Errorf("%w: package name is required", ErrInvalidInput)
	}
	if strings.TrimSpace(pkg.Version) == "" {
		return fmt.Errorf("%w: package version is required", ErrInvalidInput)
	}
	return nil
}

func validateModelEndpoint(ctx context.Context, endpoint domainsemantic.ModelEndpoint) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if strings.TrimSpace(endpoint.Key) == "" {
		return fmt.Errorf("%w: model endpoint key is required", ErrInvalidInput)
	}
	if endpoint.ConnectorType == "" {
		return fmt.Errorf("%w: connector_type is required", ErrInvalidInput)
	}
	if endpoint.PrivacyClass == "" {
		return fmt.Errorf("%w: privacy_class is required", ErrInvalidInput)
	}
	return nil
}

func validateModel(ctx context.Context, model domainsemantic.InferenceModel) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if strings.TrimSpace(model.Key) == "" {
		return fmt.Errorf("%w: model key is required", ErrInvalidInput)
	}
	if model.Kind == "" {
		return fmt.Errorf("%w: model kind is required", ErrInvalidInput)
	}
	if model.Kind == domainsemantic.ModelKindEmbedding {
		if model.Dimensions <= 0 {
			return fmt.Errorf("%w: embedding dimensions must be positive", ErrInvalidInput)
		}
		if strings.TrimSpace(model.VectorSpaceKey) == "" {
			return fmt.Errorf("%w: vector_space_key is required for embedding models", ErrInvalidInput)
		}
	}
	return nil
}

func validateCapability(ctx context.Context, capability domainsemantic.ModelEndpointCapability) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if capability.ModelEndpointID == uuid.Nil {
		return fmt.Errorf("%w: model_endpoint_id is required", ErrInvalidInput)
	}
	if capability.ModelID == uuid.Nil {
		return fmt.Errorf("%w: model_id is required", ErrInvalidInput)
	}
	if capability.Operation == "" {
		return fmt.Errorf("%w: operation is required", ErrInvalidInput)
	}
	return nil
}

func validateVectorStore(ctx context.Context, vectorStore domainsemantic.VectorStoreBackend) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if strings.TrimSpace(vectorStore.Key) == "" {
		return fmt.Errorf("%w: vector store key is required", ErrInvalidInput)
	}
	if strings.TrimSpace(vectorStore.Name) == "" {
		return fmt.Errorf("%w: vector store name is required", ErrInvalidInput)
	}
	if vectorStore.Type == "" {
		return fmt.Errorf("%w: vector store type is required", ErrInvalidInput)
	}
	if vectorStore.PrivacyClass == "" {
		return fmt.Errorf("%w: privacy_class is required", ErrInvalidInput)
	}
	return nil
}

func validateSecret(ctx context.Context, secret domainsemantic.Secret) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if secret.OwnerType == "" {
		return fmt.Errorf("%w: owner_type is required", ErrInvalidInput)
	}
	if strings.TrimSpace(secret.OwnerID) == "" {
		return fmt.Errorf("%w: owner_id is required", ErrInvalidInput)
	}
	if secret.Kind == "" {
		return fmt.Errorf("%w: secret kind is required", ErrInvalidInput)
	}
	if secret.Ciphertext == nil || strings.TrimSpace(secret.Ciphertext.CipherB64) == "" {
		return fmt.Errorf("%w: ciphertext is required", ErrInvalidInput)
	}
	return nil
}

func endpointSupportsCredentialAuth(endpoint domainsemantic.ModelEndpoint, authType domainsemantic.AuthMode) bool {
	for _, supported := range endpoint.AuthModes {
		if supported == authType {
			return true
		}
	}
	return false
}

func validateCredential(ctx context.Context, credential domainsemantic.InferenceCredential) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if strings.TrimSpace(credential.Key) == "" {
		return fmt.Errorf("%w: credential key is required", ErrInvalidInput)
	}
	if credential.ModelEndpointID == uuid.Nil {
		return fmt.Errorf("%w: model_endpoint_id is required", ErrInvalidInput)
	}
	if credential.OwnerType == "" {
		return fmt.Errorf("%w: owner_type is required", ErrInvalidInput)
	}
	if strings.TrimSpace(credential.OwnerID) == "" {
		return fmt.Errorf("%w: owner_id is required", ErrInvalidInput)
	}
	if credential.AuthType == "" {
		return fmt.Errorf("%w: auth_type is required", ErrInvalidInput)
	}
	return nil
}

func semanticValidationMessage(diagnostics []domainsemantic.ValidationDiagnostic) string {
	if len(diagnostics) == 0 {
		return "semantic rule is invalid"
	}
	parts := make([]string, 0, len(diagnostics))
	for _, diagnostic := range diagnostics {
		if strings.TrimSpace(diagnostic.Path) == "" {
			parts = append(parts, diagnostic.Message)
			continue
		}
		parts = append(parts, diagnostic.Path+": "+diagnostic.Message)
	}
	return strings.Join(parts, "; ")
}

func scopeMatchesSemanticRule(scope domainsemantic.ProcessingScope, ruleID domainsemantic.SemanticRuleID) bool {
	return scope.SemanticRuleID == ruleID || scope.SemanticIndexID == domainsemantic.SemanticIndexID(ruleID)
}

func normalizeDirtyWorkItem(item domainsemantic.SemanticDirtyWorkItem) domainsemantic.SemanticDirtyWorkItem {
	if item.SemanticRuleID == uuid.Nil {
		item.SemanticRuleID = domainsemantic.SemanticRuleID(item.SemanticIndexID)
	}
	if item.SemanticIndexID == uuid.Nil {
		item.SemanticIndexID = domainsemantic.SemanticIndexID(item.SemanticRuleID)
	}
	item.EmbeddingBindingKey = strings.TrimSpace(item.EmbeddingBindingKey)
	return item
}

func validateSemanticIndex(ctx context.Context, spaceID domainspace.SpaceID, index domainsemantic.SemanticIndex) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if index.SpaceID == uuid.Nil {
		return fmt.Errorf("%w: index space_id is required", ErrInvalidInput)
	}
	if index.SpaceID != spaceID {
		return fmt.Errorf("%w: index space_id does not match store", ErrInvalidInput)
	}
	if index.DomainID == uuid.Nil {
		return fmt.Errorf("%w: domain_id is required", ErrInvalidInput)
	}
	if strings.TrimSpace(index.Key) == "" {
		return fmt.Errorf("%w: index key is required", ErrInvalidInput)
	}
	if index.Purpose == "" {
		return fmt.Errorf("%w: purpose is required", ErrInvalidInput)
	}
	if index.SourcePolicy.Extraction == "" {
		return fmt.Errorf("%w: source extraction is required", ErrInvalidInput)
	}
	if index.ModelEndpointID == uuid.Nil {
		return fmt.Errorf("%w: model_endpoint_id is required", ErrInvalidInput)
	}
	if index.ModelID == uuid.Nil {
		return fmt.Errorf("%w: model_id is required", ErrInvalidInput)
	}
	if index.VectorStoreID == uuid.Nil {
		return fmt.Errorf("%w: vector_store_id is required", ErrInvalidInput)
	}
	return nil
}

func validateIntelligenceProfile(ctx context.Context, spaceID domainspace.SpaceID, profile domainsemantic.IntelligenceProfile) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	profile = domainsemantic.NormalizeIntelligenceProfile(profile)
	if profile.SpaceID == uuid.Nil {
		return fmt.Errorf("%w: profile space_id is required", ErrInvalidInput)
	}
	if profile.SpaceID != spaceID {
		return fmt.Errorf("%w: profile space_id does not match store", ErrInvalidInput)
	}
	if strings.TrimSpace(profile.Key) == "" {
		return fmt.Errorf("%w: profile key is required", ErrInvalidInput)
	}
	if profile.Operation == "" {
		return fmt.Errorf("%w: profile operation is required", ErrInvalidInput)
	}
	return nil
}

func validateSemanticRuleProfileDependencies(rule domainsemantic.SemanticGenerationRule, profiles []domainsemantic.IntelligenceProfile) error {
	diagnostics := domainsemantic.ValidateSemanticRuleProfileDependencies(rule, profiles)
	if len(diagnostics) == 0 {
		return nil
	}
	return fmt.Errorf("%w: %s", ErrConflict, domainsemantic.FormatSemanticRuleProfileDependencyDiagnostics(diagnostics))
}

func semanticRuleReferencesProfile(rule domainsemantic.SemanticGenerationRule, profile domainsemantic.IntelligenceProfile) bool {
	profile = domainsemantic.NormalizeIntelligenceProfile(profile)
	for _, binding := range rule.Embeddings {
		binding = domainsemantic.NormalizeSemanticEmbeddingBinding(binding)
		if binding.IntelligenceProfileID != uuid.Nil && binding.IntelligenceProfileID == profile.ID {
			return true
		}
		if binding.IntelligenceProfileID == uuid.Nil && binding.IntelligenceProfile != "" && strings.EqualFold(binding.IntelligenceProfile, profile.Key) {
			return true
		}
	}
	return false
}

func semanticProfileDeleteDependencyError(rule domainsemantic.SemanticGenerationRule, profile domainsemantic.IntelligenceProfile, binding domainsemantic.SemanticEmbeddingBinding) error {
	ref := profile.Key
	if binding.IntelligenceProfileID != uuid.Nil {
		ref = binding.IntelligenceProfileID.String()
	}
	return fmt.Errorf("%w: semantic rule %s binding %q references intelligence profile %q", ErrConflict, rule.ID, binding.Key, ref)
}

func validateGrant(ctx context.Context, spaceID domainspace.SpaceID, grant domainsemantic.CredentialGrant) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if grant.CredentialID == uuid.Nil {
		return fmt.Errorf("%w: credential_id is required", ErrInvalidInput)
	}
	return validateScope(spaceID, grant.Scope)
}

func validatePolicy(ctx context.Context, spaceID domainspace.SpaceID, policy domainsemantic.InferencePolicy) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if policy.Effect == "" {
		return fmt.Errorf("%w: policy effect is required", ErrInvalidInput)
	}
	return validateScope(spaceID, policy.Scope)
}

func validateScope(spaceID domainspace.SpaceID, scope domainsemantic.ProcessingScope) error {
	if scope.SpaceID == uuid.Nil {
		return fmt.Errorf("%w: scope space_id is required", ErrInvalidInput)
	}
	if scope.SpaceID != spaceID {
		return fmt.Errorf("%w: scope space_id does not match store", ErrInvalidInput)
	}
	if scope.DomainID == graphmodel.DomainID(uuid.Nil) && scope.SemanticRuleID == uuid.Nil && scope.SemanticIndexID == uuid.Nil && scope.NodeID == uuid.Nil {
		// Space-wide scope is valid.
		return nil
	}
	return nil
}
