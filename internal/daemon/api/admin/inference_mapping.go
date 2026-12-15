package admin

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	adminv1 "github.com/myceldb/mycel/internal/gen/mycel/admin/v1"
	commonv1 "github.com/myceldb/mycel/internal/gen/mycel/common/v1"
	domaininference "github.com/myceldb/mycel/internal/inference/model"
	domainsemantic "github.com/myceldb/mycel/internal/semantic/model"
	storesemantic "github.com/myceldb/mycel/internal/semantic/storage"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// Proto/domain mapping, filtering, pagination, and error helpers for AdminInferenceService.

func modelEndpointFromProto(in *adminv1.ModelEndpoint) (domainsemantic.ModelEndpoint, error) {
	if in == nil {
		return domainsemantic.ModelEndpoint{}, status.Error(codes.InvalidArgument, "model endpoint is required")
	}
	id, err := optionalSemanticUUID[domainsemantic.ModelEndpointID](in.GetModelEndpointId(), "model_endpoint_id")
	if err != nil {
		return domainsemantic.ModelEndpoint{}, err
	}
	return domainsemantic.ModelEndpoint{ID: id, Key: in.GetKey(), Name: in.GetName(), ConnectorType: domainsemantic.ConnectorType(in.GetConnectorType()), EndpointURL: in.GetEndpointUrl(), NetworkClass: domainsemantic.NetworkClass(in.GetNetworkClass()), PrivacyClass: domainsemantic.PrivacyClass(in.GetPrivacyClass()), AuthModes: authModesFromStrings(in.GetAuthModes()), Operations: operationsFromStringsAdmin(in.GetOperations()), Enabled: in.GetEnabled(), Metadata: structToMap(in.GetMetadata())}, nil
}

func inferenceModelFromProto(in *adminv1.InferenceModel) (domainsemantic.InferenceModel, error) {
	if in == nil {
		return domainsemantic.InferenceModel{}, status.Error(codes.InvalidArgument, "model is required")
	}
	id, err := optionalSemanticUUID[domainsemantic.InferenceModelID](in.GetModelId(), "model_id")
	if err != nil {
		return domainsemantic.InferenceModel{}, err
	}
	return domainsemantic.InferenceModel{ID: id, Key: in.GetKey(), Kind: semanticModelKindFromProto(in), ModelName: in.GetModelName(), ConnectorTypes: connectorTypesFromStrings(in.GetConnectorTypes()), Dimensions: int(in.GetDimensions()), InputModalities: append([]string(nil), in.GetInputModalities()...), OutputModalities: append([]string(nil), in.GetOutputModalities()...), VectorSpaceKey: in.GetVectorSpaceKey(), Metadata: structToMap(in.GetMetadata())}, nil
}

func vectorStoreFromProto(in *adminv1.VectorStore) (domainsemantic.VectorStoreBackend, error) {
	if in == nil {
		return domainsemantic.VectorStoreBackend{}, status.Error(codes.InvalidArgument, "vector store is required")
	}
	id, err := optionalSemanticUUID[domainsemantic.VectorStoreID](in.GetVectorStoreId(), "vector_store_id")
	if err != nil {
		return domainsemantic.VectorStoreBackend{}, err
	}
	return domainsemantic.VectorStoreBackend{ID: id, Key: in.GetKey(), Name: in.GetName(), Type: domainsemantic.VectorStoreType(in.GetType()), PrivacyClass: domainsemantic.PrivacyClass(in.GetPrivacyClass()), Enabled: in.GetEnabled(), Config: structToMap(in.GetConfig())}, nil
}

func mapInferencePackage(in domainsemantic.InferencePackage) *adminv1.InferencePackage {
	counts := map[string]int32{}
	for k, v := range in.DefinitionCounts {
		counts[k] = int32(v)
	}
	return &adminv1.InferencePackage{InferencePackageId: in.ID.String(), Name: in.Name, Version: in.Version, Source: in.Source, Checksum: in.Checksum, DefinitionCounts: counts, InstalledAt: timestamppb.New(in.InstalledAt), InstalledBy: in.InstalledBy}
}

func mapInferencePackages(items []domainsemantic.InferencePackage) []*adminv1.InferencePackage {
	out := make([]*adminv1.InferencePackage, 0, len(items))
	for _, item := range items {
		out = append(out, mapInferencePackage(item))
	}
	return out
}

func mapModelEndpoint(in domainsemantic.ModelEndpoint) *adminv1.ModelEndpoint {
	return &adminv1.ModelEndpoint{ModelEndpointId: in.ID.String(), Key: in.Key, Name: in.Name, ConnectorType: string(in.ConnectorType), EndpointUrl: in.EndpointURL, NetworkClass: string(in.NetworkClass), PrivacyClass: string(in.PrivacyClass), AuthModes: stringsFromAuthModes(in.AuthModes), Operations: stringsFromOperations(in.Operations), Enabled: in.Enabled, Metadata: protoStructAdmin(in.Metadata)}
}

func mapModelEndpoints(items []domainsemantic.ModelEndpoint) []*adminv1.ModelEndpoint {
	out := make([]*adminv1.ModelEndpoint, 0, len(items))
	for _, item := range items {
		out = append(out, mapModelEndpoint(item))
	}
	return out
}

func mapInferenceModel(in domainsemantic.InferenceModel) *adminv1.InferenceModel {
	return &adminv1.InferenceModel{ModelId: in.ID.String(), Key: in.Key, Kind: string(in.Kind), KindValue: semanticModelKindToProto(in.Kind), ModelName: in.ModelName, ConnectorTypes: stringsFromConnectorTypes(in.ConnectorTypes), Dimensions: int32(in.Dimensions), InputModalities: append([]string(nil), in.InputModalities...), OutputModalities: append([]string(nil), in.OutputModalities...), VectorSpaceKey: in.VectorSpaceKey, Metadata: protoStructAdmin(in.Metadata)}
}

func mapInferenceModels(items []domainsemantic.InferenceModel) []*adminv1.InferenceModel {
	out := make([]*adminv1.InferenceModel, 0, len(items))
	for _, item := range items {
		out = append(out, mapInferenceModel(item))
	}
	return out
}

func mapVectorStore(in domainsemantic.VectorStoreBackend) *adminv1.VectorStore {
	return &adminv1.VectorStore{VectorStoreId: in.ID.String(), Key: in.Key, Name: in.Name, Type: string(in.Type), PrivacyClass: string(in.PrivacyClass), Enabled: in.Enabled, Config: protoStructAdmin(in.Config)}
}

func mapVectorStores(items []domainsemantic.VectorStoreBackend) []*adminv1.VectorStore {
	out := make([]*adminv1.VectorStore, 0, len(items))
	for _, item := range items {
		out = append(out, mapVectorStore(item))
	}
	return out
}

func mapModelEndpointCapability(in domainsemantic.ModelEndpointCapability) *adminv1.ModelEndpointCapability {
	return &adminv1.ModelEndpointCapability{ModelEndpointCapabilityId: in.ID.String(), ModelEndpointId: in.ModelEndpointID.String(), ModelId: in.ModelID.String(), Operation: string(in.Operation), Enabled: in.Enabled, ModelNameOverride: in.ModelNameOverride, Metadata: protoStructAdmin(in.Metadata)}
}

func mapModelEndpointCapabilities(items []domainsemantic.ModelEndpointCapability) []*adminv1.ModelEndpointCapability {
	out := make([]*adminv1.ModelEndpointCapability, 0, len(items))
	for _, item := range items {
		out = append(out, mapModelEndpointCapability(item))
	}
	return out
}

func uuidOrEmptyAdmin[T ~[16]byte](id T) string {
	if uuid.UUID(id) == uuid.Nil {
		return ""
	}
	return uuid.UUID(id).String()
}

func timeFromProto(ts *timestamppb.Timestamp) *time.Time {
	if ts == nil {
		return nil
	}
	value := ts.AsTime()
	return &value
}

func paginateAdminInference[T any](items []T, pageSize int, pageToken string) ([]T, string, error) {
	start := 0
	if strings.TrimSpace(pageToken) != "" {
		value, err := strconv.Atoi(pageToken)
		if err != nil || value < 0 {
			return nil, "", fmt.Errorf("invalid page_token")
		}
		start = value
	}
	if pageSize <= 0 || pageSize > adminInferenceMaxPageSize {
		pageSize = adminInferenceMaxPageSize
	}
	if start >= len(items) {
		return []T{}, "", nil
	}
	end := start + pageSize
	if end > len(items) {
		end = len(items)
	}
	next := ""
	if end < len(items) {
		next = strconv.Itoa(end)
	}
	return items[start:end], next, nil
}

func structToMap(value *structpb.Struct) map[string]any {
	if value == nil {
		return nil
	}
	return value.AsMap()
}

func protoStructAdmin(value map[string]any) *structpb.Struct {
	if value == nil {
		value = map[string]any{}
	}
	out, err := structpb.NewStruct(value)
	if err != nil {
		return &structpb.Struct{}
	}
	return out
}

func authModesFromStrings(values []string) []domainsemantic.AuthMode {
	out := make([]domainsemantic.AuthMode, 0, len(values))
	for _, v := range values {
		if strings.TrimSpace(v) != "" {
			out = append(out, domainsemantic.AuthMode(strings.TrimSpace(v)))
		}
	}
	return out
}

func connectorTypesFromStrings(values []string) []domainsemantic.ConnectorType {
	out := make([]domainsemantic.ConnectorType, 0, len(values))
	for _, v := range values {
		if strings.TrimSpace(v) != "" {
			out = append(out, domainsemantic.ConnectorType(strings.TrimSpace(v)))
		}
	}
	return out
}

func operationsFromStringsAdmin(values []string) []domainsemantic.Operation {
	out := make([]domainsemantic.Operation, 0, len(values))
	for _, v := range values {
		if strings.TrimSpace(v) != "" {
			out = append(out, domainsemantic.Operation(strings.TrimSpace(v)))
		}
	}
	return out
}

func stringsFromAuthModes(values []domainsemantic.AuthMode) []string {
	out := make([]string, 0, len(values))
	for _, v := range values {
		out = append(out, string(v))
	}
	return out
}

func stringsFromConnectorTypes(values []domainsemantic.ConnectorType) []string {
	out := make([]string, 0, len(values))
	for _, v := range values {
		out = append(out, string(v))
	}
	return out
}

func stringsFromOperations(values []domainsemantic.Operation) []string {
	out := make([]string, 0, len(values))
	for _, v := range values {
		out = append(out, string(v))
	}
	return out
}

func privacyClassesFromStringsAdmin(values []string) []domainsemantic.PrivacyClass {
	out := make([]domainsemantic.PrivacyClass, 0, len(values))
	for _, v := range values {
		if strings.TrimSpace(v) != "" {
			out = append(out, domainsemantic.PrivacyClass(strings.TrimSpace(v)))
		}
	}
	return out
}

func stringsFromPrivacyClasses(values []domainsemantic.PrivacyClass) []string {
	out := make([]string, 0, len(values))
	for _, v := range values {
		out = append(out, string(v))
	}
	return out
}

func cleanStringListAdmin(values []string) []string {
	out := make([]string, 0, len(values))
	seen := map[string]struct{}{}
	for _, value := range values {
		value = strings.TrimSpace(value)
		if value == "" {
			continue
		}
		key := strings.ToLower(value)
		if _, ok := seen[key]; ok {
			continue
		}
		seen[key] = struct{}{}
		out = append(out, value)
	}
	return out
}

func filterEndpoints(items []domainsemantic.ModelEndpoint, includeDisabled bool) []domainsemantic.ModelEndpoint {
	if includeDisabled {
		return items
	}
	out := items[:0]
	for _, item := range items {
		if item.Enabled {
			out = append(out, item)
		}
	}
	return out
}

func filterVectorStores(items []domainsemantic.VectorStoreBackend, includeDisabled bool) []domainsemantic.VectorStoreBackend {
	if includeDisabled {
		return items
	}
	out := items[:0]
	for _, item := range items {
		if item.Enabled {
			out = append(out, item)
		}
	}
	return out
}

func filterCapabilitiesByEndpoint(items []domainsemantic.ModelEndpointCapability, id domainsemantic.ModelEndpointID) []domainsemantic.ModelEndpointCapability {
	out := items[:0]
	for _, item := range items {
		if item.ModelEndpointID == id {
			out = append(out, item)
		}
	}
	return out
}

func filterCapabilitiesByModel(items []domainsemantic.ModelEndpointCapability, id domainsemantic.InferenceModelID) []domainsemantic.ModelEndpointCapability {
	out := items[:0]
	for _, item := range items {
		if item.ModelID == id {
			out = append(out, item)
		}
	}
	return out
}

func filterCapabilitiesByOperation(items []domainsemantic.ModelEndpointCapability, op domainsemantic.Operation) []domainsemantic.ModelEndpointCapability {
	out := items[:0]
	for _, item := range items {
		if item.Operation == op {
			out = append(out, item)
		}
	}
	return out
}

func filterCapabilitiesEnabled(items []domainsemantic.ModelEndpointCapability) []domainsemantic.ModelEndpointCapability {
	out := items[:0]
	for _, item := range items {
		if item.Enabled {
			out = append(out, item)
		}
	}
	return out
}

func filterCredentialsByOwnerType(items []domainsemantic.InferenceCredential, ownerType domainsemantic.CredentialOwnerType) []domainsemantic.InferenceCredential {
	out := items[:0]
	for _, item := range items {
		if item.OwnerType == ownerType {
			out = append(out, item)
		}
	}
	return out
}

func filterCredentialsByOwnerID(items []domainsemantic.InferenceCredential, ownerID string) []domainsemantic.InferenceCredential {
	out := items[:0]
	for _, item := range items {
		if item.OwnerID == ownerID {
			out = append(out, item)
		}
	}
	return out
}

func filterCredentialsByEndpoint(items []domainsemantic.InferenceCredential, id domainsemantic.ModelEndpointID) []domainsemantic.InferenceCredential {
	out := items[:0]
	for _, item := range items {
		if item.ModelEndpointID == id {
			out = append(out, item)
		}
	}
	return out
}

func filterCredentialsActive(items []domainsemantic.InferenceCredential) []domainsemantic.InferenceCredential {
	out := items[:0]
	for _, item := range items {
		if item.Status == "" || item.Status == domainsemantic.CredentialStatusActive {
			out = append(out, item)
		}
	}
	return out
}

func filterGrantsByCredential(items []domainsemantic.CredentialGrant, id domainsemantic.InferenceCredentialID) []domainsemantic.CredentialGrant {
	out := items[:0]
	for _, item := range items {
		if item.CredentialID == id {
			out = append(out, item)
		}
	}
	return out
}

func filterGrantsUnexpired(items []domainsemantic.CredentialGrant, now time.Time) []domainsemantic.CredentialGrant {
	out := items[:0]
	for _, item := range items {
		if item.ExpiresAt == nil || item.ExpiresAt.After(now) {
			out = append(out, item)
		}
	}
	return out
}

func filterPoliciesByEffect(items []domainsemantic.InferencePolicy, effect domainsemantic.PolicyEffect) []domainsemantic.InferencePolicy {
	out := items[:0]
	for _, item := range items {
		if item.Effect == effect {
			out = append(out, item)
		}
	}
	return out
}

func filterPoliciesUnexpired(items []domainsemantic.InferencePolicy, now time.Time) []domainsemantic.InferencePolicy {
	out := items[:0]
	for _, item := range items {
		if item.ExpiresAt == nil || item.ExpiresAt.After(now) {
			out = append(out, item)
		}
	}
	return out
}

func mapAdminInferenceError(err error, action string) error {
	if err == nil {
		return nil
	}
	if st, ok := status.FromError(err); ok && st.Code() != codes.Unknown {
		return err
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return status.Error(codes.Unavailable, err.Error())
	}
	if errors.Is(err, storesemantic.ErrNotFound) {
		return status.Error(codes.NotFound, err.Error())
	}
	var vectorStoreConflict *storesemantic.VectorStoreConflictError
	if errors.As(err, &vectorStoreConflict) {
		return mapVectorStoreConflict(vectorStoreConflict)
	}
	if errors.Is(err, storesemantic.ErrConflict) {
		return status.Error(codes.FailedPrecondition, err.Error())
	}
	if errors.Is(err, storesemantic.ErrInvalidInput) {
		return status.Error(codes.InvalidArgument, err.Error())
	}
	msg := err.Error()
	if strings.Contains(msg, "not found") {
		return status.Error(codes.NotFound, msg)
	}
	if strings.Contains(msg, "required") || strings.Contains(msg, "invalid") {
		return status.Error(codes.InvalidArgument, msg)
	}
	return status.Errorf(codes.Internal, "%s: %v", action, err)
}

func mapVectorStoreConflict(conflict *storesemantic.VectorStoreConflictError) error {
	code := codes.AlreadyExists
	reason := adminv1.VectorStoreCatalogConflictReason_VECTOR_STORE_CATALOG_CONFLICT_REASON_UNSPECIFIED
	switch {
	case conflict.Field == storesemantic.VectorStoreConflictKey && conflict.Legacy:
		code = codes.FailedPrecondition
		reason = adminv1.VectorStoreCatalogConflictReason_VECTOR_STORE_CATALOG_CONFLICT_REASON_LEGACY_AMBIGUOUS_KEY
	case conflict.Field == storesemantic.VectorStoreConflictName && conflict.Legacy:
		code = codes.FailedPrecondition
		reason = adminv1.VectorStoreCatalogConflictReason_VECTOR_STORE_CATALOG_CONFLICT_REASON_LEGACY_AMBIGUOUS_NAME
	case conflict.Field == storesemantic.VectorStoreConflictKey:
		reason = adminv1.VectorStoreCatalogConflictReason_VECTOR_STORE_CATALOG_CONFLICT_REASON_KEY_ALREADY_EXISTS
	case conflict.Field == storesemantic.VectorStoreConflictName:
		reason = adminv1.VectorStoreCatalogConflictReason_VECTOR_STORE_CATALOG_CONFLICT_REASON_NAME_ALREADY_EXISTS
	}
	ids := make([]string, 0, len(conflict.ConflictingIDs))
	for _, id := range conflict.ConflictingIDs {
		ids = append(ids, id.String())
	}
	sort.Strings(ids)
	detail := &adminv1.VectorStoreCatalogConflict{Reason: reason, NormalizedValue: conflict.NormalizedValue, ConflictingVectorStoreIds: ids}
	st := status.New(code, conflict.Error())
	withDetails, err := st.WithDetails(detail)
	if err != nil {
		return st.Err()
	}
	return withDetails.Err()
}

func semanticProfileToInference(in domainsemantic.IntelligenceProfile) domaininference.Profile {
	return domaininference.Profile{ID: domaininference.ProfileID(in.ID), SpaceID: in.SpaceID.String(), Key: in.Key, DisplayName: in.DisplayName, Description: in.Description, Operation: domaininference.Operation(in.Operation), Purpose: in.Purpose, DomainIDs: append([]string(nil), in.DomainIDs...), CapabilityRefs: append([]string(nil), in.CapabilityRefs...), EndpointRefs: append([]string(nil), in.EndpointRefs...), ModelRefs: append([]string(nil), in.ModelRefs...), RequiredFeatures: append([]string(nil), in.RequiredFeatures...), PrivacyRequirement: semanticPrivacyRequirementToInference(in.PrivacyRequirement), DefaultParameters: semanticParametersToInference(in.DefaultParameters), Enabled: in.Enabled, CreatedBy: in.CreatedBy, CreatedAt: in.CreatedAt, UpdatedAt: in.UpdatedAt, Metadata: in.Metadata}
}

func semanticPrivacyRequirementToInference(in domainsemantic.IntelligencePrivacyRequirement) domaininference.PrivacyRequirement {
	classes := make([]domaininference.PrivacyClass, 0, len(in.AllowedPrivacyClasses))
	for _, value := range in.AllowedPrivacyClasses {
		classes = append(classes, inferencePrivacyClassFromSemantic(value))
	}
	return domaininference.PrivacyRequirement{AllowedPrivacyClasses: classes, RequireLocalEndpoint: in.RequireLocalEndpoint, DisallowThirdParty: in.DisallowThirdParty}
}

func semanticParametersToInference(in domainsemantic.IntelligenceParameters) domaininference.Parameters {
	return domaininference.Parameters{Temperature: in.Temperature, MaxInputTokens: in.MaxInputTokens, MaxOutputTokens: in.MaxOutputTokens, ResponseFormat: in.ResponseFormat, Metadata: in.Metadata}
}

func semanticModelKindFromProto(in *adminv1.InferenceModel) domainsemantic.ModelKind {
	if kind := strings.TrimSpace(in.GetKind()); kind != "" {
		return domainsemantic.ModelKind(kind)
	}
	switch in.GetKindValue() {
	case commonv1.InferenceModelKind_INFERENCE_MODEL_KIND_GENERATIVE:
		return domainsemantic.ModelKindGenerative
	case commonv1.InferenceModelKind_INFERENCE_MODEL_KIND_EMBEDDING:
		return domainsemantic.ModelKindEmbedding
	case commonv1.InferenceModelKind_INFERENCE_MODEL_KIND_RERANKER:
		return domainsemantic.ModelKindReranker
	default:
		return ""
	}
}

func semanticModelKindToProto(value domainsemantic.ModelKind) commonv1.InferenceModelKind {
	switch value {
	case domainsemantic.ModelKindGenerative:
		return commonv1.InferenceModelKind_INFERENCE_MODEL_KIND_GENERATIVE
	case domainsemantic.ModelKindEmbedding:
		return commonv1.InferenceModelKind_INFERENCE_MODEL_KIND_EMBEDDING
	case domainsemantic.ModelKindReranker:
		return commonv1.InferenceModelKind_INFERENCE_MODEL_KIND_RERANKER
	default:
		return commonv1.InferenceModelKind_INFERENCE_MODEL_KIND_UNSPECIFIED
	}
}

func inferenceModelKindFromSemantic(value domainsemantic.ModelKind) domaininference.ModelKind {
	switch value {
	case domainsemantic.ModelKindGenerative:
		return domaininference.ModelKindGenerative
	case domainsemantic.ModelKindEmbedding:
		return domaininference.ModelKindEmbedding
	case domainsemantic.ModelKindReranker:
		return domaininference.ModelKindReranker
	default:
		return ""
	}
}

func inferencePrivacyClassFromProto(value commonv1.InferencePrivacyClass) domaininference.PrivacyClass {
	switch value {
	case commonv1.InferencePrivacyClass_INFERENCE_PRIVACY_CLASS_LOCAL_ONLY:
		return domaininference.PrivacyClassLocalOnly
	case commonv1.InferencePrivacyClass_INFERENCE_PRIVACY_CLASS_PRIVATE:
		return domaininference.PrivacyClassPrivate
	case commonv1.InferencePrivacyClass_INFERENCE_PRIVACY_CLASS_THIRD_PARTY:
		return domaininference.PrivacyClassThirdParty
	default:
		return ""
	}
}

func inferencePrivacyClassToProto(value domaininference.PrivacyClass) commonv1.InferencePrivacyClass {
	switch value {
	case domaininference.PrivacyClassLocalOnly:
		return commonv1.InferencePrivacyClass_INFERENCE_PRIVACY_CLASS_LOCAL_ONLY
	case domaininference.PrivacyClassPrivate:
		return commonv1.InferencePrivacyClass_INFERENCE_PRIVACY_CLASS_PRIVATE
	case domaininference.PrivacyClassThirdParty:
		return commonv1.InferencePrivacyClass_INFERENCE_PRIVACY_CLASS_THIRD_PARTY
	default:
		return commonv1.InferencePrivacyClass_INFERENCE_PRIVACY_CLASS_UNSPECIFIED
	}
}

func semanticEndpointToInference(in domainsemantic.ModelEndpoint) domaininference.Endpoint {
	return domaininference.Endpoint{ID: domaininference.EndpointID(in.ID), Key: in.Key, DisplayName: in.Name, ConnectorType: domaininference.ConnectorType(in.ConnectorType), BaseURL: in.EndpointURL, NetworkClass: inferenceNetworkClassFromSemantic(in.NetworkClass), PrivacyClass: inferencePrivacyClassFromSemantic(in.PrivacyClass), AuthTypes: inferenceAuthTypesFromSemantic(in.AuthModes), Operations: inferenceOperationsFromSemantic(in.Operations), Enabled: in.Enabled, CreatedAt: in.CreatedAt, UpdatedAt: in.UpdatedAt, Metadata: in.Metadata}
}

func semanticModelToInference(in domainsemantic.InferenceModel) domaininference.Model {
	return domaininference.Model{ID: domaininference.ModelID(in.ID), Key: in.Key, Kind: inferenceModelKindFromSemantic(in.Kind), ProviderModelName: in.ModelName, ConnectorTypes: inferenceConnectorTypesFromSemantic(in.ConnectorTypes), InputModalities: append([]string(nil), in.InputModalities...), OutputModalities: append([]string(nil), in.OutputModalities...), EmbeddingDims: in.Dimensions, VectorSpace: in.VectorSpaceKey, Enabled: true, CreatedAt: in.CreatedAt, UpdatedAt: in.UpdatedAt, Metadata: in.Metadata}
}

func semanticCapabilityToInference(in domainsemantic.ModelEndpointCapability) domaininference.Capability {
	return domaininference.Capability{ID: domaininference.CapabilityID(in.ID), EndpointID: domaininference.EndpointID(in.ModelEndpointID), ModelID: domaininference.ModelID(in.ModelID), Operation: domaininference.Operation(in.Operation), ProviderModelOverride: in.ModelNameOverride, Enabled: in.Enabled, CreatedAt: in.CreatedAt, UpdatedAt: in.UpdatedAt, Metadata: in.Metadata}
}

func semanticVectorStoreToInference(in domainsemantic.VectorStoreBackend) domaininference.VectorStore {
	return domaininference.VectorStore{ID: domaininference.VectorStoreID(in.ID), Key: in.Key, DisplayName: in.Name, Type: string(in.Type), PrivacyClass: inferencePrivacyClassFromSemantic(in.PrivacyClass), Enabled: in.Enabled, Config: in.Config, CreatedAt: in.CreatedAt, UpdatedAt: in.UpdatedAt}
}

func semanticSecretToInference(in domainsemantic.Secret) domaininference.Secret {
	var ciphertext *domaininference.EncryptedSecretPayload
	if in.Ciphertext != nil {
		ciphertext = &domaininference.EncryptedSecretPayload{Algorithm: in.Ciphertext.Algorithm, NonceB64: in.Ciphertext.NonceB64, CipherB64: in.Ciphertext.CipherB64}
	}
	return domaininference.Secret{ID: domaininference.SecretID(in.ID), OwnerType: inferenceOwnerTypeFromSemantic(in.OwnerType), OwnerID: in.OwnerID, Kind: string(in.Kind), Ciphertext: ciphertext, SecretSuffix: in.SecretSuffix, CreatedAt: in.CreatedAt, UpdatedAt: in.UpdatedAt}
}

func semanticCredentialToInference(in domainsemantic.InferenceCredential) domaininference.Credential {
	return domaininference.Credential{ID: domaininference.CredentialID(in.ID), Key: in.Key, DisplayName: in.Name, EndpointID: domaininference.EndpointID(in.ModelEndpointID), OwnerType: inferenceOwnerTypeFromSemantic(in.OwnerType), OwnerID: in.OwnerID, AuthType: inferenceAuthTypeFromSemantic(in.AuthType), SecretID: domaininference.SecretID(in.SecretRef), SecretSuffix: in.SecretSuffix, Status: inferenceCredentialStatusFromSemantic(in.Status), CreatedAt: in.CreatedAt, UpdatedAt: in.UpdatedAt}
}

func inferenceNetworkClassFromSemantic(value domainsemantic.NetworkClass) domaininference.NetworkClass {
	switch value {
	case domainsemantic.NetworkClassLocal:
		return domaininference.NetworkClassLocal
	case domainsemantic.NetworkClassPrivateNetwork:
		return domaininference.NetworkClassPrivateNetwork
	default:
		return domaininference.NetworkClassPublicInternet
	}
}

func inferencePrivacyClassFromSemantic(value domainsemantic.PrivacyClass) domaininference.PrivacyClass {
	switch value {
	case domainsemantic.PrivacyClassLocalOnly:
		return domaininference.PrivacyClassLocalOnly
	case domainsemantic.PrivacyClassEnterprisePrivate:
		return domaininference.PrivacyClassPrivate
	default:
		return domaininference.PrivacyClassThirdParty
	}
}

func inferenceAuthTypeFromSemantic(value domainsemantic.AuthMode) domaininference.CredentialAuthType {
	switch value {
	case domainsemantic.AuthModeNone:
		return domaininference.CredentialAuthNone
	case domainsemantic.AuthModeBearerToken:
		return domaininference.CredentialAuthBearer
	default:
		return domaininference.CredentialAuthAPIKey
	}
}

func inferenceAuthTypesFromSemantic(values []domainsemantic.AuthMode) []domaininference.CredentialAuthType {
	out := make([]domaininference.CredentialAuthType, 0, len(values))
	for _, value := range values {
		out = append(out, inferenceAuthTypeFromSemantic(value))
	}
	return out
}

func inferenceOperationsFromSemantic(values []domainsemantic.Operation) []domaininference.Operation {
	out := make([]domaininference.Operation, 0, len(values))
	for _, value := range values {
		out = append(out, domaininference.Operation(value))
	}
	return out
}

func inferenceConnectorTypesFromSemantic(values []domainsemantic.ConnectorType) []domaininference.ConnectorType {
	out := make([]domaininference.ConnectorType, 0, len(values))
	for _, value := range values {
		out = append(out, domaininference.ConnectorType(value))
	}
	return out
}

func inferenceOwnerTypeFromSemantic(value domainsemantic.CredentialOwnerType) domaininference.CredentialOwnerType {
	switch value {
	case domainsemantic.CredentialOwnerSpace:
		return domaininference.CredentialOwnerSpace
	case domainsemantic.CredentialOwnerSystem:
		return domaininference.CredentialOwnerSystem
	default:
		return domaininference.CredentialOwnerPrincipal
	}
}

func inferenceCredentialStatusFromSemantic(value domainsemantic.CredentialStatus) domaininference.CredentialStatus {
	switch value {
	case domainsemantic.CredentialStatusActive:
		return domaininference.CredentialStatusActive
	case domainsemantic.CredentialStatusDisabled:
		return domaininference.CredentialStatusDisabled
	case domainsemantic.CredentialStatusRevoked, domainsemantic.CredentialStatusExpired:
		return domaininference.CredentialStatusRevoked
	default:
		return domaininference.CredentialStatusRevoked
	}
}

func semanticPackageToInference(in domainsemantic.InferencePackage) domaininference.InferencePackage {
	return domaininference.InferencePackage{ID: domaininference.InferencePackageID(in.ID), Name: in.Name, Version: in.Version, Source: in.Source, Checksum: in.Checksum, InstalledAt: in.InstalledAt, InstalledBy: in.InstalledBy, DefinitionCounts: in.DefinitionCounts}
}

func semanticScopeToInference(in domainsemantic.ProcessingScope) domaininference.Scope {
	return domaininference.Scope{SpaceID: uuidOrEmptyAdmin(in.SpaceID), DomainID: uuidOrEmptyAdmin(in.DomainID), SemanticRuleID: uuidOrEmptyAdmin(in.SemanticRuleID), EmbeddingBindingKey: in.EmbeddingBindingKey, SemanticIndexID: uuidOrEmptyAdmin(in.SemanticIndexID), NodeID: uuidOrEmptyAdmin(in.NodeID), IncludeDescendants: in.IncludeDescendants, ProcedureID: in.ProcedureID, ProcedureVersion: in.ProcedureVersion, BindingID: in.BindingID, BindingVersion: in.BindingVersion, InvocationID: in.InvocationID, RunID: in.RunID}
}

func semanticGrantToInference(spaceID string, in domainsemantic.CredentialGrant) domaininference.CredentialGrant {
	out := domaininference.CredentialGrant{ID: domaininference.CredentialGrantID(in.ID), SpaceID: spaceID, CredentialID: domaininference.CredentialID(in.CredentialID), Scope: semanticScopeToInference(in.Scope), Operations: inferenceOperationsFromSemantic(in.Operations), Priority: in.Priority, GranteePrincipals: append([]string(nil), in.GranteePrincipalIDs...), AllowOnBehalfOfPrincipals: append([]string(nil), in.AllowOnBehalfOfPrincipalIDs...), State: domaininference.GrantStateActive, CreatedBy: in.GrantedBy, CreatedAt: in.CreatedAt, Reason: "semantic admin grant"}
	if in.ModelEndpointID != nil {
		out.EndpointRefs = []string{in.ModelEndpointID.String()}
	}
	if in.ModelID != nil {
		out.ModelRefs = []string{in.ModelID.String()}
	}
	if in.AllowBackgroundUse {
		out.UsageModes = []domaininference.UsageMode{domaininference.UsageModeInteractive, domaininference.UsageModeAutomation, domaininference.UsageModeBackground, domaininference.UsageModeSemantic}
	} else {
		out.UsageModes = []domaininference.UsageMode{domaininference.UsageModeInteractive, domaininference.UsageModeAutomation, domaininference.UsageModeSemantic}
	}
	if in.ExpiresAt != nil {
		out.ExpiresAt = *in.ExpiresAt
		if !in.ExpiresAt.After(time.Now()) {
			out.State = domaininference.GrantStateExpired
		}
	}
	return out
}

func semanticPolicyToInference(spaceID string, in domainsemantic.InferencePolicy) domaininference.Policy {
	out := domaininference.Policy{ID: domaininference.PolicyID(in.ID), SpaceID: spaceID, Scope: semanticScopeToInference(in.Scope), Operations: inferenceOperationsFromSemantic(in.Operations), EndpointRefs: append([]string(nil), in.EndpointRefs...), ModelRefs: append([]string(nil), in.ModelRefs...), CapabilityRefs: append([]string(nil), in.CapabilityRefs...), Action: inferencePolicyActionFromSemantic(in.Effect), NoInference: in.NoInference, AllowedPrivacyClasses: inferencePrivacyClassesFromSemantic(in.AllowedPrivacyClasses), RequireLocalEndpoint: in.RequireLocalEndpoint, DisallowThirdParty: in.DisallowThirdParty, State: domaininference.PolicyStateActive, CreatedBy: in.CreatedBy, CreatedAt: in.CreatedAt, Reason: in.Reason}
	if in.ExpiresAt != nil {
		out.ExpiresAt = *in.ExpiresAt
		if !in.ExpiresAt.After(time.Now()) {
			out.State = domaininference.PolicyStateExpired
		}
	}
	return out
}

func inferencePolicyActionFromSemantic(value domainsemantic.PolicyEffect) domaininference.PolicyAction {
	switch value {
	case domainsemantic.PolicyEffectDeny:
		return domaininference.PolicyActionDeny
	case domainsemantic.PolicyEffectRestrict:
		return domaininference.PolicyActionRestrict
	default:
		return domaininference.PolicyActionAllow
	}
}

func inferencePrivacyClassesFromSemantic(values []domainsemantic.PrivacyClass) []domaininference.PrivacyClass {
	out := make([]domaininference.PrivacyClass, 0, len(values))
	for _, value := range values {
		out = append(out, inferencePrivacyClassFromSemantic(value))
	}
	return out
}
