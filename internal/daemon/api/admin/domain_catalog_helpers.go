package admin

import (
	"crypto/sha256"
	"strings"
	"time"

	"github.com/google/uuid"
	catalogmodel "github.com/myceldb/mycel/internal/catalog/model"
	definition "github.com/myceldb/mycel/internal/embedding/definition"
	adminv1 "github.com/myceldb/mycel/internal/gen/mycel/admin/v1"
	commonv1 "github.com/myceldb/mycel/internal/gen/mycel/common/v1"
	graph "github.com/myceldb/mycel/internal/graph/model"
	principalservice "github.com/myceldb/mycel/internal/identity/service/principal"
	schemaservice "github.com/myceldb/mycel/internal/schema/service"
	analyzercatalog "github.com/myceldb/mycel/internal/search/lexical/analyzer/catalog"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

var domainCatalogOperationNamespace = uuid.MustParse("614a36d8-020e-5946-bb52-976c88cc67c4")

func (s *AdminInferenceService) requireDomainCatalog() (DomainCatalogManager, error) {
	if s == nil || s.domainCatalog == nil {
		return nil, status.Error(codes.FailedPrecondition, "domain catalog is unavailable")
	}
	return s.domainCatalog, nil
}

func domainCatalogScopeFromProto(value *commonv1.ResourceScope) (schemaservice.DomainCatalogScope, principalservice.AccessScope, error) {
	if value == nil || strings.TrimSpace(value.GetSpaceId()) == "" || strings.TrimSpace(value.GetDomainId()) == "" {
		return schemaservice.DomainCatalogScope{}, principalservice.AccessScope{}, status.Error(codes.InvalidArgument, "scope.space_id and scope.domain_id are required")
	}
	spaceID, err := uuid.Parse(strings.TrimSpace(value.GetSpaceId()))
	if err != nil {
		return schemaservice.DomainCatalogScope{}, principalservice.AccessScope{}, status.Error(codes.InvalidArgument, "scope.space_id must be a UUID")
	}
	domainID, err := uuid.Parse(strings.TrimSpace(value.GetDomainId()))
	if err != nil {
		return schemaservice.DomainCatalogScope{}, principalservice.AccessScope{}, status.Error(codes.InvalidArgument, "scope.domain_id must be a UUID")
	}
	scope := schemaservice.DomainCatalogScope{SpaceID: spaceID.String(), DomainID: graph.DomainID(domainID)}
	access := principalservice.AccessScope{Type: "domain", SpaceID: scope.SpaceID, DomainID: scope.DomainID.String()}
	return scope, access, nil
}

func resourceScopeToProto(spaceID, domainID string) *commonv1.ResourceScope {
	return &commonv1.ResourceScope{SpaceId: spaceID, DomainId: domainID}
}

func lifecycleToProto(value catalogmodel.Lifecycle) commonv1.ResourceLifecycle {
	switch value {
	case catalogmodel.LifecycleActive:
		return commonv1.ResourceLifecycle_RESOURCE_LIFECYCLE_ACTIVE
	case catalogmodel.LifecycleDeprecated:
		return commonv1.ResourceLifecycle_RESOURCE_LIFECYCLE_DEPRECATED
	case catalogmodel.LifecycleRetired:
		return commonv1.ResourceLifecycle_RESOURCE_LIFECYCLE_RETIRED
	case catalogmodel.LifecycleDeleted:
		return commonv1.ResourceLifecycle_RESOURCE_LIFECYCLE_DELETED
	default:
		return commonv1.ResourceLifecycle_RESOURCE_LIFECYCLE_UNSPECIFIED
	}
}

func readinessToProto(value catalogmodel.Readiness) commonv1.ResourceReadiness {
	switch value {
	case catalogmodel.ReadinessPending:
		return commonv1.ResourceReadiness_RESOURCE_READINESS_PENDING
	case catalogmodel.ReadinessReady:
		return commonv1.ResourceReadiness_RESOURCE_READINESS_READY
	case catalogmodel.ReadinessBlocked:
		return commonv1.ResourceReadiness_RESOURCE_READINESS_BLOCKED
	case catalogmodel.ReadinessFailed:
		return commonv1.ResourceReadiness_RESOURCE_READINESS_FAILED
	default:
		return commonv1.ResourceReadiness_RESOURCE_READINESS_UNSPECIFIED
	}
}

func parameterValueFromProto(value *commonv1.ParameterValue) (catalogmodel.ParameterValue, error) {
	if value == nil {
		return catalogmodel.ParameterValue{}, status.Error(codes.InvalidArgument, "parameter value is required")
	}
	switch typed := value.Value.(type) {
	case *commonv1.ParameterValue_StringValue:
		return catalogmodel.ParameterValue{Kind: catalogmodel.ParameterString, String: typed.StringValue}, nil
	case *commonv1.ParameterValue_IntegerValue:
		return catalogmodel.ParameterValue{Kind: catalogmodel.ParameterInteger, Integer: typed.IntegerValue}, nil
	case *commonv1.ParameterValue_NumberValue:
		return catalogmodel.ParameterValue{Kind: catalogmodel.ParameterNumber, Number: typed.NumberValue}, nil
	case *commonv1.ParameterValue_BooleanValue:
		return catalogmodel.ParameterValue{Kind: catalogmodel.ParameterBoolean, Boolean: typed.BooleanValue}, nil
	case *commonv1.ParameterValue_StringListValue:
		return catalogmodel.ParameterValue{Kind: catalogmodel.ParameterStringList, StringList: append([]string(nil), typed.StringListValue.GetValues()...)}, nil
	default:
		return catalogmodel.ParameterValue{}, status.Error(codes.InvalidArgument, "parameter value kind is required")
	}
}

func parameterValueToProto(value catalogmodel.ParameterValue) *commonv1.ParameterValue {
	switch value.Kind {
	case catalogmodel.ParameterString:
		return &commonv1.ParameterValue{Value: &commonv1.ParameterValue_StringValue{StringValue: value.String}}
	case catalogmodel.ParameterInteger:
		return &commonv1.ParameterValue{Value: &commonv1.ParameterValue_IntegerValue{IntegerValue: value.Integer}}
	case catalogmodel.ParameterNumber:
		return &commonv1.ParameterValue{Value: &commonv1.ParameterValue_NumberValue{NumberValue: value.Number}}
	case catalogmodel.ParameterBoolean:
		return &commonv1.ParameterValue{Value: &commonv1.ParameterValue_BooleanValue{BooleanValue: value.Boolean}}
	case catalogmodel.ParameterStringList:
		return &commonv1.ParameterValue{Value: &commonv1.ParameterValue_StringListValue{StringListValue: &commonv1.StringList{Values: append([]string(nil), value.StringList...)}}}
	default:
		return &commonv1.ParameterValue{}
	}
}

func catalogParametersFromProto(input map[string]*commonv1.ParameterValue) (map[string]catalogmodel.ParameterValue, error) {
	if len(input) == 0 {
		return nil, nil
	}
	out := make(map[string]catalogmodel.ParameterValue, len(input))
	for key, value := range input {
		mapped, err := parameterValueFromProto(value)
		if err != nil {
			return nil, status.Errorf(codes.InvalidArgument, "parameter %q: %v", key, err)
		}
		out[strings.TrimSpace(key)] = mapped
	}
	return out, nil
}

func catalogParametersToProto(input map[string]catalogmodel.ParameterValue) map[string]*commonv1.ParameterValue {
	if len(input) == 0 {
		return nil
	}
	out := make(map[string]*commonv1.ParameterValue, len(input))
	for key, value := range input {
		out[key] = parameterValueToProto(value)
	}
	return out
}

func resolvedDependencyToProto(value catalogmodel.ResolvedDependency) *commonv1.ResolvedDependency {
	return &commonv1.ResolvedDependency{Identity: &commonv1.ResourceIdentity{ResourceType: value.Identity.ResourceType, ResourceId: value.Identity.ResourceID, VersionId: value.Identity.VersionID, Scope: resourceScopeToProto(value.Identity.SpaceID, value.Identity.DomainID)}, StructuralFingerprint: digestBytes(value.StructuralFingerprint), DependencyKind: value.DependencyKind}
}

func usageReferenceToProto(value catalogmodel.UsageReference) *commonv1.UsageReference {
	var revision *commonv1.DomainRevision
	if value.OwnerRevision > 0 {
		revision = &commonv1.DomainRevision{ConsistencyDomainId: value.Owner.DomainID, Revision: value.OwnerRevision}
	}
	return &commonv1.UsageReference{Owner: &commonv1.ResourceIdentity{ResourceType: value.Owner.ResourceType, ResourceId: value.Owner.ResourceID, VersionId: value.Owner.VersionID, Scope: resourceScopeToProto(value.Owner.SpaceID, value.Owner.DomainID)}, UsageKind: value.UsageKind, OwnerRevision: revision, CreateTime: timestamppb.New(value.CreateTime)}
}

func completedDomainCatalogOperation(operationType, resourceType, resourceID, versionID, idempotencyKey, domainID string, revision uint64, at time.Time) *commonv1.LongRunningOperation {
	identity := strings.Join([]string{operationType, resourceType, resourceID, versionID, strings.TrimSpace(idempotencyKey)}, "\x00")
	operationID := uuid.NewSHA1(domainCatalogOperationNamespace, []byte(identity)).String()
	if at.IsZero() {
		at = time.Now().UTC()
	}
	cursor := sha256.Sum256([]byte(operationID + ":1"))
	return &commonv1.LongRunningOperation{
		OperationId:   operationID,
		OperationType: operationType,
		Target:        &commonv1.OperationTarget{ResourceType: resourceType, ResourceId: resourceID, VersionId: versionID},
		State:         commonv1.OperationState_OPERATION_STATE_SUCCEEDED,
		Progress:      &commonv1.OperationProgress{CompletedUnits: 1, TotalUnits: 1, Unit: resourceType, Stage: "complete"},
		Cancellable:   false,
		LogicalIntentRevision: &commonv1.DomainRevision{
			ConsistencyDomainId: domainID,
			Revision:            revision,
		},
		WatchCursor: &commonv1.OperationWatchCursor{OperationId: operationID, EventSequence: 1, Token: cursor[:], ExpireTime: timestamppb.New(at.Add(24 * time.Hour))},
		CreateTime:  timestamppb.New(at),
		UpdateTime:  timestamppb.New(at),
	}
}

func definitionToProto(item definition.Definition) *adminv1.EmbeddingDefinition {
	return &adminv1.EmbeddingDefinition{EmbeddingDefinitionId: string(item.ID), Scope: resourceScopeToProto(item.SpaceID, item.DomainID), Key: item.Key, DisplayName: item.DisplayName, Description: item.Description, ActiveVersionId: string(item.ActiveVersionID), Etag: digestBytes(item.ETag), Labels: copyCatalogStringMap(item.Labels), CreateTime: timestamppb.New(item.CreateTime), UpdateTime: timestamppb.New(item.UpdateTime), DeleteTime: timestampOrNil(item.DeleteTime)}
}

func definitionVersionToProto(item definition.Version) *adminv1.EmbeddingDefinitionVersion {
	bindings := make([]*adminv1.EmbeddingFieldBinding, 0, len(item.FieldBindings))
	for _, binding := range item.FieldBindings {
		bindings = append(bindings, &adminv1.EmbeddingFieldBinding{BindingId: binding.BindingID, OutputName: binding.OutputName, Order: binding.Order, Source: &adminv1.EmbeddingSourceSelector{ValueKind: sourceValueKindToProto(binding.Source.ValueKind), EntityTypeId: binding.Source.EntityTypeID, FieldId: binding.Source.FieldID, DynamicPath: binding.Source.DynamicPath, Subpath: binding.Source.Subpath, Cardinality: sourceCardinalityToProto(binding.Source.Cardinality), Required: binding.Source.Required}})
	}
	resolved := make([]*commonv1.ResolvedDependency, 0, len(item.ResolvedDependencies))
	for _, dependency := range item.ResolvedDependencies {
		resolved = append(resolved, resolvedDependencyToProto(dependency))
	}
	diagnostics := make([]*commonv1.ValidationDiagnostic, 0, len(item.Diagnostics))
	for _, diagnostic := range item.Diagnostics {
		diagnostics = append(diagnostics, validationDiagnosticToProto(diagnostic))
	}
	return &adminv1.EmbeddingDefinitionVersion{EmbeddingDefinitionVersionId: string(item.ID), EmbeddingDefinitionId: string(item.DefinitionID), Version: item.Version, Scope: resourceScopeToProto(item.SpaceID, item.DomainID), EmbeddingTypeId: item.EmbeddingTypeID, EmbeddingTypeFingerprint: digestBytes(item.EmbeddingTypeFingerprint), EmbeddingTypeUsageClaimId: item.EmbeddingTypeUsageClaimID, GenerationMode: generationModeToProto(item.GenerationMode), FieldBindings: bindings, ManagedGenerationProfileVersionId: item.ManagedGenerationProfileVersionID, QueryInferenceProfileVersionId: item.QueryInferenceProfileVersionID, BudgetPolicyVersionId: item.BudgetPolicyVersionID, ResolvedDependencies: resolved, ResolvedParameters: catalogParametersToProto(item.ResolvedParameters), StructuralFingerprint: digestBytes(item.StructuralFingerprint), Lifecycle: lifecycleToProto(item.Lifecycle), Readiness: readinessToProto(item.Readiness), Diagnostics: diagnostics, Etag: digestBytes(item.ETag), CreateRevision: &commonv1.DomainRevision{ConsistencyDomainId: item.DomainID, Revision: item.CreateRevision}, CreateTime: timestamppb.New(item.CreateTime), UpdateTime: timestamppb.New(item.UpdateTime)}
}

func analyzerToProto(item analyzercatalog.Analyzer) *adminv1.Analyzer {
	return &adminv1.Analyzer{AnalyzerId: string(item.ID), Scope: resourceScopeToProto(item.SpaceID, item.DomainID), Key: item.Key, DisplayName: item.DisplayName, Description: item.Description, ActiveVersionId: string(item.ActiveVersionID), BuiltIn: item.BuiltIn, Etag: digestBytes(item.ETag), Labels: copyCatalogStringMap(item.Labels), CreateTime: timestamppb.New(item.CreateTime), UpdateTime: timestamppb.New(item.UpdateTime), DeleteTime: timestampOrNil(item.DeleteTime)}
}

func analyzerVersionToProto(item analyzercatalog.Version) *adminv1.AnalyzerVersion {
	resolved := make([]*commonv1.ResolvedDependency, 0, len(item.ResolvedDependencies))
	for _, dependency := range item.ResolvedDependencies {
		resolved = append(resolved, resolvedDependencyToProto(dependency))
	}
	diagnostics := make([]*commonv1.ValidationDiagnostic, 0, len(item.Diagnostics))
	for _, diagnostic := range item.Diagnostics {
		diagnostics = append(diagnostics, validationDiagnosticToProto(diagnostic))
	}
	return &adminv1.AnalyzerVersion{AnalyzerVersionId: string(item.ID), AnalyzerId: string(item.AnalyzerID), Version: item.Version, Scope: resourceScopeToProto(item.SpaceID, item.DomainID), IndexPipeline: analyzerPipelineToProto(item.IndexPipeline), SearchPipeline: analyzerPipelineToProto(item.SearchPipeline), ResolvedDependencies: resolved, StructuralFingerprint: digestBytes(item.StructuralFingerprint), Lifecycle: lifecycleToProto(item.Lifecycle), Readiness: readinessToProto(item.Readiness), Diagnostics: diagnostics, Etag: digestBytes(item.ETag), CreateRevision: &commonv1.DomainRevision{ConsistencyDomainId: item.DomainID, Revision: item.CreateRevision}, CreateTime: timestamppb.New(item.CreateTime), UpdateTime: timestamppb.New(item.UpdateTime)}
}

func validationDiagnosticToProto(value catalogmodel.ValidationDiagnostic) *commonv1.ValidationDiagnostic {
	severity := commonv1.DiagnosticSeverity_DIAGNOSTIC_SEVERITY_UNSPECIFIED
	switch value.Severity {
	case catalogmodel.DiagnosticInfo:
		severity = commonv1.DiagnosticSeverity_DIAGNOSTIC_SEVERITY_INFO
	case catalogmodel.DiagnosticWarning:
		severity = commonv1.DiagnosticSeverity_DIAGNOSTIC_SEVERITY_WARNING
	case catalogmodel.DiagnosticError:
		severity = commonv1.DiagnosticSeverity_DIAGNOSTIC_SEVERITY_ERROR
	}
	return &commonv1.ValidationDiagnostic{Code: value.Code, Severity: severity, Path: value.Path, Message: value.Message, Metadata: copyCatalogStringMap(value.Metadata)}
}

func generationModeToProto(value definition.GenerationMode) adminv1.EmbeddingGenerationMode {
	switch value {
	case definition.GenerationMycelManaged:
		return adminv1.EmbeddingGenerationMode_EMBEDDING_GENERATION_MODE_MYCEL_MANAGED
	case definition.GenerationExternal:
		return adminv1.EmbeddingGenerationMode_EMBEDDING_GENERATION_MODE_EXTERNAL
	case definition.GenerationEither:
		return adminv1.EmbeddingGenerationMode_EMBEDDING_GENERATION_MODE_EITHER
	default:
		return adminv1.EmbeddingGenerationMode_EMBEDDING_GENERATION_MODE_UNSPECIFIED
	}
}

func generationModeFromProto(value adminv1.EmbeddingGenerationMode) definition.GenerationMode {
	switch value {
	case adminv1.EmbeddingGenerationMode_EMBEDDING_GENERATION_MODE_MYCEL_MANAGED:
		return definition.GenerationMycelManaged
	case adminv1.EmbeddingGenerationMode_EMBEDDING_GENERATION_MODE_EXTERNAL:
		return definition.GenerationExternal
	case adminv1.EmbeddingGenerationMode_EMBEDDING_GENERATION_MODE_EITHER:
		return definition.GenerationEither
	default:
		return ""
	}
}

func sourceValueKindToProto(value definition.SourceValueKind) adminv1.EmbeddingSourceValueKind {
	switch value {
	case definition.SourceNodeProperty:
		return adminv1.EmbeddingSourceValueKind_EMBEDDING_SOURCE_VALUE_KIND_NODE_PROPERTY
	case definition.SourceEdgeProperty:
		return adminv1.EmbeddingSourceValueKind_EMBEDDING_SOURCE_VALUE_KIND_EDGE_PROPERTY
	case definition.SourceEdgePayload:
		return adminv1.EmbeddingSourceValueKind_EMBEDDING_SOURCE_VALUE_KIND_EDGE_PAYLOAD
	case definition.SourceEdgeMeta:
		return adminv1.EmbeddingSourceValueKind_EMBEDDING_SOURCE_VALUE_KIND_EDGE_META
	case definition.SourceDynamicPath:
		return adminv1.EmbeddingSourceValueKind_EMBEDDING_SOURCE_VALUE_KIND_DYNAMIC_PATH
	default:
		return adminv1.EmbeddingSourceValueKind_EMBEDDING_SOURCE_VALUE_KIND_UNSPECIFIED
	}
}

func sourceValueKindFromProto(value adminv1.EmbeddingSourceValueKind) definition.SourceValueKind {
	switch value {
	case adminv1.EmbeddingSourceValueKind_EMBEDDING_SOURCE_VALUE_KIND_NODE_PROPERTY:
		return definition.SourceNodeProperty
	case adminv1.EmbeddingSourceValueKind_EMBEDDING_SOURCE_VALUE_KIND_EDGE_PROPERTY:
		return definition.SourceEdgeProperty
	case adminv1.EmbeddingSourceValueKind_EMBEDDING_SOURCE_VALUE_KIND_EDGE_PAYLOAD:
		return definition.SourceEdgePayload
	case adminv1.EmbeddingSourceValueKind_EMBEDDING_SOURCE_VALUE_KIND_EDGE_META:
		return definition.SourceEdgeMeta
	case adminv1.EmbeddingSourceValueKind_EMBEDDING_SOURCE_VALUE_KIND_DYNAMIC_PATH:
		return definition.SourceDynamicPath
	default:
		return ""
	}
}

func sourceCardinalityToProto(value definition.SourceCardinality) adminv1.EmbeddingSourceCardinality {
	if value == definition.SourceSingle {
		return adminv1.EmbeddingSourceCardinality_EMBEDDING_SOURCE_CARDINALITY_SINGLE
	}
	if value == definition.SourceMultiple {
		return adminv1.EmbeddingSourceCardinality_EMBEDDING_SOURCE_CARDINALITY_MULTIPLE
	}
	return adminv1.EmbeddingSourceCardinality_EMBEDDING_SOURCE_CARDINALITY_UNSPECIFIED
}

func sourceCardinalityFromProto(value adminv1.EmbeddingSourceCardinality) definition.SourceCardinality {
	if value == adminv1.EmbeddingSourceCardinality_EMBEDDING_SOURCE_CARDINALITY_SINGLE {
		return definition.SourceSingle
	}
	if value == adminv1.EmbeddingSourceCardinality_EMBEDDING_SOURCE_CARDINALITY_MULTIPLE {
		return definition.SourceMultiple
	}
	return ""
}

func analyzerPipelineToProto(value analyzercatalog.Pipeline) *adminv1.AnalyzerPipeline {
	characterFilters := make([]*adminv1.AnalyzerComponent, 0, len(value.CharacterFilters))
	for _, component := range value.CharacterFilters {
		characterFilters = append(characterFilters, analyzerComponentToProto(component))
	}
	tokenFilters := make([]*adminv1.AnalyzerComponent, 0, len(value.TokenFilters))
	for _, component := range value.TokenFilters {
		tokenFilters = append(tokenFilters, analyzerComponentToProto(component))
	}
	return &adminv1.AnalyzerPipeline{CharacterFilters: characterFilters, Tokenizer: analyzerComponentToProto(value.Tokenizer), TokenFilters: tokenFilters, EmitPositions: value.EmitPositions, EmitOffsets: value.EmitOffsets, OffsetUnit: value.OffsetUnit}
}

func analyzerPipelineFromProto(value *adminv1.AnalyzerPipeline) (analyzercatalog.Pipeline, error) {
	if value == nil {
		return analyzercatalog.Pipeline{}, status.Error(codes.InvalidArgument, "analyzer pipeline is required")
	}
	characterFilters := make([]analyzercatalog.Component, 0, len(value.GetCharacterFilters()))
	for _, component := range value.GetCharacterFilters() {
		mapped, err := analyzerComponentFromProto(component)
		if err != nil {
			return analyzercatalog.Pipeline{}, err
		}
		characterFilters = append(characterFilters, mapped)
	}
	tokenizer, err := analyzerComponentFromProto(value.GetTokenizer())
	if err != nil {
		return analyzercatalog.Pipeline{}, err
	}
	tokenFilters := make([]analyzercatalog.Component, 0, len(value.GetTokenFilters()))
	for _, component := range value.GetTokenFilters() {
		mapped, err := analyzerComponentFromProto(component)
		if err != nil {
			return analyzercatalog.Pipeline{}, err
		}
		tokenFilters = append(tokenFilters, mapped)
	}
	return analyzercatalog.Pipeline{CharacterFilters: characterFilters, Tokenizer: tokenizer, TokenFilters: tokenFilters, EmitPositions: value.GetEmitPositions(), EmitOffsets: value.GetEmitOffsets(), OffsetUnit: value.GetOffsetUnit()}, nil
}

func analyzerComponentToProto(value analyzercatalog.Component) *adminv1.AnalyzerComponent {
	kind := adminv1.AnalyzerComponentKind_ANALYZER_COMPONENT_KIND_UNSPECIFIED
	switch value.Kind {
	case analyzercatalog.ComponentCharacterFilter:
		kind = adminv1.AnalyzerComponentKind_ANALYZER_COMPONENT_KIND_CHARACTER_FILTER
	case analyzercatalog.ComponentTokenizer:
		kind = adminv1.AnalyzerComponentKind_ANALYZER_COMPONENT_KIND_TOKENIZER
	case analyzercatalog.ComponentTokenFilter:
		kind = adminv1.AnalyzerComponentKind_ANALYZER_COMPONENT_KIND_TOKEN_FILTER
	}
	return &adminv1.AnalyzerComponent{ComponentId: value.ComponentID, Kind: kind, Implementation: value.Implementation, Parameters: catalogParametersToProto(value.Parameters)}
}

func analyzerComponentFromProto(value *adminv1.AnalyzerComponent) (analyzercatalog.Component, error) {
	if value == nil {
		return analyzercatalog.Component{}, status.Error(codes.InvalidArgument, "analyzer component is required")
	}
	kind := analyzercatalog.ComponentKind("")
	switch value.GetKind() {
	case adminv1.AnalyzerComponentKind_ANALYZER_COMPONENT_KIND_CHARACTER_FILTER:
		kind = analyzercatalog.ComponentCharacterFilter
	case adminv1.AnalyzerComponentKind_ANALYZER_COMPONENT_KIND_TOKENIZER:
		kind = analyzercatalog.ComponentTokenizer
	case adminv1.AnalyzerComponentKind_ANALYZER_COMPONENT_KIND_TOKEN_FILTER:
		kind = analyzercatalog.ComponentTokenFilter
	}
	parameters, err := catalogParametersFromProto(value.GetParameters())
	if err != nil {
		return analyzercatalog.Component{}, err
	}
	return analyzercatalog.Component{ComponentID: value.GetComponentId(), Kind: kind, Implementation: value.GetImplementation(), Parameters: parameters}, nil
}

func copyCatalogStringMap(input map[string]string) map[string]string {
	if len(input) == 0 {
		return nil
	}
	out := make(map[string]string, len(input))
	for key, value := range input {
		out[key] = value
	}
	return out
}
