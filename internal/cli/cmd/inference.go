package cmd

import (
	"encoding/json"
	"fmt"
	"os"
	"strings"

	"github.com/myceldb/mycel/internal/cli/app"
	adminv1 "github.com/myceldb/mycel/internal/gen/mycel/admin/v1"
	domainsemantic "github.com/myceldb/mycel/internal/semantic/model"
	"github.com/spf13/cobra"
	"google.golang.org/protobuf/types/known/structpb"
	"gopkg.in/yaml.v3"
)

type inferencePackageDocument struct {
	Name                      string                              `json:"name" yaml:"name"`
	Version                   string                              `json:"version" yaml:"version"`
	Source                    string                              `json:"source" yaml:"source"`
	Checksum                  string                              `json:"checksum" yaml:"checksum"`
	ModelEndpoints            []domainsemantic.ModelEndpoint      `json:"model_endpoints" yaml:"model_endpoints"`
	Models                    []domainsemantic.InferenceModel     `json:"models" yaml:"models"`
	VectorStores              []domainsemantic.VectorStoreBackend `json:"vector_stores" yaml:"vector_stores"`
	ModelEndpointCapabilities []capabilityDefinition              `json:"model_endpoint_capabilities" yaml:"model_endpoint_capabilities"`
}

type capabilityDefinition struct {
	ModelEndpoint     string                   `json:"model_endpoint" yaml:"model_endpoint"`
	ModelEndpointID   string                   `json:"model_endpoint_id" yaml:"model_endpoint_id"`
	Model             string                   `json:"model" yaml:"model"`
	ModelID           string                   `json:"model_id" yaml:"model_id"`
	Operation         domainsemantic.Operation `json:"operation" yaml:"operation"`
	Enabled           *bool                    `json:"enabled" yaml:"enabled"`
	ModelNameOverride string                   `json:"model_name_override" yaml:"model_name_override"`
	Metadata          map[string]any           `json:"metadata" yaml:"metadata"`
}

func NewInferenceCommand(a *app.App) *cobra.Command {
	cmd := &cobra.Command{Use: "inference", Short: "Provision inference endpoints, models, credentials, profiles, grants, policies, decisions, and usage"}
	cmd.AddCommand(
		newInferencePackageCommand(a),
		newInferenceModelEndpointCommand(a),
		newInferenceModelCommand(a),
		newInferenceVectorStoreCommand(a),
		newInferenceCapabilityCommand(a),
	)
	return cmd
}

func newInferencePackageCommand(a *app.App) *cobra.Command {
	cmd := &cobra.Command{Use: "package", Aliases: []string{"packages"}, Short: "Manage inference definition packages"}
	cmd.AddCommand(newInferencePackageApplyCommand(a), newInferencePackageListCommand(a))
	return cmd
}

func newInferencePackageApplyCommand(a *app.App) *cobra.Command {
	return &cobra.Command{Use: "apply FILE", Short: "Apply inference definitions from a YAML or JSON package", Args: cobra.ExactArgs(1), RunE: func(cmd *cobra.Command, args []string) error {
		return runDaemonInferencePackageApply(cmd, a, args[0])
	}}
}

func runDaemonInferencePackageApply(cmd *cobra.Command, a *app.App, filePath string) error {
	conn, authCtx, _, err := loginDaemonOperator(cmd.Context(), a)
	if err != nil {
		return err
	}
	defer conn.Close()
	raw, err := os.ReadFile(filePath)
	if err != nil {
		return err
	}
	var doc inferencePackageDocument
	if err := unmarshalYAMLWithJSONTags(raw, &doc); err != nil {
		return fmt.Errorf("invalid inference package: %w", err)
	}
	if strings.TrimSpace(doc.Name) == "" || strings.TrimSpace(doc.Version) == "" {
		return fmt.Errorf("invalid inference package: name and version are required")
	}
	req := &adminv1.AdminInferenceCatalogServiceApplyInferencePackageRequest{Name: doc.Name, Version: doc.Version, Source: firstNonEmpty(doc.Source, filePath), Checksum: doc.Checksum}
	for _, endpoint := range doc.ModelEndpoints {
		req.ModelEndpoints = append(req.ModelEndpoints, adminModelEndpointFromDomain(endpoint))
	}
	for _, model := range doc.Models {
		req.Models = append(req.Models, adminInferenceModelFromDomain(model))
	}
	for _, vectorStore := range doc.VectorStores {
		req.VectorStores = append(req.VectorStores, adminVectorStoreFromDomain(vectorStore))
	}
	for _, cap := range doc.ModelEndpointCapabilities {
		req.ModelEndpointCapabilities = append(req.ModelEndpointCapabilities, adminCapabilityDefinitionFromCLI(cap))
	}
	res, err := adminv1.NewAdminInferenceCatalogServiceClient(conn).ApplyInferencePackage(authCtx, req)
	if err != nil {
		return err
	}
	return a.Print(res, fmt.Sprintf("inference package applied: %s@%s\n", res.GetPackage().GetName(), res.GetPackage().GetVersion()))
}

func newInferencePackageListCommand(a *app.App) *cobra.Command {
	var pageSize int32
	var pageToken string
	cmd := &cobra.Command{Use: "list", Short: "List inference packages via daemon gRPC", RunE: func(cmd *cobra.Command, args []string) error {
		conn, authCtx, _, err := loginDaemonOperator(cmd.Context(), a)
		if err != nil {
			return err
		}
		defer conn.Close()
		res, err := adminv1.NewAdminInferenceCatalogServiceClient(conn).ListInferencePackages(authCtx, &adminv1.AdminInferenceCatalogServiceListInferencePackagesRequest{PageSize: pageSize, PageToken: pageToken})
		if err != nil {
			return err
		}
		if a.Output == "json" {
			return a.Print(res, "")
		}
		for _, pkg := range res.GetPackages() {
			fmt.Printf("%s\t%s@%s\n", pkg.GetInferencePackageId(), pkg.GetName(), pkg.GetVersion())
		}
		if res.GetNextPageToken() != "" {
			fmt.Printf("next page token: %s\n", res.GetNextPageToken())
		}
		return nil
	}}
	cmd.Flags().Int32Var(&pageSize, "page-size", 100, "page size")
	cmd.Flags().StringVar(&pageToken, "page-token", "", "page token")
	return cmd
}

func newInferenceCapabilityCommand(a *app.App) *cobra.Command {
	cmd := &cobra.Command{Use: "capability", Aliases: []string{"capabilities"}, Short: "Manage model endpoint capabilities"}
	cmd.AddCommand(newInferenceCapabilityListCommand(a), newInferenceCapabilityAddCommand(a), newInferenceCapabilitySetEnabledCommand(a, true), newInferenceCapabilitySetEnabledCommand(a, false), newInferenceCapabilityDeleteCommand(a))
	return cmd
}

func newInferenceCapabilityListCommand(a *app.App) *cobra.Command {
	var pageSize int32
	var pageToken, operation string
	var includeDisabled bool
	cmd := &cobra.Command{Use: "list", Short: "List model endpoint capabilities via daemon gRPC", RunE: func(cmd *cobra.Command, args []string) error {
		conn, authCtx, _, err := loginDaemonOperator(cmd.Context(), a)
		if err != nil {
			return err
		}
		defer conn.Close()
		res, err := adminv1.NewAdminInferenceCatalogServiceClient(conn).ListModelEndpointCapabilities(authCtx, &adminv1.AdminInferenceCatalogServiceListModelEndpointCapabilitiesRequest{PageSize: pageSize, PageToken: pageToken, Operation: operation, IncludeDisabled: includeDisabled})
		if err != nil {
			return err
		}
		if a.Output == "json" {
			return a.Print(res, "")
		}
		for _, cap := range res.GetModelEndpointCapabilities() {
			fmt.Printf("%s\tendpoint=%s\tmodel=%s\t%s\tenabled=%t\n", cap.GetModelEndpointCapabilityId(), cap.GetModelEndpointId(), cap.GetModelId(), cap.GetOperation(), cap.GetEnabled())
		}
		if res.GetNextPageToken() != "" {
			fmt.Printf("next page token: %s\n", res.GetNextPageToken())
		}
		return nil
	}}
	cmd.Flags().Int32Var(&pageSize, "page-size", 100, "page size")
	cmd.Flags().StringVar(&pageToken, "page-token", "", "page token")
	cmd.Flags().StringVar(&operation, "operation", "", "operation filter")
	cmd.Flags().BoolVar(&includeDisabled, "include-disabled", false, "include disabled capabilities")
	return cmd
}

func newInferenceCapabilitySetEnabledCommand(a *app.App, enabled bool) *cobra.Command {
	use := "disable CAPABILITY_ID"
	if enabled {
		use = "enable CAPABILITY_ID"
	}
	return &cobra.Command{Use: use, Short: "Enable or disable a model endpoint capability via daemon gRPC", Args: cobra.ExactArgs(1), RunE: func(cmd *cobra.Command, args []string) error {
		conn, authCtx, _, err := loginDaemonOperator(cmd.Context(), a)
		if err != nil {
			return err
		}
		defer conn.Close()
		res, err := adminv1.NewAdminInferenceCatalogServiceClient(conn).SetModelEndpointCapabilityEnabled(authCtx, &adminv1.AdminInferenceCatalogServiceSetModelEndpointCapabilityEnabledRequest{ModelEndpointCapabilityId: args[0], Enabled: enabled})
		if err != nil {
			return err
		}
		return a.Print(res, fmt.Sprintf("model endpoint capability %s: enabled=%t\n", res.GetModelEndpointCapability().GetModelEndpointCapabilityId(), res.GetModelEndpointCapability().GetEnabled()))
	}}
}

func newInferenceCapabilityDeleteCommand(a *app.App) *cobra.Command {
	return &cobra.Command{Use: "delete CAPABILITY_ID", Aliases: []string{"rm", "remove"}, Short: "Hard-delete an unreferenced model endpoint capability", Args: cobra.ExactArgs(1), RunE: func(cmd *cobra.Command, args []string) error {
		conn, authCtx, _, err := loginDaemonOperator(cmd.Context(), a)
		if err != nil {
			return err
		}
		defer conn.Close()
		res, err := adminv1.NewAdminInferenceCatalogServiceClient(conn).DeleteModelEndpointCapability(authCtx, &adminv1.AdminInferenceCatalogServiceDeleteModelEndpointCapabilityRequest{ModelEndpointCapabilityId: args[0]})
		if err != nil {
			return err
		}
		return a.Print(res, fmt.Sprintf("model endpoint capability deleted: %s\n", res.GetModelEndpointCapabilityId()))
	}}
}

func newInferenceCapabilityAddCommand(a *app.App) *cobra.Command {
	return &cobra.Command{Use: "add", Short: "Deprecated embedded capability provisioning", Deprecated: "use `inference package apply` to provision capabilities through the daemon", RunE: func(cmd *cobra.Command, args []string) error {
		return fmt.Errorf("embedded capability add is no longer supported; use `inference package apply`")
	}}
}

func newInferenceModelEndpointCommand(a *app.App) *cobra.Command {
	cmd := &cobra.Command{Use: "endpoint", Aliases: []string{"endpoints", "model-endpoint", "model-endpoints"}, Short: "Manage model endpoints"}
	cmd.AddCommand(newInferenceModelEndpointListCommand(a), newInferenceModelEndpointSetEnabledCommand(a, true), newInferenceModelEndpointSetEnabledCommand(a, false), newInferenceModelEndpointDeleteCommand(a))
	return cmd
}

func newInferenceModelEndpointListCommand(a *app.App) *cobra.Command {
	var pageSize int32
	var pageToken string
	var includeDisabled bool
	cmd := &cobra.Command{Use: "list", Short: "List model endpoints via daemon gRPC", RunE: func(cmd *cobra.Command, args []string) error {
		conn, authCtx, _, err := loginDaemonOperator(cmd.Context(), a)
		if err != nil {
			return err
		}
		defer conn.Close()
		res, err := adminv1.NewAdminInferenceCatalogServiceClient(conn).ListModelEndpoints(authCtx, &adminv1.AdminInferenceCatalogServiceListModelEndpointsRequest{PageSize: pageSize, PageToken: pageToken, IncludeDisabled: includeDisabled})
		if err != nil {
			return err
		}
		if a.Output == "json" {
			return a.Print(res, "")
		}
		for _, endpoint := range res.GetModelEndpoints() {
			fmt.Printf("%s\t%s\t%s\tenabled=%t\n", endpoint.GetModelEndpointId(), endpoint.GetKey(), endpoint.GetConnectorType(), endpoint.GetEnabled())
		}
		if res.GetNextPageToken() != "" {
			fmt.Printf("next page token: %s\n", res.GetNextPageToken())
		}
		return nil
	}}
	cmd.Flags().Int32Var(&pageSize, "page-size", 100, "page size")
	cmd.Flags().StringVar(&pageToken, "page-token", "", "page token")
	cmd.Flags().BoolVar(&includeDisabled, "include-disabled", false, "include disabled endpoints")
	return cmd
}

func newInferenceModelEndpointSetEnabledCommand(a *app.App, enabled bool) *cobra.Command {
	use := "disable ENDPOINT"
	if enabled {
		use = "enable ENDPOINT"
	}
	return &cobra.Command{Use: use, Short: "Enable or disable a model endpoint via daemon gRPC", Args: cobra.ExactArgs(1), RunE: func(cmd *cobra.Command, args []string) error {
		conn, authCtx, _, err := loginDaemonOperator(cmd.Context(), a)
		if err != nil {
			return err
		}
		defer conn.Close()
		res, err := adminv1.NewAdminInferenceCatalogServiceClient(conn).SetModelEndpointEnabled(authCtx, &adminv1.AdminInferenceCatalogServiceSetModelEndpointEnabledRequest{ModelEndpoint: args[0], Enabled: enabled})
		if err != nil {
			return err
		}
		return a.Print(res, fmt.Sprintf("model endpoint %s: enabled=%t\n", res.GetModelEndpoint().GetKey(), res.GetModelEndpoint().GetEnabled()))
	}}
}

func newInferenceModelEndpointDeleteCommand(a *app.App) *cobra.Command {
	return &cobra.Command{Use: "delete ENDPOINT", Aliases: []string{"rm", "remove"}, Short: "Hard-delete an unreferenced model endpoint", Args: cobra.ExactArgs(1), RunE: func(cmd *cobra.Command, args []string) error {
		conn, authCtx, _, err := loginDaemonOperator(cmd.Context(), a)
		if err != nil {
			return err
		}
		defer conn.Close()
		res, err := adminv1.NewAdminInferenceCatalogServiceClient(conn).DeleteModelEndpoint(authCtx, &adminv1.AdminInferenceCatalogServiceDeleteModelEndpointRequest{ModelEndpoint: args[0]})
		if err != nil {
			return err
		}
		return a.Print(res, fmt.Sprintf("model endpoint deleted: %s\n", res.GetModelEndpointId()))
	}}
}

func newInferenceModelCommand(a *app.App) *cobra.Command {
	cmd := &cobra.Command{Use: "model", Aliases: []string{"models"}, Short: "Manage inference models"}
	cmd.AddCommand(newInferenceModelListCommand(a), newInferenceModelDeleteCommand(a))
	return cmd
}

func newInferenceModelListCommand(a *app.App) *cobra.Command {
	var pageSize int32
	var pageToken, kind string
	cmd := &cobra.Command{Use: "list", Short: "List inference models via daemon gRPC", RunE: func(cmd *cobra.Command, args []string) error {
		conn, authCtx, _, err := loginDaemonOperator(cmd.Context(), a)
		if err != nil {
			return err
		}
		defer conn.Close()
		res, err := adminv1.NewAdminInferenceCatalogServiceClient(conn).ListModels(authCtx, &adminv1.AdminInferenceCatalogServiceListModelsRequest{PageSize: pageSize, PageToken: pageToken, Kind: kind})
		if err != nil {
			return err
		}
		if a.Output == "json" {
			return a.Print(res, "")
		}
		for _, model := range res.GetModels() {
			fmt.Printf("%s\t%s\tkind=%s\tdimensions=%d\n", model.GetModelId(), model.GetKey(), model.GetKind(), model.GetDimensions())
		}
		if res.GetNextPageToken() != "" {
			fmt.Printf("next page token: %s\n", res.GetNextPageToken())
		}
		return nil
	}}
	cmd.Flags().Int32Var(&pageSize, "page-size", 100, "page size")
	cmd.Flags().StringVar(&pageToken, "page-token", "", "page token")
	cmd.Flags().StringVar(&kind, "kind", "", "model kind filter: generative, embedding, reranker")
	return cmd
}

func newInferenceModelDeleteCommand(a *app.App) *cobra.Command {
	return &cobra.Command{Use: "delete MODEL", Aliases: []string{"rm", "remove"}, Short: "Hard-delete an unreferenced inference model", Args: cobra.ExactArgs(1), RunE: func(cmd *cobra.Command, args []string) error {
		conn, authCtx, _, err := loginDaemonOperator(cmd.Context(), a)
		if err != nil {
			return err
		}
		defer conn.Close()
		res, err := adminv1.NewAdminInferenceCatalogServiceClient(conn).DeleteModel(authCtx, &adminv1.AdminInferenceCatalogServiceDeleteModelRequest{Model: args[0]})
		if err != nil {
			return err
		}
		return a.Print(res, fmt.Sprintf("model deleted: %s\n", res.GetModelId()))
	}}
}

func newInferenceVectorStoreCommand(a *app.App) *cobra.Command {
	cmd := &cobra.Command{Use: "vector-store", Aliases: []string{"vector-stores"}, Short: "Manage vector stores"}
	cmd.AddCommand(newInferenceVectorStoreListCommand(a), newInferenceVectorStoreSetEnabledCommand(a, true), newInferenceVectorStoreSetEnabledCommand(a, false), newInferenceVectorStoreDeleteCommand(a))
	return cmd
}

func newInferenceVectorStoreListCommand(a *app.App) *cobra.Command {
	var pageSize int32
	var pageToken string
	var includeDisabled bool
	cmd := &cobra.Command{Use: "list", Short: "List vector stores via daemon gRPC", RunE: func(cmd *cobra.Command, args []string) error {
		conn, authCtx, _, err := loginDaemonOperator(cmd.Context(), a)
		if err != nil {
			return err
		}
		defer conn.Close()
		res, err := adminv1.NewAdminInferenceCatalogServiceClient(conn).ListVectorStores(authCtx, &adminv1.AdminInferenceCatalogServiceListVectorStoresRequest{PageSize: pageSize, PageToken: pageToken, IncludeDisabled: includeDisabled})
		if err != nil {
			return err
		}
		if a.Output == "json" {
			return a.Print(res, "")
		}
		for _, store := range res.GetVectorStores() {
			fmt.Printf("%s\t%s\t%s\tenabled=%t\n", store.GetVectorStoreId(), store.GetKey(), store.GetType(), store.GetEnabled())
		}
		if res.GetNextPageToken() != "" {
			fmt.Printf("next page token: %s\n", res.GetNextPageToken())
		}
		return nil
	}}
	cmd.Flags().Int32Var(&pageSize, "page-size", 100, "page size")
	cmd.Flags().StringVar(&pageToken, "page-token", "", "page token")
	cmd.Flags().BoolVar(&includeDisabled, "include-disabled", false, "include disabled vector stores")
	return cmd
}

func newInferenceVectorStoreSetEnabledCommand(a *app.App, enabled bool) *cobra.Command {
	use := "disable VECTOR_STORE"
	if enabled {
		use = "enable VECTOR_STORE"
	}
	return &cobra.Command{Use: use, Short: "Enable or disable a vector store via daemon gRPC", Args: cobra.ExactArgs(1), RunE: func(cmd *cobra.Command, args []string) error {
		conn, authCtx, _, err := loginDaemonOperator(cmd.Context(), a)
		if err != nil {
			return err
		}
		defer conn.Close()
		res, err := adminv1.NewAdminInferenceCatalogServiceClient(conn).SetVectorStoreEnabled(authCtx, &adminv1.AdminInferenceCatalogServiceSetVectorStoreEnabledRequest{VectorStore: args[0], Enabled: enabled})
		if err != nil {
			return err
		}
		return a.Print(res, fmt.Sprintf("vector store %s: enabled=%t\n", res.GetVectorStore().GetKey(), res.GetVectorStore().GetEnabled()))
	}}
}

func newInferenceVectorStoreDeleteCommand(a *app.App) *cobra.Command {
	return &cobra.Command{Use: "delete VECTOR_STORE", Aliases: []string{"rm", "remove"}, Short: "Hard-delete an unreferenced vector store", Args: cobra.ExactArgs(1), RunE: func(cmd *cobra.Command, args []string) error {
		conn, authCtx, _, err := loginDaemonOperator(cmd.Context(), a)
		if err != nil {
			return err
		}
		defer conn.Close()
		res, err := adminv1.NewAdminInferenceCatalogServiceClient(conn).DeleteVectorStore(authCtx, &adminv1.AdminInferenceCatalogServiceDeleteVectorStoreRequest{VectorStore: args[0]})
		if err != nil {
			return err
		}
		return a.Print(res, fmt.Sprintf("vector store deleted: %s\n", res.GetVectorStoreId()))
	}}
}

func adminModelEndpointFromDomain(endpoint domainsemantic.ModelEndpoint) *adminv1.ModelEndpoint {
	id := ""
	if endpoint.ID != [16]byte{} {
		id = endpoint.ID.String()
	}
	return &adminv1.ModelEndpoint{ModelEndpointId: id, Key: endpoint.Key, Name: endpoint.Name, ConnectorType: string(endpoint.ConnectorType), EndpointUrl: endpoint.EndpointURL, NetworkClass: string(endpoint.NetworkClass), PrivacyClass: string(endpoint.PrivacyClass), AuthModes: stringsFromSemanticAuthModes(endpoint.AuthModes), Operations: stringsFromSemanticOperations(endpoint.Operations), Enabled: endpoint.Enabled, Metadata: cliProtoStruct(endpoint.Metadata)}
}

func adminInferenceModelFromDomain(model domainsemantic.InferenceModel) *adminv1.InferenceModel {
	id := ""
	if model.ID != [16]byte{} {
		id = model.ID.String()
	}
	return &adminv1.InferenceModel{ModelId: id, Key: model.Key, Kind: string(model.Kind), ModelName: model.ModelName, ConnectorTypes: stringsFromSemanticConnectorTypes(model.ConnectorTypes), Dimensions: int32(model.Dimensions), InputModalities: append([]string(nil), model.InputModalities...), OutputModalities: append([]string(nil), model.OutputModalities...), VectorSpaceKey: model.VectorSpaceKey, Metadata: cliProtoStruct(model.Metadata)}
}

func adminVectorStoreFromDomain(store domainsemantic.VectorStoreBackend) *adminv1.VectorStore {
	id := ""
	if store.ID != [16]byte{} {
		id = store.ID.String()
	}
	return &adminv1.VectorStore{VectorStoreId: id, Key: store.Key, Name: store.Name, Type: string(store.Type), PrivacyClass: string(store.PrivacyClass), Enabled: store.Enabled, Config: cliProtoStruct(store.Config)}
}

func adminCapabilityDefinitionFromCLI(def capabilityDefinition) *adminv1.ModelEndpointCapabilityDefinition {
	enabled := true
	if def.Enabled != nil {
		enabled = *def.Enabled
	}
	return &adminv1.ModelEndpointCapabilityDefinition{ModelEndpoint: def.ModelEndpoint, ModelEndpointId: def.ModelEndpointID, Model: def.Model, ModelId: def.ModelID, Operation: string(def.Operation), Enabled: &enabled, ModelNameOverride: def.ModelNameOverride, Metadata: cliProtoStruct(def.Metadata)}
}

func cliProtoStruct(value map[string]any) *structpb.Struct {
	if value == nil {
		value = map[string]any{}
	}
	out, err := structpb.NewStruct(value)
	if err != nil {
		return &structpb.Struct{}
	}
	return out
}

func stringsFromSemanticAuthModes(values []domainsemantic.AuthMode) []string {
	out := make([]string, 0, len(values))
	for _, value := range values {
		out = append(out, string(value))
	}
	return out
}

func stringsFromSemanticOperations(values []domainsemantic.Operation) []string {
	out := make([]string, 0, len(values))
	for _, value := range values {
		out = append(out, string(value))
	}
	return out
}

func stringsFromSemanticConnectorTypes(values []domainsemantic.ConnectorType) []string {
	out := make([]string, 0, len(values))
	for _, value := range values {
		out = append(out, string(value))
	}
	return out
}

func unmarshalYAMLWithJSONTags(raw []byte, out any) error {
	var generic any
	if err := yaml.Unmarshal(raw, &generic); err != nil {
		return err
	}
	normalized := normalizeYAMLValue(generic)
	asJSON, err := json.Marshal(normalized)
	if err != nil {
		return err
	}
	return json.Unmarshal(asJSON, out)
}

func normalizeYAMLValue(value any) any {
	switch typed := value.(type) {
	case map[string]any:
		out := make(map[string]any, len(typed))
		for key, value := range typed {
			out[key] = normalizeYAMLValue(value)
		}
		return out
	case map[any]any:
		out := make(map[string]any, len(typed))
		for key, value := range typed {
			out[fmt.Sprint(key)] = normalizeYAMLValue(value)
		}
		return out
	case []any:
		out := make([]any, len(typed))
		for i, value := range typed {
			out[i] = normalizeYAMLValue(value)
		}
		return out
	default:
		return value
	}
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if strings.TrimSpace(value) != "" {
			return strings.TrimSpace(value)
		}
	}
	return ""
}
