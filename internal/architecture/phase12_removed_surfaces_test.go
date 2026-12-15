package architecture_test

import (
	"testing"

	_ "github.com/myceldb/mycel/internal/gen/mycel/admin/v1"
	_ "github.com/myceldb/mycel/internal/gen/mycel/client/v1"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
)

func TestPhase12RemovedServiceDescriptorsAreAbsent(t *testing.T) {
	for _, name := range []protoreflect.FullName{
		"mycel.client.v1.SemanticService",
		"mycel.client.v1.SearchService",
		"mycel.admin.v1.AdminSemanticService",
		"mycel.admin.v1.AdminSemanticMaintenanceService",
		"mycel.admin.v1.AdminSemanticMigrationService",
		"mycel.admin.v1.AdminLexicalMaintenanceService",
		"mycel.admin.v1.AdminIntelligenceAccessProfileService",
		"mycel.admin.v1.AdminIntelligenceAccessCredentialService",
		"mycel.admin.v1.AdminIntelligenceAccessGrantService",
		"mycel.admin.v1.AdminIntelligenceAccessPolicyService",
		"mycel.admin.v1.AdminIntelligenceAccessUsageService",
	} {
		if descriptor, err := protoregistry.GlobalFiles.FindDescriptorByName(name); err == nil {
			t.Fatalf("removed descriptor %s is registered as %T", name, descriptor)
		}
	}
}

func TestPhase12ReplacementDescriptorsRemainAvailable(t *testing.T) {
	for _, name := range []protoreflect.FullName{
		"mycel.client.v1.RetrievalService",
		"mycel.client.v1.QueryService",
		"mycel.admin.v1.AdminInferenceProfileService",
		"mycel.admin.v1.AdminInferenceCredentialService",
		"mycel.admin.v1.AdminInferenceAuthorizationService",
		"mycel.admin.v1.AdminInferenceBudgetService",
		"mycel.admin.v1.AdminInferenceAttemptService",
		"mycel.admin.v1.AdminRetrievalMaintenanceService",
		"mycel.admin.v1.AdminRetrievalStorageService",
	} {
		if _, err := protoregistry.GlobalFiles.FindDescriptorByName(name); err != nil {
			t.Fatalf("replacement descriptor %s is unavailable: %v", name, err)
		}
	}
}

func TestPhase12DomainDescriptorDoesNotExposeSemanticMode(t *testing.T) {
	descriptor, err := protoregistry.GlobalFiles.FindDescriptorByName("mycel.client.v1.Domain")
	if err != nil {
		t.Fatalf("find Domain descriptor: %v", err)
	}
	message, ok := descriptor.(protoreflect.MessageDescriptor)
	if !ok {
		t.Fatalf("Domain descriptor type = %T", descriptor)
	}
	if field := message.Fields().ByName("semantic_mode"); field != nil {
		t.Fatalf("removed Domain.semantic_mode field remains registered at number %d", field.Number())
	}
}
