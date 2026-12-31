package admin

import (
	"context"
	"fmt"
	"net"
	"sync"
	"testing"

	"github.com/google/uuid"
	catalogmodel "github.com/myceldb/mycel/internal/catalog/model"
	daemonauth "github.com/myceldb/mycel/internal/daemon/auth"
	definition "github.com/myceldb/mycel/internal/embedding/definition"
	adminv1 "github.com/myceldb/mycel/internal/gen/mycel/admin/v1"
	commonv1 "github.com/myceldb/mycel/internal/gen/mycel/common/v1"
	graphmodel "github.com/myceldb/mycel/internal/graph/model"
	schemamodel "github.com/myceldb/mycel/internal/schema/model"
	schemaservice "github.com/myceldb/mycel/internal/schema/service"
	"github.com/myceldb/mycel/internal/schema/storage"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
)

const adminDefinitionIngressBufferSize = 1 << 20

type adminDefinitionIngressNodeKey struct{}

type adminDefinitionIngressDomainResolver struct {
	spaceID  string
	domainID graphmodel.DomainID
}

func (r adminDefinitionIngressDomainResolver) GetDomain(_ context.Context, id string) (graphmodel.Domain, error) {
	if id != r.domainID.String() {
		return graphmodel.Domain{}, fmt.Errorf("domain is not in the ingress fixture")
	}
	return graphmodel.Domain{ID: r.domainID, SpaceID: uuid.MustParse(r.spaceID)}, nil
}

type adminDefinitionIngressAuthority struct {
	mu       sync.Mutex
	spaceID  string
	domainID graphmodel.DomainID
	schema   schemamodel.DomainSchema
	ingress  string
	leader   string
	barriers []string
	reads    []string
}

func (a *adminDefinitionIngressAuthority) record(ctx context.Context, phase, spaceID string, domainID graphmodel.DomainID) error {
	principal, ok := daemonauth.PrincipalFromContext(ctx)
	if !ok || principal.PrincipalID != "operator-1" || principal.AuthSessionID != "session-1" {
		return fmt.Errorf("forwarded domain read did not preserve the authenticated principal")
	}
	ingress, _ := ctx.Value(adminDefinitionIngressNodeKey{}).(string)
	if ingress != a.ingress || ingress == a.leader || spaceID != a.spaceID || domainID != a.domainID {
		return fmt.Errorf("domain-read route contract mismatch")
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if phase == "barrier" {
		a.barriers = append(a.barriers, a.leader)
	} else {
		a.reads = append(a.reads, a.leader)
	}
	return nil
}

func (a *adminDefinitionIngressAuthority) EnsureLinearizableDomainSchemaRead(ctx context.Context, spaceID string) error {
	return a.record(ctx, "barrier", spaceID, a.domainID)
}

func (a *adminDefinitionIngressAuthority) ReadDomainSchemaTransaction(ctx context.Context, spaceID string, domainID graphmodel.DomainID) (schemamodel.DomainSchema, uint64, uint64, error) {
	if err := a.record(ctx, "read", spaceID, domainID); err != nil {
		return schemamodel.DomainSchema{}, 0, 0, err
	}
	return a.schema, 19, a.schema.Catalog.Revision, nil
}

func (*adminDefinitionIngressAuthority) CommitDomainSchemaTransaction(context.Context, string, schemamodel.DomainSchema, bool, uint64, *uint64, string) (uint64, error) {
	return 0, fmt.Errorf("write is outside this read-only ingress fixture")
}

func (a *adminDefinitionIngressAuthority) counts() (barriers, reads int) {
	a.mu.Lock()
	defer a.mu.Unlock()
	return len(a.barriers), len(a.reads)
}

func TestPublicEmbeddingDefinitionReadsUseAuthoritativeDomainCatalogOnFollowerIngress(t *testing.T) {
	spaceID := uuid.NewString()
	domainID := graphmodel.DomainID(uuid.New())
	definitionID := definition.ID("definition-1")
	versionID := definition.VersionID("version-1")
	definitionItem := definition.Definition{
		ID: definitionID, SpaceID: spaceID, DomainID: domainID.String(), Key: "body", DisplayName: "Body", ETag: "definition-etag", UpdateRevision: 7,
	}
	versionItem := definition.Version{
		ID: versionID, DefinitionID: definitionID, Version: 3, SpaceID: spaceID, DomainID: domainID.String(),
		EmbeddingTypeID: "type-1", GenerationMode: definition.GenerationExternal, Lifecycle: catalogmodel.LifecycleActive,
		Readiness: catalogmodel.ReadinessReady, ETag: "version-etag", UpdateRevision: 8,
	}
	usageItem := catalogmodel.UsageReference{
		Owner:     catalogmodel.ResourceIdentity{ResourceType: "embedding_definition_version", ResourceID: string(definitionID), VersionID: string(versionID), SpaceID: spaceID, DomainID: domainID.String()},
		UsageKind: "embedding_definition_version", OwnerRevision: 8,
	}
	stored := schemamodel.DomainSchema{
		DomainID: domainID,
		Catalog: schemamodel.DomainCatalog{
			Revision:                    19,
			EmbeddingDefinitions:        map[definition.ID]definition.Definition{definitionID: definitionItem},
			EmbeddingDefinitionVersions: map[definition.VersionID]definition.Version{versionID: versionItem},
			Usage:                       []catalogmodel.UsageReference{usageItem},
		},
	}
	authority := &adminDefinitionIngressAuthority{spaceID: spaceID, domainID: domainID, schema: stored, ingress: "node-follower", leader: "node-partition-leader"}
	domainCatalog := schemaservice.NewManager(storage.NewMemoryStore())
	domainCatalog.SetDomainTransactionAuthority(authority)
	domainCatalog.SetDomainSpaceResolver(adminDefinitionIngressDomainResolver{spaceID: spaceID, domainID: domainID})
	service := NewAdminInferenceService(nil, nil, fakeAuthorizer{allowed: true}).WithDomainCatalog(domainCatalog)

	listener := bufconn.Listen(adminDefinitionIngressBufferSize)
	server := grpc.NewServer(grpc.UnaryInterceptor(func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		ctx = daemonauth.ContextWithPrincipal(ctx, daemonauth.Principal{Kind: daemonauth.PrincipalKindHuman, PrincipalID: "operator-1", AuthSessionID: "session-1"})
		ctx = context.WithValue(ctx, adminDefinitionIngressNodeKey{}, authority.ingress)
		return handler(ctx, req)
	}))
	adminv1.RegisterAdminEmbeddingDefinitionServiceServer(server, service)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(func() {
		server.Stop()
		_ = listener.Close()
	})
	conn, err := grpc.NewClient("passthrough:///definition-follower-ingress", grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return listener.Dial() }), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("dial public embedding definition API: %v", err)
	}
	defer conn.Close()
	api := adminv1.NewAdminEmbeddingDefinitionServiceClient(conn)
	scope := &commonv1.ResourceScope{SpaceId: spaceID, DomainId: domainID.String()}

	gotDefinition, err := api.GetEmbeddingDefinition(context.Background(), &adminv1.GetEmbeddingDefinitionRequest{Scope: scope, EmbeddingDefinitionId: string(definitionID)})
	if err != nil || gotDefinition.GetEmbeddingDefinition().GetEmbeddingDefinitionId() != string(definitionID) {
		t.Fatalf("GetEmbeddingDefinition response=%v err=%v", gotDefinition, err)
	}
	listedDefinitions, err := api.ListEmbeddingDefinitions(context.Background(), &adminv1.ListEmbeddingDefinitionsRequest{Scope: scope})
	if err != nil || len(listedDefinitions.GetEmbeddingDefinitions()) != 1 || listedDefinitions.GetEmbeddingDefinitions()[0].GetEmbeddingDefinitionId() != string(definitionID) {
		t.Fatalf("ListEmbeddingDefinitions response=%v err=%v", listedDefinitions, err)
	}
	gotVersion, err := api.GetEmbeddingDefinitionVersion(context.Background(), &adminv1.GetEmbeddingDefinitionVersionRequest{Scope: scope, EmbeddingDefinitionVersionId: string(versionID)})
	if err != nil || gotVersion.GetEmbeddingDefinitionVersion().GetEmbeddingDefinitionVersionId() != string(versionID) {
		t.Fatalf("GetEmbeddingDefinitionVersion response=%v err=%v", gotVersion, err)
	}
	listedVersions, err := api.ListEmbeddingDefinitionVersions(context.Background(), &adminv1.ListEmbeddingDefinitionVersionsRequest{Scope: scope, EmbeddingDefinitionId: string(definitionID)})
	if err != nil || len(listedVersions.GetEmbeddingDefinitionVersions()) != 1 || listedVersions.GetEmbeddingDefinitionVersions()[0].GetEmbeddingDefinitionVersionId() != string(versionID) {
		t.Fatalf("ListEmbeddingDefinitionVersions response=%v err=%v", listedVersions, err)
	}
	listedUsage, err := api.ListEmbeddingDefinitionUsage(context.Background(), &adminv1.ListEmbeddingDefinitionUsageRequest{Scope: scope, EmbeddingDefinitionId: string(definitionID)})
	if err != nil || len(listedUsage.GetUsage()) != 1 || listedUsage.GetUsage()[0].GetUsageKind() != usageItem.UsageKind {
		t.Fatalf("ListEmbeddingDefinitionUsage response=%v err=%v", listedUsage, err)
	}

	barriers, reads := authority.counts()
	if barriers != 5 || reads != 5 {
		t.Fatalf("authoritative schema calls barriers=%d reads=%d, want 5 each", barriers, reads)
	}
	if authority.ingress == authority.leader {
		t.Fatalf("fixture did not use distinct follower and partition leader: ingress=%q leader=%q", authority.ingress, authority.leader)
	}
}

var _ schemaservice.DomainTransactionAuthority = (*adminDefinitionIngressAuthority)(nil)
