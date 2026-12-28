package app

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/myceldb/mycel/internal/clustering/backend"
	"github.com/myceldb/mycel/internal/clustering/consensus"
	identity "github.com/myceldb/mycel/internal/identity/model"
	inferenceruntime "github.com/myceldb/mycel/internal/inference/runtime"
	semanticmodel "github.com/myceldb/mycel/internal/semantic/model"
	semanticservice "github.com/myceldb/mycel/internal/semantic/service"
	storesemantic "github.com/myceldb/mycel/internal/semantic/storage"
	spacemodel "github.com/myceldb/mycel/internal/space/model"
	spaceservice "github.com/myceldb/mycel/internal/space/service"
)

const mycel483SoakSpaceCount = 30

// TestMycel483SoakReadinessPreflight validates the local fixture and readiness
// gates for a future resource-growth soak. It is opt-in because it starts a
// disposable three-node in-process Raft cluster. MYCEL_483_LONG_SOAK=1 also
// runs the configurable measurement, restart, and failover phases (defaults:
// two 60-minute semantic windows, 10 minutes of explicit semantic idle, and
// 10 minutes of isolated terminal automation-history scans). Long mode uses
// the daemon-default 5-second maintenance cadence (the short preflight keeps
// its faster readiness cadence). The automation
// profile is local synthetic file-store history, not replicated automation
// execution. Durations and sample/work cadence can be overridden with the
// MYCEL_483_* variables in mycel483_soak_workload_test.go. Long-soak mode
// exercises the daemon-default automatic snapshot policy unless the explicit
// snapshot-profile diagnostic is selected.
//
// Run only after approval:
// MYCEL_483_SOAK_PREFLIGHT=1 go test ./internal/daemon/app -run '^TestMycel483SoakReadinessPreflight$' -count=1
// MYCEL_483_LONG_SOAK=1 go test ./internal/daemon/app -run '^TestMycel483SoakReadinessPreflight$' -count=1
func TestMycel483SoakReadinessPreflight(t *testing.T) {
	longSoak := os.Getenv("MYCEL_483_LONG_SOAK") == "1"
	if !longSoak && os.Getenv("MYCEL_483_SOAK_PREFLIGHT") != "1" {
		t.Skip("set MYCEL_483_SOAK_PREFLIGHT=1 or MYCEL_483_LONG_SOAK=1 to start the disposable local cluster")
	}
	soakConfig := mycel483DefaultSoakConfig()
	if longSoak {
		var err error
		soakConfig, err = mycel483SoakConfigFromEnv()
		if err != nil {
			t.Fatalf("invalid soak configuration: %v", err)
		}
	}
	ctxTimeout := 90 * time.Second
	if longSoak {
		ctxTimeout = soakConfig.totalTimeout()
	}
	ctx, cancel := context.WithTimeout(context.Background(), ctxTimeout)
	defer cancel()
	noCall := &mycel483NoCallInvoker{}
	maintenanceInterval := 25 * time.Millisecond
	if longSoak {
		maintenanceInterval = soakConfig.MaintenanceInterval
	}
	cluster := newPhaseDIntegrationCluster(t, 1)
	if longSoak {
		// Keep local snapshot serialization and profiling pauses from triggering
		// spurious elections during the long workload.
		cluster.electionTick = 500
		if os.Getenv("MYCEL_483_SNAPSHOT_PROFILE") != "1" {
			cluster.snapshotPolicy = consensus.SnapshotPolicy{
				SnapshotEntries:  soakConfig.SnapshotEntries,
				SnapshotInterval: soakConfig.SnapshotInterval,
				MaxLogBytes:      soakConfig.SnapshotMaxLogBytes,
				MinRetainEntries: soakConfig.SnapshotMinRetainEntries,
			}
			t.Logf("automatic snapshot soak policy: %+v", cluster.snapshotPolicy)
		}
	}
	cluster.semanticConfig = semanticservice.Config{
		MaintenanceConfig: semanticservice.MaintenanceConfig{
			Enabled:                    true,
			AnalyzerInterval:           maintenanceInterval,
			WorkerInterval:             maintenanceInterval,
			WorkerCount:                1,
			MaxBatchSize:               8,
			MaxConcurrentProviderCalls: 1,
		},
		InferenceInvoker: noCall,
	}
	t.Cleanup(func() {
		for _, node := range cluster.nodes {
			if node.semantic != nil {
				_ = node.semantic.Stop(context.Background())
			}
		}
		cluster.close()
	})
	cluster.start(ctx, t)
	cluster.waitForLeaders(ctx, t)
	for nodeID, node := range cluster.nodes {
		node.semantic.EnableExperimentalRaftNetworking(nodeID, nil, backend.Client{})
	}

	globalLeader := cluster.systemLeader(ctx, t)
	global := cluster.nodes[globalLeader].semantic.GlobalManager()
	endpoint, err := global.UpsertModelEndpoint(ctx, semanticmodel.ModelEndpoint{
		Key:           "mycel-483-local-no-call",
		Name:          "Mycel 483 local no-call fixture",
		ConnectorType: semanticmodel.ConnectorCustomHTTP,
		NetworkClass:  semanticmodel.NetworkClassPrivateNetwork,
		PrivacyClass:  semanticmodel.PrivacyClassLocalOnly,
		Operations:    []semanticmodel.Operation{semanticmodel.OperationEmbeddings},
		Enabled:       true,
	})
	if err != nil {
		t.Fatalf("create local no-call endpoint metadata: %v", err)
	}
	model, err := global.UpsertModel(ctx, semanticmodel.InferenceModel{
		Key:              "mycel-483-local-no-call-embedding",
		Kind:             semanticmodel.ModelKindEmbedding,
		ModelName:        "local-no-call-embedding",
		ConnectorTypes:   []semanticmodel.ConnectorType{semanticmodel.ConnectorCustomHTTP},
		Dimensions:       8,
		InputModalities:  []string{"text"},
		OutputModalities: []string{"embedding"},
		VectorSpaceKey:   "mycel-483/local-no-call-embedding",
	})
	if err != nil {
		t.Fatalf("create local no-call model metadata: %v", err)
	}
	capability, err := global.UpsertModelEndpointCapability(ctx, semanticmodel.ModelEndpointCapability{
		ModelEndpointID: endpoint.ID,
		ModelID:         model.ID,
		Operation:       semanticmodel.OperationEmbeddings,
		Enabled:         true,
	})
	if err != nil {
		t.Fatalf("create local no-call capability metadata: %v", err)
	}
	var lastGlobalFixtureError string
	if err := consensus.WaitUntil(ctx, 25*time.Millisecond, func() bool {
		lastGlobalFixtureError = ""
		for _, node := range cluster.nodes {
			if err := mycel483CheckGlobalFixture(ctx, node.semantic, endpoint.ID, model.ID, capability.ID); err != nil {
				lastGlobalFixtureError = fmt.Sprintf("node %d: %v", node.id, err)
				return false
			}
		}
		return true
	}); err != nil {
		t.Fatalf("local no-call control-plane metadata did not reach all replicas: %v (%s)", err, lastGlobalFixtureError)
	}

	fixtures := make([]mycel483SpaceFixture, 0, mycel483SoakSpaceCount)
	for index := 0; index < mycel483SoakSpaceCount; index++ {
		created, err := cluster.nodes[globalLeader].space.CreateSpaceWithResult(ctx, spaceservice.CreateSpaceInput{
			Name:              fmt.Sprintf("mycel-483-soak-%02d", index+1),
			OwnerPrincipalID:  identity.PrincipalID(uuid.NewString()),
			DefaultDomainKey:  "notes",
			DefaultDomainName: "Notes",
			CommandID:         fmt.Sprintf("mycel-483-soak-preflight-space-%02d", index+1),
		})
		if err != nil {
			t.Fatalf("create fixture space %d: %v; raft=%s", index+1, err, mycel483RaftStatusSummary(cluster))
		}
		spaceID := spacemodel.SpaceID(uuid.MustParse(created.Space.SpaceID.String()))
		cluster.waitForSpace(ctx, t, spaceID.String())
		leader := cluster.leaderForSpace(ctx, t, spaceID.String())
		manager, err := cluster.nodes[leader].semantic.SpaceManager(ctx, spaceID)
		if err != nil {
			t.Fatalf("open semantic manager for space %s: %v", spaceID, err)
		}
		profile, err := manager.UpsertIntelligenceProfile(ctx, semanticmodel.IntelligenceProfile{
			SpaceID:        spaceID,
			Key:            "local-no-call-embeddings",
			Operation:      semanticmodel.OperationEmbeddings,
			DomainIDs:      []string{created.Domain.ID.String()},
			EndpointRefs:   []string{endpoint.ID.String()},
			ModelRefs:      []string{model.ID.String()},
			CapabilityRefs: []string{capability.ID.String()},
			Enabled:        true,
			Metadata:       map[string]any{"fixture": "local-no-call"},
		})
		if err != nil {
			t.Fatalf("enable local no-call profile for space %s: %v", spaceID, err)
		}
		fixtures = append(fixtures, mycel483SpaceFixture{id: spaceID, domainID: uuid.UUID(created.Domain.ID), profile: profile})
	}

	var lastProfileFixtureError string
	if err := consensus.WaitUntil(ctx, 25*time.Millisecond, func() bool {
		lastProfileFixtureError = ""
		for _, node := range cluster.nodes {
			for _, fixture := range fixtures {
				if err := mycel483CheckProfileFixture(ctx, node.dataDir, fixture.id, fixture.domainID, fixture.profile.ID, endpoint.ID, model.ID, capability.ID); err != nil {
					lastProfileFixtureError = fmt.Sprintf("node %d: %v", node.id, err)
					return false
				}
			}
		}
		return true
	}); err != nil {
		t.Fatalf("enabled local no-call profiles did not reach all replicas: %v (%s)", err, lastProfileFixtureError)
	}

	mycel483StartLeaderMaintenance(t, ctx, cluster, fixtures[0].id.String())

	for _, node := range cluster.nodes {
		spaces, err := node.semantic.ListSpaceManagers(ctx)
		if err != nil || len(spaces) != mycel483SoakSpaceCount {
			t.Fatalf("node %d semantic spaces=%d err=%v; want %d", node.id, len(spaces), err, mycel483SoakSpaceCount)
		}
		for _, fixture := range fixtures {
			if err := mycel483CheckProfileFixture(ctx, node.dataDir, fixture.id, fixture.domainID, fixture.profile.ID, endpoint.ID, model.ID, capability.ID); err != nil {
				t.Fatalf("node %d space %s is not AI-fixture-ready: %v", node.id, fixture.id, err)
			}
		}
	}
	if calls := noCall.calls.Load(); calls != 0 {
		t.Fatalf("local no-call inference fixture received %d invocations during readiness; want zero", calls)
	}
	if longSoak {
		mycel483RunLongSoak(t, ctx, cluster, noCall, fixtures, endpoint.ID, model.ID, capability.ID, soakConfig)
	}
}

func mycel483CheckGlobalFixture(ctx context.Context, module *semanticservice.Module, endpointID semanticmodel.ModelEndpointID, modelID semanticmodel.InferenceModelID, capabilityID semanticmodel.ModelEndpointCapabilityID) error {
	global := module.GlobalManager()
	endpoints, err := global.ListModelEndpoints(ctx)
	if err != nil {
		return fmt.Errorf("list model endpoints: %w", err)
	}
	endpointReady := false
	for _, endpoint := range endpoints {
		if endpoint.ID == endpointID && endpoint.Enabled && endpoint.ConnectorType == semanticmodel.ConnectorCustomHTTP && endpoint.NetworkClass == semanticmodel.NetworkClassPrivateNetwork && endpoint.PrivacyClass == semanticmodel.PrivacyClassLocalOnly {
			endpointReady = true
			break
		}
	}
	if !endpointReady {
		return fmt.Errorf("enabled local endpoint %s is missing", endpointID)
	}
	models, err := global.ListModels(ctx)
	if err != nil {
		return fmt.Errorf("list models: %w", err)
	}
	modelReady := false
	for _, model := range models {
		if model.ID == modelID && model.Kind == semanticmodel.ModelKindEmbedding && model.Dimensions == 8 {
			modelReady = true
			break
		}
	}
	if !modelReady {
		return fmt.Errorf("embedding model %s is missing or incomplete", modelID)
	}
	capabilities, err := global.ListModelEndpointCapabilities(ctx)
	if err != nil {
		return fmt.Errorf("list endpoint capabilities: %w", err)
	}
	for _, capability := range capabilities {
		if capability.ID == capabilityID && capability.ModelEndpointID == endpointID && capability.ModelID == modelID && capability.Operation == semanticmodel.OperationEmbeddings && capability.Enabled {
			return nil
		}
	}
	return fmt.Errorf("enabled embedding capability %s is missing", capabilityID)
}

func mycel483CheckProfileFixture(ctx context.Context, dataDir string, spaceID spacemodel.SpaceID, domainID uuid.UUID, profileID semanticmodel.IntelligenceProfileID, endpointID semanticmodel.ModelEndpointID, modelID semanticmodel.InferenceModelID, capabilityID semanticmodel.ModelEndpointCapabilityID) error {
	manager := storesemantic.NewSpaceManager()
	location := filepath.Join(dataDir, "graphs", spaceID.String(), "semantic")
	if err := manager.Init(ctx, location, spaceID); err != nil {
		return fmt.Errorf("open local semantic storage: %w", err)
	}
	profiles, err := manager.ListIntelligenceProfiles(ctx)
	if err != nil {
		return fmt.Errorf("list intelligence profiles: %w", err)
	}
	for _, profile := range profiles {
		if profile.ID != profileID || profile.SpaceID != spaceID || !profile.Enabled || profile.Operation != semanticmodel.OperationEmbeddings {
			continue
		}
		if !mycel483ContainsSoakRef(profile.DomainIDs, domainID.String()) || !mycel483ContainsSoakRef(profile.EndpointRefs, endpointID.String()) || !mycel483ContainsSoakRef(profile.ModelRefs, modelID.String()) || !mycel483ContainsSoakRef(profile.CapabilityRefs, capabilityID.String()) {
			return fmt.Errorf("profile %s does not match its enabled local fixture references", profileID)
		}
		return nil
	}
	return fmt.Errorf("enabled terminal profile %s is missing", profileID)
}

func mycel483ContainsSoakRef(values []string, expected string) bool {
	for _, value := range values {
		if value == expected {
			return true
		}
	}
	return false
}

type mycel483NoCallInvoker struct {
	calls atomic.Uint64
}

func (i *mycel483NoCallInvoker) Invoke(context.Context, inferenceruntime.InvokeRequest) (inferenceruntime.InvokeResponse, error) {
	i.calls.Add(1)
	return inferenceruntime.InvokeResponse{}, fmt.Errorf("local no-call fixture must not invoke inference")
}
