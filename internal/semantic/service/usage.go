package service

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/myceldb/mycel/internal/clustering/consensus"
	"github.com/myceldb/mycel/internal/clustering/partitioning"
	model "github.com/myceldb/mycel/internal/graph/model"
	domainsemantic "github.com/myceldb/mycel/internal/semantic/model"
	storesemantic "github.com/myceldb/mycel/internal/semantic/storage"
	"github.com/myceldb/mycel/internal/semantic/vectorstore"
	domainspace "github.com/myceldb/mycel/internal/space/model"
	usageservice "github.com/myceldb/mycel/internal/usage/service"
)

const semanticUsageTimeout = 5 * time.Second

// UsageSpaceCatalog is read at the selected partition owner, after the read
// barrier. A missing space or foreign domain must not look like an empty one.
type UsageSpaceCatalog interface {
	GetSpace(context.Context, string) (domainspace.Space, error)
	GetDomain(context.Context, string) (model.Domain, error)
}

func (m *Module) WithUsageSpaceCatalog(catalog UsageSpaceCatalog) *Module {
	m.usageSpaceCatalog = catalog
	return m
}

type semanticUsageScope struct {
	DomainID  model.DomainID
	Inclusion usageservice.DomainInclusionMode
}

func (m *Module) ReadSemanticUsage(ctx context.Context, scope usageservice.Scope, inclusion usageservice.DomainInclusionMode) (usageservice.SemanticUsageReading, error) {
	spaceID, err := uuid.Parse(scope.SpaceID)
	if err != nil || spaceID == uuid.Nil || scope.Validate() != nil {
		return usageservice.SemanticUsageReading{}, fmt.Errorf("invalid semantic usage scope")
	}
	request := semanticUsageScope{Inclusion: inclusion}
	if scope.Type == usageservice.ScopeTypeDomain {
		request.DomainID, err = uuid.Parse(scope.DomainID)
		if err != nil || request.DomainID == uuid.Nil {
			return usageservice.SemanticUsageReading{}, fmt.Errorf("invalid semantic usage domain")
		}
	}
	ctx, cancel := context.WithTimeout(ctx, semanticUsageTimeout)
	defer cancel()
	leader, forward, err := m.semanticOperationLeader(spaceID)
	if err != nil {
		return usageservice.SemanticUsageReading{}, err
	}
	if forward {
		if err := m.requireAuthenticatedSemanticMaintenanceRoute(); err != nil {
			return usageservice.SemanticUsageReading{}, err
		}
		var response usageservice.SemanticUsageReading
		err := m.forwardRaftSemanticRead(ctx, leader, raftSemanticReadRequest{Op: "read_vector_usage_v1", SpaceID: spaceID, Usage: &request}, &response)
		return response, err
	}
	return m.readLocalSemanticUsage(ctx, spaceID, request)
}

func (m *Module) readLocalSemanticUsage(ctx context.Context, spaceID domainspace.SpaceID, scope semanticUsageScope) (usageservice.SemanticUsageReading, error) {
	ctx, cancel := context.WithTimeout(ctx, semanticUsageTimeout)
	defer cancel()
	if spaceID == uuid.Nil || m.usageSpaceCatalog == nil {
		return usageservice.SemanticUsageReading{}, fmt.Errorf("semantic usage scope catalog is not available")
	}
	if scope.DomainID == uuid.Nil {
		if scope.Inclusion == usageservice.DomainInclusionUnspecified {
			scope.Inclusion = usageservice.DomainInclusionRetainedNonSystem
		}
		switch scope.Inclusion {
		case usageservice.DomainInclusionRetainedNonSystem, usageservice.DomainInclusionRetainedAll, usageservice.DomainInclusionSystemOnly:
		default:
			return usageservice.SemanticUsageReading{}, fmt.Errorf("invalid semantic usage domain inclusion")
		}
	} else if scope.Inclusion != usageservice.DomainInclusionUnspecified {
		return usageservice.SemanticUsageReading{}, fmt.Errorf("domain inclusion applies only to space usage")
	}
	// Hold the existing quiesce reader/mutation gate and bind to the local
	// leader. The usage path never invokes search or recovery on a replica.
	release, err := m.enterWork(ctx)
	if err != nil {
		return usageservice.SemanticUsageReading{}, err
	}
	defer release()
	ctx, err = m.bindSemanticOperationLeadership(ctx, spaceID)
	if err != nil {
		return usageservice.SemanticUsageReading{}, err
	}
	before, err := m.semanticUsageReadFence(ctx, spaceID)
	if err != nil {
		return usageservice.SemanticUsageReading{}, err
	}
	if err := m.checkSemanticUsageScope(ctx, spaceID, scope.DomainID); err != nil {
		return usageservice.SemanticUsageReading{}, err
	}

	backend := m.localVectorBackend()
	unlock, err := backend.BeginUsageRead(ctx, spaceID)
	if err != nil {
		return semanticUsageBlocked(usageservice.AccountingStateReconciling, "semantic vector publication or verification is in progress"), nil
	}
	defer unlock()
	catalog, err := storesemantic.ReadUsageCatalog(ctx, m.spaceSemanticDir(spaceID))
	if err != nil {
		return usageservice.SemanticUsageReading{}, err
	}
	// Domains are UUID-backed and currently have no system classification (as
	// in the graph usage provider); hidden/read-only domains are still retained.
	inScope := func(domainID model.DomainID) bool {
		return scope.Inclusion != usageservice.DomainInclusionSystemOnly && (scope.DomainID == uuid.Nil || scope.DomainID == domainID)
	}
	if len(catalog.Rules) > 100000 || len(catalog.RuleStates) > 100000 || len(catalog.LegacyIndexes) > 100000 {
		return usageservice.SemanticUsageReading{}, vectorstore.ErrUsageScanLimit
	}
	rules := make(map[domainsemantic.SemanticRuleID]bool, len(catalog.Rules))
	ruleStates := make(map[domainsemantic.SemanticRuleID]domainsemantic.SemanticRuleState, len(catalog.RuleStates))
	for _, rule := range catalog.Rules {
		if rule.SpaceID != spaceID || rule.ID == uuid.Nil || rule.DomainID == uuid.Nil || rules[rule.ID] {
			return usageservice.SemanticUsageReading{}, fmt.Errorf("invalid semantic rule inventory")
		}
		rules[rule.ID] = true
	}
	for _, state := range catalog.RuleStates {
		if _, duplicate := ruleStates[state.SemanticRuleID]; duplicate {
			return usageservice.SemanticUsageReading{}, fmt.Errorf("duplicate semantic rule state")
		}
		ruleStates[state.SemanticRuleID] = state
	}
	for _, index := range catalog.LegacyIndexes {
		if inScope(index.DomainID) && !rules[index.ID] {
			return semanticUsageBlocked(usageservice.AccountingStateUnavailable, "retained legacy semantic index has no verifiable rule binding"), nil
		}
	}

	var stores []domainsemantic.VectorStoreBackend
	var leases map[semanticProjectionBindingKey]semanticProjectionLease
	var count uint64
	var publishedIDs []string
	budget := vectorstore.UsageScanBudget{Records: 100000, Bytes: 256 << 20}
	bindingBudget := 10000
	leadership, clustered := semanticOperationLeadershipFromContext(ctx, spaceID)
	for _, rule := range catalog.Rules {
		if err := ctx.Err(); err != nil {
			return usageservice.SemanticUsageReading{}, err
		}
		if !inScope(rule.DomainID) {
			continue
		}
		if rule.ProviderBudgetTransition != "" {
			return semanticUsageBlocked(usageservice.AccountingStateReconciling, "semantic rule transition is in progress"), nil
		}
		if len(rule.Embeddings) == 0 {
			continue
		}
		bindingBudget -= len(rule.Embeddings)
		if bindingBudget < 0 {
			return usageservice.SemanticUsageReading{}, vectorstore.ErrUsageScanLimit
		}
		if stores == nil {
			stores, err = storesemantic.ReadUsageVectorStores(ctx, filepath.Join(m.dataDir, "meta"))
			if err != nil {
				return usageservice.SemanticUsageReading{}, err
			}
		}
		if clustered && leases == nil {
			// Do not wait under the vector read fence for an advancing lease:
			// lease advancement can itself wait on a rule's publication fence.
			if !m.projectionLeasesMu.TryLock() {
				return semanticUsageBlocked(usageservice.AccountingStateReconciling, "semantic projection lease is changing"), nil
			}
			saved, err := m.loadProjectionLeasesLocked(spaceID)
			m.projectionLeasesMu.Unlock()
			if err != nil {
				return usageservice.SemanticUsageReading{}, err
			}
			leases = make(map[semanticProjectionBindingKey]semanticProjectionLease, len(saved.Entries))
			for _, lease := range saved.Entries {
				leases[semanticProjectionBindingKey{ruleID: lease.SemanticRuleID, bindingKey: lease.EmbeddingBindingKey}] = lease
			}
		}
		state := ruleStates[rule.ID]
		views := make([]vectorstore.UsageBindingView, 0, len(rule.Embeddings))
		for _, raw := range rule.Embeddings {
			binding := domainsemantic.NormalizeSemanticEmbeddingBinding(raw)
			reliability := state.ReliabilityByBinding[binding.Key]
			switch reliability.RebuildState {
			case "required", "running", "failed":
				return semanticUsageBlocked(usageservice.AccountingStateRebuilding, "semantic binding requires a completed rebuild"), nil
			case "", "completed":
			default:
				return usageservice.SemanticUsageReading{}, fmt.Errorf("unknown semantic rebuild state")
			}
			if state.State == "stale" || state.State == "degraded" || state.LastError != "" || reliability.CapacityState == "exhausted" {
				return semanticUsageBlocked(usageservice.AccountingStateStale, "semantic binding is degraded"), nil
			}
			generation := max(1, reliability.SemanticGeneration)
			if clustered {
				lease := leases[semanticProjectionBindingKey{ruleID: rule.ID, bindingKey: binding.Key}]
				if lease.LeaderNode != uint64(leadership.NodeID) || lease.LeaderTerm != leadership.Term || lease.SemanticGeneration != generation || lease.RebuildEpoch != reliability.RebuildEpoch || lease.FreshThrough < max(reliability.FreshThrough, reliability.BaselineFreshThrough) {
					return semanticUsageBlocked(usageservice.AccountingStateStale, "semantic binding has no verified projection on the current leader"), nil
				}
			}
			storeID, ok := semanticUsageStore(stores, binding)
			if !ok || binding.Key == "" {
				return semanticUsageBlocked(usageservice.AccountingStateUnavailable, "semantic binding has no verifiable vector backend"), nil
			}
			views = append(views, vectorstore.UsageBindingView{Key: vectorstore.SearchIndexKey{SpaceID: spaceID, DomainID: rule.DomainID, SemanticRuleID: rule.ID, EmbeddingBindingKey: binding.Key, VectorStoreID: storeID}, Generation: generation, Epoch: reliability.RebuildEpoch, RebuildStartedAt: reliability.RebuildStartedAt})
		}
		states, err := backend.ReadVerifiedUsageStates(ctx, views, &budget)
		if errors.Is(err, vectorstore.ErrUsageProjectionStale) {
			return semanticUsageBlocked(usageservice.AccountingStateStale, "semantic binding state is missing, stale, or awaiting publication"), nil
		}
		if errors.Is(err, vectorstore.ErrUsageProjectionDrift) {
			return semanticUsageBlocked(usageservice.AccountingStateDriftDetected, "semantic index count or live records disagree with durable publications"), nil
		}
		if errors.Is(err, vectorstore.ErrUsageScanLimit) {
			return semanticUsageBlocked(usageservice.AccountingStateUnavailable, "semantic vector usage exceeded the verification budget"), nil
		}
		if err != nil {
			return usageservice.SemanticUsageReading{}, err
		}
		for _, state := range states {
			count += uint64(state.LiveRecordCount) // verified against bounded files
			publishedIDs = append(publishedIDs, state.ID.String())
		}
	}

	confirmed, err := storesemantic.ReadUsageCatalog(ctx, m.spaceSemanticDir(spaceID))
	if err != nil || !reflect.DeepEqual(catalog, confirmed) {
		return usageservice.SemanticUsageReading{}, fmt.Errorf("semantic usage catalog could not be confirmed")
	}
	if stores != nil {
		confirmedStores, err := storesemantic.ReadUsageVectorStores(ctx, filepath.Join(m.dataDir, "meta"))
		if err != nil || !reflect.DeepEqual(stores, confirmedStores) {
			return usageservice.SemanticUsageReading{}, fmt.Errorf("semantic vector store catalog could not be confirmed")
		}
	}
	if err := m.checkSemanticUsageScope(ctx, spaceID, scope.DomainID); err != nil {
		return usageservice.SemanticUsageReading{}, err
	}
	after, err := m.semanticUsageReadFence(ctx, spaceID)
	if err != nil || before != after {
		return usageservice.SemanticUsageReading{}, fmt.Errorf("semantic usage Raft read fence changed or is unavailable")
	}
	if err := m.validateSemanticOperationLeadership(ctx, spaceID); err != nil {
		return usageservice.SemanticUsageReading{}, err
	}
	sort.Strings(publishedIDs)
	witness, err := json.Marshal([]any{spaceID, scope, count, publishedIDs})
	if err != nil {
		return usageservice.SemanticUsageReading{}, err
	}
	return usageservice.SemanticUsageReading{Value: count, State: usageservice.AccountingStateReady, Revision: fmt.Sprintf("semantic-v1:%x", sha256.Sum256(witness)), ObservedAt: time.Now().UTC()}, ctx.Err()
}

func (m *Module) checkSemanticUsageScope(ctx context.Context, spaceID domainspace.SpaceID, domainID model.DomainID) error {
	space, err := m.usageSpaceCatalog.GetSpace(ctx, spaceID.String())
	if err != nil || space.SpaceID != spaceID {
		return fmt.Errorf("semantic usage space is not available")
	}
	if domainID != uuid.Nil {
		domain, err := m.usageSpaceCatalog.GetDomain(ctx, domainID.String())
		if err != nil || domain.ID != domainID || domain.SpaceID != spaceID {
			return fmt.Errorf("semantic usage domain is not available in this space")
		}
	}
	return nil
}

func semanticUsageBlocked(state usageservice.AccountingState, message string) usageservice.SemanticUsageReading {
	return usageservice.SemanticUsageReading{State: state, Message: message}
}

func semanticUsageStore(stores []domainsemantic.VectorStoreBackend, binding domainsemantic.SemanticEmbeddingBinding) (domainsemantic.VectorStoreID, bool) {
	var id domainsemantic.VectorStoreID
	for _, store := range stores {
		if (binding.VectorStoreID != uuid.Nil && store.ID == binding.VectorStoreID) || (binding.VectorStoreID == uuid.Nil && strings.EqualFold(store.Key, binding.VectorStore)) {
			if id != uuid.Nil || store.Type != domainsemantic.VectorStoreMycelFile {
				return uuid.Nil, false
			}
			id = store.ID
		}
	}
	return id, id != uuid.Nil
}

type semanticUsageFence struct {
	partition consensus.ReadBarrierResult
	system    consensus.ReadBarrierResult
}

func (m *Module) semanticUsageReadFence(ctx context.Context, spaceID domainspace.SpaceID) (semanticUsageFence, error) {
	if m.raftGroups == nil {
		return semanticUsageFence{}, ctx.Err()
	}
	if m.raftLocalNode == 0 {
		return semanticUsageFence{}, fmt.Errorf("semantic Raft owner is not configured")
	}
	partition, err := partitioning.PartitionForSpaceID(spaceID, m.raftPartitionCount)
	if err != nil {
		return semanticUsageFence{}, err
	}
	group, ok := m.raftGroups.Group(consensus.PartitionGroupID(partition.Uint32()))
	system, systemOK := m.raftGroups.Group(consensus.SystemGroupID)
	if !ok || group == nil || !systemOK || system == nil {
		return semanticUsageFence{}, fmt.Errorf("semantic usage Raft groups are unavailable")
	}
	partitionRead, err := group.LinearizableRead(ctx)
	if err != nil {
		return semanticUsageFence{}, err
	}
	systemRead, err := system.LinearizableReplicaRead(ctx)
	return semanticUsageFence{partition: partitionRead, system: systemRead}, err
}
