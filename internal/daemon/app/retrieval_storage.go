package app

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"sort"
	"strconv"
	"strings"

	clusterbackup "github.com/myceldb/mycel/internal/backup/cluster"
	backupservice "github.com/myceldb/mycel/internal/backup/service"
	graphchange "github.com/myceldb/mycel/internal/graph/change"
	graphstorage "github.com/myceldb/mycel/internal/graph/storage"
	retrievalstorage "github.com/myceldb/mycel/internal/retrieval/storage"
	"github.com/myceldb/mycel/internal/runtime/quiesce"
	lexicalservice "github.com/myceldb/mycel/internal/search/lexical/service"
)

type retrievalStorageRevisionGraph interface {
	IndexBuildCurrentRevision(context.Context, string, string) (uint64, error)
	ValidateEmbeddingVectors(context.Context, string, string) (graphstorage.EmbeddingVectorIntegrityResult, error)
}

type retrievalStorageRevisionSource struct {
	graph retrievalStorageRevisionGraph
}

func (s retrievalStorageRevisionSource) CurrentRevision(ctx context.Context, scope retrievalstorage.Scope) (uint64, error) {
	return s.graph.IndexBuildCurrentRevision(ctx, scope.SpaceID, scope.DomainID)
}

func (s retrievalStorageRevisionSource) ValidateAuthoritativeVectors(ctx context.Context, scope retrievalstorage.Scope) error {
	_, err := s.graph.ValidateEmbeddingVectors(ctx, scope.SpaceID, scope.DomainID)
	return err
}

type retrievalStorageDerivedRebuilder struct {
	lexical   *lexicalservice.Module
	revisions asyncLexicalDomainRevisionReader
	graph     asyncLexicalGraphReader
}

func (r retrievalStorageDerivedRebuilder) RebuildDerived(ctx context.Context, scope retrievalstorage.Scope, item retrievalstorage.InventoryItem, _ uint64) error {
	if item.Kind != retrievalstorage.ItemKindLexicalGeneration {
		return fmt.Errorf("retrieval storage derived item kind %d has no qualified owner", item.Kind)
	}
	rebuilt, err := rebuildAsyncLexicalFromGraphSnapshot(ctx, r.lexical, r.revisions, r.graph, graphchange.Scope{SpaceID: scope.SpaceID, DomainID: scope.DomainID})
	if err != nil {
		return err
	}
	if !rebuilt {
		return fmt.Errorf("retrieval storage lexical rebuild owner is unavailable")
	}
	return nil
}

type retrievalStorageBackupDomainEvidence struct {
	Scope    retrievalstorage.Scope
	Revision uint64
}

type retrievalStorageBackupEvidence struct {
	BackupSetID string
	Domains     []retrievalStorageBackupDomainEvidence
}

type retrievalStorageBackupCatalog interface {
	FindValidatedBackup(context.Context, string) (retrievalStorageBackupEvidence, error)
}

type retrievalStorageBackupModuleCatalog struct {
	module *backupservice.Module
}

func (c retrievalStorageBackupModuleCatalog) FindValidatedBackup(ctx context.Context, backupSetID string) (retrievalStorageBackupEvidence, error) {
	backupSetID = strings.TrimSpace(backupSetID)
	if c.module == nil || backupSetID == "" {
		return retrievalStorageBackupEvidence{}, errors.New("validated backup set is unavailable")
	}
	repositories := c.module.ListBackupRepositories()
	sort.Slice(repositories, func(i, j int) bool { return repositories[i].RepositoryID < repositories[j].RepositoryID })
	matches := make([]retrievalStorageBackupEvidence, 0, 1)
	for _, repository := range repositories {
		sets, err := c.module.ListRepositoryClusterBackupSets(ctx, repository.RepositoryID)
		if err != nil {
			return retrievalStorageBackupEvidence{}, fmt.Errorf("list validated backup sets: %w", err)
		}
		for _, set := range sets {
			evidence, matched, err := retrievalStorageBackupEvidenceFromSet(set, backupSetID)
			if err != nil {
				return retrievalStorageBackupEvidence{}, err
			}
			if matched {
				matches = append(matches, evidence)
			}
		}
	}
	if len(matches) != 1 {
		return retrievalStorageBackupEvidence{}, fmt.Errorf("validated backup set match count is %d", len(matches))
	}
	return matches[0], nil
}

func retrievalStorageBackupEvidenceFromSet(set backupservice.ClusterBackupSetValidationResult, backupSetID string) (retrievalStorageBackupEvidence, bool, error) {
	manifest := set.ProductionManifest
	if manifest == nil || manifest.BackupSetID != backupSetID {
		return retrievalStorageBackupEvidence{}, false, nil
	}
	if !manifest.Complete || manifest.State != "SUCCEEDED" || manifest.Validation.Result != clusterbackup.ProductionValidationStatePassed || set.ProductionMarker == nil || set.ProductionMarker.BackupSetID != backupSetID || set.ProductionReport == nil || !set.ProductionReport.Valid() {
		return retrievalStorageBackupEvidence{}, false, errors.New("backup set is not complete and validated")
	}
	evidence := retrievalStorageBackupEvidence{BackupSetID: backupSetID}
	for _, domain := range manifest.Consistency.BarrierSet.GraphDomains {
		revision, err := strconv.ParseUint(strings.TrimSpace(domain.GraphRevision), 10, 64)
		if err != nil {
			return retrievalStorageBackupEvidence{}, false, errors.New("backup graph revision is invalid")
		}
		evidence.Domains = append(evidence.Domains, retrievalStorageBackupDomainEvidence{Scope: retrievalstorage.Scope{SpaceID: strings.TrimSpace(domain.SpaceID), DomainID: strings.TrimSpace(domain.DomainID)}, Revision: revision})
	}
	return evidence, true, nil
}

type retrievalStorageBackupVerifier struct {
	catalog retrievalStorageBackupCatalog
}

func (v retrievalStorageBackupVerifier) VerifyBackup(ctx context.Context, verification retrievalstorage.BackupVerification) error {
	if v.catalog == nil || strings.TrimSpace(verification.BackupSetID) == "" || strings.TrimSpace(verification.PlanID) == "" || verification.PlanDigest == ([32]byte{}) || verification.InventoryDigest == ([32]byte{}) || strings.TrimSpace(verification.Scope.SpaceID) == "" || strings.TrimSpace(verification.Scope.DomainID) == "" || verification.Action != retrievalstorage.ActionResetAuthoritativeEmbeddings || len(verification.SelectedItemIDs) == 0 || !sort.StringsAreSorted(verification.SelectedItemIDs) {
		return errors.New("backup verification target is invalid")
	}
	for index, itemID := range verification.SelectedItemIDs {
		if strings.TrimSpace(itemID) == "" || (index > 0 && itemID == verification.SelectedItemIDs[index-1]) {
			return errors.New("backup verification target identities are invalid")
		}
	}
	evidence, err := v.catalog.FindValidatedBackup(ctx, verification.BackupSetID)
	if err != nil {
		return err
	}
	matches := 0
	for _, domain := range evidence.Domains {
		if domain.Scope == verification.Scope && domain.Revision == verification.BaseRevision {
			matches++
		}
	}
	if evidence.BackupSetID != verification.BackupSetID || matches != 1 {
		return errors.New("backup set is not bound to the exact storage plan target revision")
	}
	return nil
}

type retrievalStorageQuiescenceVerifier struct {
	coordinator *quiesce.Coordinator
}

func (v retrievalStorageQuiescenceVerifier) AcquireDomainQuiescence(ctx context.Context, requirement retrievalstorage.QuiescenceRequirement) (retrievalstorage.QuiescenceLease, error) {
	if v.coordinator == nil || strings.TrimSpace(requirement.PlanID) == "" || requirement.PlanDigest == ([32]byte{}) || requirement.InventoryDigest == ([32]byte{}) || strings.TrimSpace(requirement.Scope.SpaceID) == "" || strings.TrimSpace(requirement.Scope.DomainID) == "" || (requirement.Action != retrievalstorage.ActionArchiveAmbiguousLegacy && requirement.Action != retrievalstorage.ActionResetAuthoritativeEmbeddings) || len(requirement.SelectedItemIDs) == 0 || !sort.StringsAreSorted(requirement.SelectedItemIDs) {
		return nil, errors.New("quiescence target is invalid")
	}
	for index, itemID := range requirement.SelectedItemIDs {
		if strings.TrimSpace(itemID) == "" || (index > 0 && itemID == requirement.SelectedItemIDs[index-1]) {
			return nil, errors.New("quiescence target identities are invalid")
		}
	}
	return v.coordinator.QuiesceAll(ctx, quiesce.Request{Reason: "retrieval storage action", Mode: quiesce.ModeRetrievalStorage, Source: "retrieval-storage", AllowReadsDuringBackup: false, ReadAllowlistProfile: quiesce.ReadAllowlistProfileControlOnly})
}

func initializeRetrievalStorage(dataDir string, graph any, lexical *lexicalservice.Module, backups *backupservice.Module, coordinator *quiesce.Coordinator) (*retrievalstorage.Service, error) {
	revisionGraph, ok := graph.(retrievalStorageRevisionGraph)
	if !ok {
		return nil, fmt.Errorf("retrieval storage revision dependency is unavailable")
	}
	revisions, revisionsOK := graph.(asyncLexicalDomainRevisionReader)
	graphReader, graphReaderOK := graph.(asyncLexicalGraphReader)
	if lexical == nil || !revisionsOK || !graphReaderOK {
		return nil, fmt.Errorf("retrieval storage derived rebuild dependency is unavailable")
	}
	if backups == nil || coordinator == nil {
		return nil, fmt.Errorf("retrieval storage safety verifier dependency is unavailable")
	}
	inspector, err := retrievalstorage.NewFileInspector(dataDir, retrievalStorageRevisionSource{graph: revisionGraph})
	if err != nil {
		return nil, fmt.Errorf("initialize retrieval storage inspector: %w", err)
	}
	stateStore, err := retrievalstorage.NewFileStateStore(filepath.Join(dataDir, "control", "retrieval-storage-operations.json"))
	if err != nil {
		return nil, fmt.Errorf("initialize retrieval storage operation state: %w", err)
	}
	executor := retrievalstorage.NewSafeExecutor(retrievalStorageDerivedRebuilder{lexical: lexical, revisions: revisions, graph: graphReader})
	service, err := retrievalstorage.NewService(retrievalstorage.ServiceOptions{Inspector: inspector, Executor: executor, BackupVerifier: retrievalStorageBackupVerifier{catalog: retrievalStorageBackupModuleCatalog{module: backups}}, Quiescence: retrievalStorageQuiescenceVerifier{coordinator: coordinator}, StateStore: stateStore})
	if err != nil {
		return nil, fmt.Errorf("initialize retrieval storage service: %w", err)
	}
	return service, nil
}
