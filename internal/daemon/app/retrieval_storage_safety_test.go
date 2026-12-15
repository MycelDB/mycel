package app

import (
	"context"
	"errors"
	"testing"

	clusterbackup "github.com/myceldb/mycel/internal/backup/cluster"
	backupservice "github.com/myceldb/mycel/internal/backup/service"
	retrievalstorage "github.com/myceldb/mycel/internal/retrieval/storage"
	"github.com/myceldb/mycel/internal/runtime/quiesce"
)

type retrievalStorageTestBackupCatalog struct {
	evidence retrievalStorageBackupEvidence
	err      error
	calls    int
	setID    string
}

func (c *retrievalStorageTestBackupCatalog) FindValidatedBackup(_ context.Context, setID string) (retrievalStorageBackupEvidence, error) {
	c.calls++
	c.setID = setID
	return c.evidence, c.err
}

func TestRetrievalStorageBackupEvidenceRequiresProductionCompletion(t *testing.T) {
	backupSetID := "backup-1"
	set := backupservice.ClusterBackupSetValidationResult{
		ProductionManifest: &clusterbackup.BackupSetManifestV1{BackupSetID: backupSetID, State: "SUCCEEDED", Complete: true, Validation: clusterbackup.BackupSetValidation{Result: clusterbackup.ProductionValidationStatePassed}, Consistency: clusterbackup.BackupSetConsistency{BarrierSet: clusterbackup.CheckpointBarrierSetV1{GraphDomains: []clusterbackup.CheckpointGraphDomain{{SpaceID: "space-1", DomainID: "domain-1", GraphRevision: "41"}}}}},
		ProductionMarker:   &clusterbackup.CompleteMarkerV1{BackupSetID: backupSetID},
		ProductionReport:   &clusterbackup.BackupSetValidationReport{State: clusterbackup.ProductionValidationStatePassed},
	}
	evidence, matched, err := retrievalStorageBackupEvidenceFromSet(set, backupSetID)
	if err != nil || !matched {
		t.Fatalf("evidence=%+v matched=%t err=%v", evidence, matched, err)
	}
	if evidence.BackupSetID != backupSetID || len(evidence.Domains) != 1 || evidence.Domains[0].Scope != (retrievalstorage.Scope{SpaceID: "space-1", DomainID: "domain-1"}) || evidence.Domains[0].Revision != 41 {
		t.Fatalf("evidence = %+v", evidence)
	}
	set.ProductionManifest.Complete = false
	if _, _, err := retrievalStorageBackupEvidenceFromSet(set, backupSetID); err == nil {
		t.Fatal("incomplete backup evidence unexpectedly accepted")
	}
	if _, matched, err := retrievalStorageBackupEvidenceFromSet(backupservice.ClusterBackupSetValidationResult{}, backupSetID); err != nil || matched {
		t.Fatalf("legacy/non-production evidence matched=%t err=%v", matched, err)
	}
}

func TestRetrievalStorageBackupVerifierRequiresExactPlanTargetRevision(t *testing.T) {
	scope := retrievalstorage.Scope{SpaceID: "space-1", DomainID: "domain-1"}
	planDigest := [32]byte{1}
	inventoryDigest := [32]byte{2}
	catalog := &retrievalStorageTestBackupCatalog{evidence: retrievalStorageBackupEvidence{BackupSetID: "backup-1", Domains: []retrievalStorageBackupDomainEvidence{{Scope: scope, Revision: 41}}}}
	verifier := retrievalStorageBackupVerifier{catalog: catalog}
	verification := retrievalstorage.BackupVerification{BackupSetID: "backup-1", PlanID: "plan-1", PlanDigest: planDigest, InventoryDigest: inventoryDigest, Scope: scope, Action: retrievalstorage.ActionResetAuthoritativeEmbeddings, BaseRevision: 41, SelectedItemIDs: []string{"embedding-set-1", "vector-segment-1"}}
	if err := verifier.VerifyBackup(context.Background(), verification); err != nil {
		t.Fatalf("VerifyBackup() error = %v", err)
	}
	if catalog.calls != 1 || catalog.setID != "backup-1" {
		t.Fatalf("catalog calls=%d setID=%q", catalog.calls, catalog.setID)
	}

	for _, test := range []struct {
		name   string
		mutate func(*retrievalstorage.BackupVerification, *retrievalStorageTestBackupCatalog)
	}{
		{name: "revision", mutate: func(v *retrievalstorage.BackupVerification, _ *retrievalStorageTestBackupCatalog) { v.BaseRevision++ }},
		{name: "scope", mutate: func(v *retrievalstorage.BackupVerification, _ *retrievalStorageTestBackupCatalog) {
			v.Scope.DomainID = "other"
		}},
		{name: "duplicate-domain", mutate: func(_ *retrievalstorage.BackupVerification, c *retrievalStorageTestBackupCatalog) {
			c.evidence.Domains = append(c.evidence.Domains, c.evidence.Domains[0])
		}},
		{name: "unsorted-targets", mutate: func(v *retrievalstorage.BackupVerification, _ *retrievalStorageTestBackupCatalog) {
			v.SelectedItemIDs = []string{"z", "a"}
		}},
		{name: "wrong-action", mutate: func(v *retrievalstorage.BackupVerification, _ *retrievalStorageTestBackupCatalog) {
			v.Action = retrievalstorage.ActionArchiveAmbiguousLegacy
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			candidate := verification
			candidate.SelectedItemIDs = append([]string(nil), verification.SelectedItemIDs...)
			candidateCatalog := &retrievalStorageTestBackupCatalog{evidence: catalog.evidence}
			candidateCatalog.evidence.Domains = append([]retrievalStorageBackupDomainEvidence(nil), catalog.evidence.Domains...)
			test.mutate(&candidate, candidateCatalog)
			if err := (retrievalStorageBackupVerifier{catalog: candidateCatalog}).VerifyBackup(context.Background(), candidate); err == nil {
				t.Fatal("VerifyBackup() unexpectedly accepted mismatched evidence")
			}
		})
	}
}

func TestRetrievalStorageBackupVerifierFailsClosedOnCatalogFailure(t *testing.T) {
	verifier := retrievalStorageBackupVerifier{catalog: &retrievalStorageTestBackupCatalog{err: errors.New("injected catalog failure")}}
	err := verifier.VerifyBackup(context.Background(), retrievalstorage.BackupVerification{BackupSetID: "backup-1", PlanID: "plan-1", PlanDigest: [32]byte{1}, InventoryDigest: [32]byte{2}, Scope: retrievalstorage.Scope{SpaceID: "space-1", DomainID: "domain-1"}, Action: retrievalstorage.ActionResetAuthoritativeEmbeddings, BaseRevision: 1, SelectedItemIDs: []string{"vector-segment-1"}})
	if err == nil {
		t.Fatal("VerifyBackup() unexpectedly accepted catalog failure")
	}
}

func TestRetrievalStorageQuiescenceVerifierOwnsLeaseThroughRelease(t *testing.T) {
	coordinator := quiesce.NewCoordinator()
	graph := quiesce.NewGate("graph")
	lexical := quiesce.NewGate("lexical")
	if err := coordinator.Register(graph); err != nil {
		t.Fatal(err)
	}
	if err := coordinator.Register(lexical); err != nil {
		t.Fatal(err)
	}
	verifier := retrievalStorageQuiescenceVerifier{coordinator: coordinator}
	requirement := retrievalstorage.QuiescenceRequirement{PlanID: "plan-1", PlanDigest: [32]byte{1}, InventoryDigest: [32]byte{2}, Scope: retrievalstorage.Scope{SpaceID: "space-1", DomainID: "domain-1"}, Action: retrievalstorage.ActionResetAuthoritativeEmbeddings, BaseRevision: 1, SelectedItemIDs: []string{"vector-segment-1"}}
	lease, err := verifier.AcquireDomainQuiescence(context.Background(), requirement)
	if err != nil {
		t.Fatalf("AcquireDomainQuiescence() error = %v", err)
	}
	for _, status := range coordinator.Status().Participants {
		if !status.Quiesced || status.Active != 0 || status.AcceptingReadOnly || status.AcceptingWrites || status.Mode != quiesce.ModeRetrievalStorage || status.Source != "retrieval-storage" {
			t.Fatalf("participant status = %+v", status)
		}
	}
	if _, err := graph.Enter(context.Background()); !errors.Is(err, quiesce.ErrQuiesced) {
		t.Fatalf("graph Enter() error = %v, want ErrQuiesced", err)
	}
	if err := lease.Release(context.Background()); err != nil {
		t.Fatalf("Release() error = %v", err)
	}
	for _, status := range coordinator.Status().Participants {
		if status.Quiesced || !status.AcceptingReadOnly || !status.AcceptingWrites {
			t.Fatalf("released participant status = %+v", status)
		}
	}
}
