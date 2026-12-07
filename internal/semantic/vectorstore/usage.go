package vectorstore

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/google/uuid"
	domainsemantic "github.com/myceldb/mycel/internal/semantic/model"
)

var (
	ErrUsageProjectionStale = errors.New("semantic search index needs reconciliation")
	ErrUsageProjectionDrift = errors.New("semantic search index disagrees with durable records")
	ErrUsageScanLimit       = errors.New("semantic usage verification limit exceeded")
	usageSpaceLocks         [256]sync.RWMutex
)

func usageSpaceLock(spaceID uuid.UUID) *sync.RWMutex {
	return &usageSpaceLocks[spaceID[0]]
}

func (b MycelFileBackend) beginUsageMutation(spaceID uuid.UUID) func() {
	lock := usageSpaceLock(spaceID)
	lock.RLock()
	return lock.RUnlock
}

// BeginUsageRead fences local vector mutations across all bindings in the space.
// It never waits for a publisher or reads through an interrupted publication.
func (b MycelFileBackend) BeginUsageRead(ctx context.Context, spaceID uuid.UUID) (func(), error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	lock := usageSpaceLock(spaceID)
	if !lock.TryLock() {
		return nil, fmt.Errorf("semantic vector publication or verification is in progress")
	}
	return lock.Unlock, nil
}

// UsageBindingView identifies the current durable catalog view for a binding.
type UsageBindingView struct {
	Key              SearchIndexKey
	Generation       uint64
	Epoch            string
	RebuildStartedAt *time.Time
}

type UsageScanBudget struct {
	Records int
	Bytes   int64
}

// ReadVerifiedUsageStates reads the persisted counts, checking the physical
// projection against durable vector publications. It never rebuilds, repairs,
// initializes missing files, or calls an embedding provider. Views belong to
// one rule and the caller holds BeginUsageRead for the space.
func (b MycelFileBackend) ReadVerifiedUsageStates(ctx context.Context, views []UsageBindingView, budget *UsageScanBudget) ([]domainsemantic.SemanticSearchIndexState, error) {
	if len(views) == 0 {
		return nil, nil
	}
	states := make([]domainsemantic.SemanticSearchIndexState, len(views))
	byBinding := make(map[string]int, len(views))
	for i, view := range views {
		if _, duplicate := byBinding[view.Key.EmbeddingBindingKey]; duplicate {
			return nil, fmt.Errorf("duplicate semantic binding")
		}
		byBinding[view.Key.EmbeddingBindingKey] = i
		if err := takeUsageFileBudget(b.searchStatePath(view.Key), budget); err != nil {
			if os.IsNotExist(err) {
				return nil, ErrUsageProjectionStale
			}
			return nil, err
		}
		state, err := b.ReadSearchIndexState(ctx, view.Key)
		if err != nil {
			return nil, err
		}
		if state.State != "ready" || state.ID == uuid.Nil || state.UpdatedAt.IsZero() || state.LastError != "" || state.LiveRecordCount < 0 || state.SemanticRuleID != view.Key.SemanticRuleID || state.EmbeddingBindingKey != view.Key.EmbeddingBindingKey {
			return nil, fmt.Errorf("%w: missing or non-ready binding state", ErrUsageProjectionStale)
		}
		states[i] = state
	}
	key := views[0].Key
	root := filepath.Join(b.GraphsDir, key.SpaceID.String(), "semantic", "indexes", key.SemanticRuleID.String())
	pending := filepath.Join(root, recordsDir, latestRecordsDir, pendingPublicationsDir)
	if dir, err := os.Open(pending); err == nil {
		entries, readErr := dir.ReadDir(1)
		_ = dir.Close()
		if readErr != nil && readErr != io.EOF {
			return nil, readErr
		}
		if len(entries) > 0 {
			return nil, fmt.Errorf("%w: unfinished semantic publication", ErrUsageProjectionStale)
		}
	} else if !os.IsNotExist(err) {
		return nil, err
	}

	// Confirm the ledger has the supported complete segment inventory. Opening
	// it directly is important: the ordinary vector listing bootstraps files.
	manifestPath := filepath.Join(root, manifestFile)
	if err := takeUsageFileBudget(manifestPath, budget); err != nil {
		return nil, err
	}
	raw, err := os.ReadFile(manifestPath)
	if err != nil {
		return nil, err
	}
	var manifest indexManifest
	if err := json.Unmarshal(raw, &manifest); err != nil {
		return nil, err
	}
	if manifest.Format != manifestFormat || manifest.SemanticIndexID != key.SemanticRuleID || manifest.ActiveRecordSegment != activeSegment || len(manifest.RecordSegments) != 1 || manifest.RecordSegments[0] != activeSegment {
		return nil, fmt.Errorf("unsupported semantic record inventory")
	}
	path := filepath.Join(root, recordsDir, activeSegment)
	if err := takeUsageFileBudget(path, budget); err != nil {
		return nil, err
	}
	segment, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer segment.Close()
	ledger := bufio.NewReader(segment)
	if err := readSegmentHeader(ledger); err != nil {
		return nil, err
	}
	live := make([]map[string]map[string]domainsemantic.AdvancedEmbeddingRecord, len(views))
	seen := map[domainsemantic.AdvancedEmbeddingRecordID]bool{}
	for i := range views {
		live[i] = map[string]map[string]domainsemantic.AdvancedEmbeddingRecord{}
	}
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if _, err := ledger.Peek(1); err != nil {
			if err == io.EOF {
				break
			}
			return nil, err
		}
		if budget.Records == 0 {
			return nil, ErrUsageScanLimit
		}
		rec, err := b.readRecord(ctx, ledger)
		if err != nil {
			return nil, err
		}
		budget.Records--
		if rec.ID == uuid.Nil || rec.SpaceID != key.SpaceID || rec.SemanticIndexID != key.SemanticRuleID || rec.EffectiveSemanticRuleID() != key.SemanticRuleID {
			return nil, fmt.Errorf("semantic ledger record scope mismatch")
		}
		i, retained := byBinding[rec.EmbeddingBindingKey]
		if !retained || seen[rec.ID] {
			continue
		}
		seen[rec.ID] = true
		view := views[i]
		if rec.DomainID != view.Key.DomainID {
			return nil, fmt.Errorf("semantic ledger record domain mismatch")
		}
		if rec.SemanticGeneration > view.Generation {
			return nil, ErrUsageProjectionStale
		}
		if !recordMatchesSearchIndexKey(rec, view.Key) || rec.SemanticGeneration != view.Generation || rec.RebuildEpoch != view.Epoch {
			continue // historical generation, epoch, or backend
		}
		groupKey, liveKey := physicalLiveKeyWithoutVectorSpace(rec), physicalLiveKey(rec)
		group := live[i][groupKey]
		if rec.Tombstone {
			for k, current := range group {
				if physicalTombstoneRemoves(rec, current, liveKey) {
					delete(group, k)
				}
			}
			continue
		}
		if group == nil {
			group = make(map[string]domainsemantic.AdvancedEmbeddingRecord)
			live[i][groupKey] = group
		}
		if current, ok := group[liveKey]; !ok || semanticRecordSupersedes(rec, current) {
			rec.Vector = nil // only publication identity and ordering are needed
			group[liveKey] = rec
		}
	}
	for i, view := range views {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if err := takeUsageFileBudget(b.searchLatestPath(view.Key), budget); err != nil {
			return nil, err
		}
		file, err := b.readLatestSearchIndex(ctx, view.Key)
		if err != nil {
			return nil, err
		}
		if file.Key.SpaceID != view.Key.SpaceID || file.Key.DomainID != view.Key.DomainID || file.Key.SemanticRuleID != view.Key.SemanticRuleID || file.Key.EmbeddingBindingKey != view.Key.EmbeddingBindingKey || file.Key.VectorStoreID != view.Key.VectorStoreID || file.UpdatedAt.IsZero() || file.UpdatedAt.After(states[i].UpdatedAt) || (view.RebuildStartedAt != nil && file.UpdatedAt.Before(*view.RebuildStartedAt)) {
			return nil, ErrUsageProjectionStale
		}
		if int64(len(file.Records)) != states[i].LiveRecordCount {
			return nil, ErrUsageProjectionDrift
		}
		for _, entry := range file.Records {
			rec := entry.Record
			group := live[i][physicalLiveKeyWithoutVectorSpace(rec)]
			k := physicalLiveKey(rec)
			if rec.Tombstone || !recordMatchesSearchIndexKey(rec, view.Key) || rec.SemanticGeneration != view.Generation || rec.RebuildEpoch != view.Epoch || rec.ID == uuid.Nil || rec.ID != group[k].ID || rec.Dimensions <= 0 || len(entry.Vector) != rec.Dimensions {
				return nil, ErrUsageProjectionDrift
			}
			delete(group, k)
		}
		for _, group := range live[i] {
			if len(group) > 0 {
				return nil, ErrUsageProjectionDrift
			}
		}
	}
	return states, ctx.Err()
}

func takeUsageFileBudget(path string, budget *UsageScanBudget) error {
	info, err := os.Stat(path)
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("semantic usage requires regular index files")
	}
	if info.Size() > budget.Bytes {
		return ErrUsageScanLimit
	}
	budget.Bytes -= info.Size()
	return nil
}
