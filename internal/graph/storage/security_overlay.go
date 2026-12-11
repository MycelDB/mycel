package graphstorage

import (
	"encoding/json"
	"fmt"

	"github.com/google/uuid"
	derived "github.com/myceldb/mycel/internal/derived/model"
	graph "github.com/myceldb/mycel/internal/graph/model"
)

type securityOverlayBatch struct {
	SecurityMutations []derived.SecurityOverlayMutation `json:"security_mutations,omitempty"`
}

func validateSecurityOverlayBatch(batch ChangeBatchInput) error {
	mutations, err := securityOverlayMutations(batch)
	if err != nil {
		return err
	}
	for _, mutation := range mutations {
		if err := mutation.Validate(); err != nil {
			return fmt.Errorf("%w: invalid security overlay mutation: %v", ErrInvalidRecord, err)
		}
	}
	return nil
}

func securityOverlayMutations(batch ChangeBatchInput) ([]derived.SecurityOverlayMutation, error) {
	if (batch.Kind != "" && batch.Kind != ChangeBatchKindGraph) || len(batch.Payload) == 0 {
		return nil, nil
	}
	var payload securityOverlayBatch
	if err := json.Unmarshal(batch.Payload, &payload); err != nil {
		return nil, fmt.Errorf("%w: decode graph change batch: %v", ErrInvalidRecord, err)
	}
	return payload.SecurityMutations, nil
}

func (s *LocalStore) applySecurityOverlayBatchLocked(batch CommittedChangeBatch) error {
	if batch.Kind != ChangeBatchKindGraph || len(batch.Payload) == 0 {
		return nil
	}
	var payload securityOverlayBatch
	if err := json.Unmarshal(batch.Payload, &payload); err != nil {
		return fmt.Errorf("%w: decode graph security overlay: %v", ErrInvalidRecord, err)
	}
	for _, mutation := range payload.SecurityMutations {
		if err := mutation.Validate(); err != nil {
			return fmt.Errorf("%w: invalid graph security overlay: %v", ErrInvalidRecord, err)
		}
		key := mutation.Ref.Normalize().Key()
		switch mutation.Action {
		case derived.SecurityOverlayInvalidate:
			if !s.securityErasures[key] {
				s.securityInvalidations[key] = true
			}
		case derived.SecurityOverlayClear:
			if !s.securityErasures[key] {
				delete(s.securityInvalidations, key)
			}
		case derived.SecurityOverlayErase:
			s.securityErasures[key] = true
			s.securityInvalidations[key] = true
		}
	}
	if len(payload.SecurityMutations) > 0 {
		s.securityRevision = batch.Revision
	}
	return nil
}

func (s *LocalStore) rebuildSecurityOverlayLocked() error {
	s.securityInvalidations = map[string]bool{}
	s.securityErasures = map[string]bool{}
	s.securityRevision = 0
	for revision := uint64(1); revision <= s.revision; revision++ {
		batch, ok := s.changeBatches[revision]
		if !ok {
			continue
		}
		if err := s.applySecurityOverlayBatchLocked(batch); err != nil {
			return err
		}
	}
	return nil
}

func securityNodeRef(id graph.NodeID) derived.DataRef {
	return derived.DataRef{EntityKind: derived.EntityKindNode, EntityID: id.String(), Kind: derived.DataKindEntity}
}

func securityEdgeRef(id graph.EdgeID) derived.DataRef {
	return derived.DataRef{EntityKind: derived.EntityKindEdge, EntityID: id.String(), Kind: derived.DataKindEntity}
}

func (s *LocalStore) nodeSecurityDeniedLocked(id graph.NodeID) bool {
	return s.securityInvalidations[securityNodeRef(id).Key()]
}

func (s *LocalStore) edgeSecurityDeniedLocked(edge graph.Edge) bool {
	return s.securityInvalidations[securityEdgeRef(edge.ID).Key()] || s.nodeSecurityDeniedLocked(edge.FromID) || s.nodeSecurityDeniedLocked(edge.ToID)
}

func (s *LocalStore) entitySecurityErasedLocked(ref derived.DataRef) bool {
	return s.securityErasures[ref.Normalize().Key()]
}

func (s *LocalStore) SecurityRevision() uint64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.securityRevision
}

// EntitySecurityDenied reports the current non-historical deny state, including
// endpoint-derived denial for edge entities. Ordinary deletion is not denial.
func (s *LocalStore) EntitySecurityDenied(ref derived.DataRef) (bool, error) {
	if err := ref.Validate(); err != nil || ref.Kind != derived.DataKindEntity {
		return false, fmt.Errorf("%w: invalid security overlay reference", ErrInvalidRecord)
	}
	id, err := uuid.Parse(ref.EntityID)
	if err != nil {
		return false, fmt.Errorf("%w: invalid security overlay entity id", ErrInvalidRecord)
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	switch ref.EntityKind {
	case derived.EntityKindNode:
		return s.nodeSecurityDeniedLocked(graph.NodeID(id)), nil
	case derived.EntityKindEdge:
		if edge, ok := s.edgeRecords[graph.EdgeID(id)]; ok {
			return s.edgeSecurityDeniedLocked(edge), nil
		}
		history := s.edgeHistory[graph.EdgeID(id)]
		for index := len(history) - 1; index >= 0; index-- {
			if history[index].Entity.ID != uuid.Nil {
				return s.edgeSecurityDeniedLocked(history[index].Entity), nil
			}
		}
		return s.securityInvalidations[ref.Normalize().Key()], nil
	default:
		return false, fmt.Errorf("%w: unsupported security overlay entity kind", ErrUnsupported)
	}
}

// SecurityOverlay reports the current non-historical deny state for an entity.
func (s *LocalStore) SecurityOverlay(ref derived.DataRef) (invalidated bool, erased bool, err error) {
	if err := ref.Validate(); err != nil || ref.Kind != derived.DataKindEntity {
		return false, false, fmt.Errorf("%w: invalid security overlay reference", ErrInvalidRecord)
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	key := ref.Normalize().Key()
	return s.securityInvalidations[key], s.securityErasures[key], nil
}
