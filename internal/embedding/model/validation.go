package model

import (
	"errors"
	"fmt"
	"strings"

	"github.com/google/uuid"
	derivedmodel "github.com/myceldb/mycel/internal/derived/model"
	definitionmodel "github.com/myceldb/mycel/internal/embedding/definition"
)

func (o Owner) Validate() error {
	if o.EntityKind != derivedmodel.EntityKindNode && o.EntityKind != derivedmodel.EntityKindEdge {
		return fmt.Errorf("unsupported embedding owner entity kind %q", o.EntityKind)
	}
	if _, err := uuid.Parse(strings.TrimSpace(o.EntityID)); err != nil {
		return errors.New("embedding owner entity_id must be a UUID")
	}
	return nil
}

func (s Set) ValidateMetadata() error {
	if _, err := uuid.Parse(string(s.ID)); err != nil {
		return errors.New("embedding set id must be a UUID")
	}
	if strings.TrimSpace(s.SpaceID) == "" || strings.TrimSpace(s.DomainID) == "" {
		return errors.New("embedding set space and domain are required")
	}
	if err := s.Owner.Validate(); err != nil {
		return err
	}
	if _, err := uuid.Parse(string(s.DefinitionVersionID)); err != nil {
		return errors.New("embedding definition version id must be a UUID")
	}
	if _, err := uuid.Parse(string(s.EmbeddingTypeID)); err != nil {
		return errors.New("embedding type id must be a UUID")
	}
	if strings.TrimSpace(s.EmbeddingTypeFingerprint) == "" {
		return errors.New("embedding type fingerprint is required")
	}
	if s.Generation == 0 {
		return errors.New("embedding set generation must be nonzero")
	}
	switch s.State {
	case SetStateBuilding, SetStateReady, SetStatePublished, SetStateSuperseded, SetStateAborted, SetStateDeleted:
	default:
		return fmt.Errorf("unsupported embedding set state %q", s.State)
	}
	switch s.Origin {
	case SetOriginMycelManaged, SetOriginExternalWorker:
		if strings.TrimSpace(string(s.WorkEpochID)) == "" {
			return errors.New("managed and external worker sets require a work epoch")
		}
	case SetOriginCallerUpload:
	default:
		return fmt.Errorf("unsupported embedding set origin %q", s.Origin)
	}
	if len(s.Sources) != 0 && len(s.SourceFingerprint) != 32 {
		return errors.New("embedding source fingerprint must be a SHA-256 digest")
	}
	sourceKeys := make(map[string]struct{}, len(s.Sources))
	for _, source := range s.Sources {
		if err := source.Ref.Validate(); err != nil {
			return fmt.Errorf("invalid embedding source: %w", err)
		}
		if err := source.Revision.Validate(); err != nil {
			return fmt.Errorf("invalid embedding source revision: %w", err)
		}
		if source.Revision.ConsistencyDomainID != s.DomainID {
			return errors.New("embedding source revision belongs to a different consistency domain")
		}
		if _, exists := sourceKeys[source.Ref.Key()]; exists {
			return errors.New("embedding source snapshots contain a duplicate reference")
		}
		sourceKeys[source.Ref.Key()] = struct{}{}
	}
	preconditionKeys := make(map[string]struct{}, len(s.SourcePreconditions))
	for _, precondition := range s.SourcePreconditions {
		if err := precondition.Validate(); err != nil {
			return fmt.Errorf("invalid embedding source precondition: %w", err)
		}
		if precondition.ExpectedRevision.ConsistencyDomainID != s.DomainID {
			return errors.New("embedding source precondition belongs to a different consistency domain")
		}
		if _, exists := preconditionKeys[precondition.Source.Key()]; exists {
			return errors.New("embedding source preconditions contain a duplicate reference")
		}
		preconditionKeys[precondition.Source.Key()] = struct{}{}
	}
	if s.MaximumVectorBytes > HardMaximumSetVectorBytes {
		return fmt.Errorf("embedding set maximum vector bytes exceeds %d", HardMaximumSetVectorBytes)
	}
	if (s.PublicationBaseSetID == "") != (s.PublicationBaseRevision == 0) {
		return errors.New("embedding publication base identity and revision must be supplied together")
	}
	if s.PublicationBaseSetID != "" {
		if _, err := uuid.Parse(string(s.PublicationBaseSetID)); err != nil {
			return errors.New("embedding publication base set id must be a UUID")
		}
	}
	return nil
}

func (i Instance) ValidateIdentity() error {
	if _, err := uuid.Parse(string(i.ID)); err != nil {
		return errors.New("embedding id must be a UUID")
	}
	if _, err := uuid.Parse(string(i.SetID)); err != nil {
		return errors.New("embedding instance set id must be a UUID")
	}
	if strings.TrimSpace(i.InstanceKey) == "" {
		return errors.New("embedding instance key is required")
	}
	if i.SourceSegment != nil {
		if strings.TrimSpace(i.SourceSegment.SegmentKey) == "" || len(i.SourceSegment.SourceFingerprint) != 32 {
			return errors.New("embedding source segment requires a key and SHA-256 fingerprint")
		}
		for _, source := range i.SourceSegment.Sources {
			if err := source.Validate(); err != nil {
				return fmt.Errorf("invalid source segment reference: %w", err)
			}
		}
	}
	for _, source := range i.RepresentedSources {
		if err := source.Validate(); err != nil {
			return fmt.Errorf("invalid represented source: %w", err)
		}
	}
	return nil
}

func ValidateStateTransition(from, to SetState) error {
	allowed := false
	switch from {
	case SetStateBuilding:
		allowed = to == SetStateReady || to == SetStateAborted
	case SetStateReady:
		allowed = to == SetStatePublished || to == SetStateAborted
	case SetStatePublished:
		allowed = to == SetStateSuperseded
	case SetStateSuperseded, SetStateAborted:
		allowed = to == SetStateDeleted
	}
	if !allowed {
		return fmt.Errorf("embedding set state transition %s -> %s is not allowed", from, to)
	}
	return nil
}

func ValidateFinalize(set Set, cardinality definitionmodel.SourceCardinality, instances []Instance) error {
	if set.State != SetStateBuilding {
		return errors.New("only BUILDING embedding sets may be finalized")
	}
	if cardinality != definitionmodel.SourceSingle && cardinality != definitionmodel.SourceMultiple {
		return errors.New("embedding source cardinality is required")
	}
	if cardinality == definitionmodel.SourceSingle && len(instances) > 1 {
		return errors.New("single-cardinality embedding sets may contain at most one instance")
	}
	if set.ExpectedCount != nil && uint64(len(instances)) != *set.ExpectedCount {
		return fmt.Errorf("embedding set expected %d instances but contains %d", *set.ExpectedCount, len(instances))
	}
	ids := make(map[EmbeddingID]struct{}, len(instances))
	keys := make(map[string]struct{}, len(instances))
	for _, instance := range instances {
		if instance.SetID != set.ID {
			return errors.New("embedding instance belongs to a different set")
		}
		if err := instance.ValidateIdentity(); err != nil {
			return err
		}
		if _, exists := ids[instance.ID]; exists {
			return fmt.Errorf("duplicate embedding id %q", instance.ID)
		}
		ids[instance.ID] = struct{}{}
		if _, exists := keys[instance.InstanceKey]; exists {
			return fmt.Errorf("duplicate embedding instance key %q", instance.InstanceKey)
		}
		keys[instance.InstanceKey] = struct{}{}
	}
	return nil
}
