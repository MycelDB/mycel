package model

import (
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"

	"github.com/google/uuid"
)

// DomainRevision is a committed authoritative transaction revision scoped to
// one consistency domain. It is deliberately not a Raft log index.
type DomainRevision struct {
	ConsistencyDomainID string `json:"consistency_domain_id"`
	Revision            uint64 `json:"revision"`
}

func (r DomainRevision) Validate() error {
	if strings.TrimSpace(r.ConsistencyDomainID) == "" || r.Revision == 0 {
		return errors.New("consistency domain and nonzero revision are required")
	}
	return nil
}

// EntityKind identifies a graph entity addressed by a DataRef.
type EntityKind string

const (
	EntityKindNode EntityKind = "node"
	EntityKindEdge EntityKind = "edge"
)

// DataKind identifies the logical unit whose modification revision is tracked.
type DataKind string

const (
	DataKindEntity               DataKind = "entity"
	DataKindLabels               DataKind = "labels"
	DataKindEndpoints            DataKind = "endpoints"
	DataKindProperty             DataKind = "property"
	DataKindPayload              DataKind = "payload"
	DataKindMeta                 DataKind = "meta"
	DataKindCollectionMembership DataKind = "collection_membership"
)

// DataRef is the transport-neutral reference used for revision tracking and
// dependencies. Declared fields use FieldID; permissive fields use DynamicPath.
type DataRef struct {
	EntityKind   EntityKind `json:"entity_kind,omitempty"`
	EntityID     string     `json:"entity_id,omitempty"`
	Kind         DataKind   `json:"kind"`
	FieldID      string     `json:"field_id,omitempty"`
	DynamicPath  string     `json:"dynamic_path,omitempty"`
	Subpath      string     `json:"subpath,omitempty"`
	CollectionID string     `json:"collection_id,omitempty"`
}

func (r DataRef) Normalize() DataRef {
	r.EntityID = strings.TrimSpace(r.EntityID)
	r.FieldID = strings.TrimSpace(r.FieldID)
	r.DynamicPath = strings.TrimSpace(r.DynamicPath)
	r.Subpath = strings.TrimSpace(r.Subpath)
	r.CollectionID = strings.TrimSpace(r.CollectionID)
	return r
}

func (r DataRef) Validate() error {
	r = r.Normalize()
	if r.Kind == DataKindCollectionMembership {
		if r.CollectionID == "" || r.EntityID != "" || r.FieldID != "" || r.DynamicPath != "" {
			return errors.New("collection membership requires only collection_id")
		}
		return nil
	}
	if r.EntityKind != EntityKindNode && r.EntityKind != EntityKindEdge {
		return fmt.Errorf("unsupported entity kind %q", r.EntityKind)
	}
	if _, err := uuid.Parse(r.EntityID); err != nil {
		return errors.New("data reference entity_id must be a UUID")
	}
	if r.Kind == "" {
		return errors.New("data reference kind is required")
	}
	if r.FieldID != "" && r.DynamicPath != "" {
		return errors.New("field_id and dynamic_path are mutually exclusive")
	}
	switch r.Kind {
	case DataKindEntity, DataKindLabels, DataKindEndpoints:
		if r.FieldID != "" || r.DynamicPath != "" || r.Subpath != "" {
			return errors.New("entity, labels, and endpoints references cannot select a field")
		}
	case DataKindProperty, DataKindPayload, DataKindMeta:
		if r.FieldID == "" && r.DynamicPath == "" {
			return errors.New("field reference requires field_id or dynamic_path")
		}
	default:
		return fmt.Errorf("unsupported data kind %q", r.Kind)
	}
	return nil
}

// Key is a stable, reversible encoding suitable for persistent maps.
func (r DataRef) Key() string {
	r = r.Normalize()
	parts := []string{string(r.EntityKind), r.EntityID, string(r.Kind), r.FieldID, r.DynamicPath, r.Subpath, r.CollectionID}
	raw, _ := json.Marshal(parts)
	return string(raw)
}

func ParseDataRefKey(key string) (DataRef, error) {
	var parts []string
	if err := json.Unmarshal([]byte(key), &parts); err != nil || len(parts) != 7 {
		return DataRef{}, errors.New("invalid data reference key")
	}
	ref := DataRef{EntityKind: EntityKind(parts[0]), EntityID: parts[1], Kind: DataKind(parts[2]), FieldID: parts[3], DynamicPath: parts[4], Subpath: parts[5], CollectionID: parts[6]}
	if err := ref.Validate(); err != nil {
		return DataRef{}, err
	}
	return ref, nil
}

type SecurityOverlayAction string

const (
	SecurityOverlayInvalidate SecurityOverlayAction = "invalidate"
	SecurityOverlayClear      SecurityOverlayAction = "clear"
	SecurityOverlayErase      SecurityOverlayAction = "erase"
)

// SecurityOverlayMutation is a current, non-historical visibility decision.
// Erasure is permanent; ordinary invalidation may be explicitly cleared.
type SecurityOverlayMutation struct {
	Ref    DataRef               `json:"ref"`
	Action SecurityOverlayAction `json:"action"`
}

func (m SecurityOverlayMutation) Validate() error {
	if err := m.Ref.Validate(); err != nil {
		return err
	}
	if m.Ref.Kind != DataKindEntity {
		return errors.New("security overlay requires an entity data reference")
	}
	switch m.Action {
	case SecurityOverlayInvalidate, SecurityOverlayClear, SecurityOverlayErase:
		return nil
	default:
		return fmt.Errorf("unsupported security overlay action %q", m.Action)
	}
}

func (m SecurityOverlayMutation) Key() string { return m.Ref.Key() + "\n" + string(m.Action) }

type SourceSnapshot struct {
	Ref         DataRef        `json:"ref"`
	Revision    DomainRevision `json:"revision"`
	Fingerprint []byte         `json:"fingerprint,omitempty"`
}

// SourcePrecondition is persisted with a derived publication intent and checked
// again at the authoritative publication boundary. It contains revision
// evidence only; source values never enter the transaction command.
type SourcePrecondition struct {
	Source           DataRef        `json:"source"`
	ExpectedRevision DomainRevision `json:"expected_revision"`
	RequireCurrent   bool           `json:"require_current"`
}

func (p SourcePrecondition) Validate() error {
	if err := p.Source.Validate(); err != nil {
		return fmt.Errorf("source: %w", err)
	}
	if err := p.ExpectedRevision.Validate(); err != nil {
		return fmt.Errorf("expected revision: %w", err)
	}
	return nil
}

type DerivationProvenance struct {
	DefinitionVersionID string           `json:"definition_version_id"`
	Sources             []SourceSnapshot `json:"sources"`
	PublishedRevision   DomainRevision   `json:"published_revision"`
	ContractFingerprint []byte           `json:"contract_fingerprint,omitempty"`
}

type DependencyEdge struct {
	Source DataRef `json:"source"`
	Target DataRef `json:"target"`
}

func (e DependencyEdge) Key() string { return e.Source.Key() + "\n" + e.Target.Key() }

// Freshness is evaluated against a selected data revision and current security
// overlays. Invalid dominates stale, stale dominates current, and missing is
// used when no value/provenance exists.
type Freshness string

const (
	FreshnessMissing Freshness = "MISSING"
	FreshnessCurrent Freshness = "CURRENT"
	FreshnessStale   Freshness = "STALE"
	FreshnessInvalid Freshness = "INVALID"
)

type DerivedState struct {
	Target     DataRef              `json:"target"`
	Freshness  Freshness            `json:"freshness"`
	Provenance DerivationProvenance `json:"provenance"`
	Reasons    []string             `json:"reasons,omitempty"`
}

func CanonicalReasons(values []string) []string {
	seen := make(map[string]struct{}, len(values))
	out := make([]string, 0, len(values))
	for _, value := range values {
		value = strings.TrimSpace(value)
		if value == "" {
			continue
		}
		if _, ok := seen[value]; ok {
			continue
		}
		seen[value] = struct{}{}
		out = append(out, value)
	}
	sort.Strings(out)
	return out
}
