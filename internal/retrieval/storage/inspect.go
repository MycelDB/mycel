package storage

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

var (
	ErrInvalidScope = errors.New("retrieval storage: invalid scope")
	ErrInspect      = errors.New("retrieval storage: inspection failed")
)

type RevisionSource interface {
	CurrentRevision(context.Context, Scope) (uint64, error)
}

type Inspector interface {
	Inspect(context.Context, Scope) (Inspection, error)
}

type AuthoritativeIntegritySource interface {
	ValidateAuthoritativeVectors(context.Context, Scope) error
}

type FileInspector struct {
	dataDir   string
	revisions RevisionSource
	now       func() time.Time
}

func NewFileInspector(dataDir string, revisions RevisionSource) (*FileInspector, error) {
	dataDir = strings.TrimSpace(dataDir)
	if dataDir == "" || revisions == nil {
		return nil, errors.New("retrieval storage inspector dependencies are incomplete")
	}
	absolute, err := filepath.Abs(dataDir)
	if err != nil {
		return nil, fmt.Errorf("%w: resolve data root", ErrInspect)
	}
	return &FileInspector{dataDir: filepath.Clean(absolute), revisions: revisions, now: time.Now}, nil
}

func (i *FileInspector) Inspect(ctx context.Context, scope Scope) (Inspection, error) {
	if err := validateScope(scope); err != nil {
		return Inspection{}, err
	}
	revision, err := i.revisions.CurrentRevision(ctx, scope)
	if err != nil {
		return Inspection{}, fmt.Errorf("%w: resolve current revision", ErrInspect)
	}
	items := make([]InventoryItem, 0, 4)
	appendPath := func(relative string, classification Classification, kind ItemKind, formatID string, regenerable bool) error {
		item, present, inspectErr := i.inspectPath(scope, relative, classification, kind, formatID, regenerable)
		if inspectErr != nil {
			return inspectErr
		}
		if present {
			items = append(items, item)
		}
		return nil
	}

	domainRelative := filepath.Join("graphs", scope.SpaceID, "domains", scope.DomainID)
	if err := appendPath(domainRelative, ClassificationAuthoritative, ItemKindDomainCatalog, "graph-domain-v1", false); err != nil {
		return Inspection{}, err
	}
	if err := appendPath(filepath.Join(domainRelative, "vectors"), ClassificationAuthoritative, ItemKindAuthoritativeVectorSegment, "embedding-segment-v1", false); err != nil {
		return Inspection{}, err
	}
	if integrity, ok := i.revisions.(AuthoritativeIntegritySource); ok {
		for index := range items {
			if items[index].Kind != ItemKindAuthoritativeVectorSegment {
				continue
			}
			if err := integrity.ValidateAuthoritativeVectors(ctx, scope); err != nil {
				items[index].State = ItemStateCorrupt
				items[index].Diagnostics = append(items[index].Diagnostics, Diagnostic{Code: "AUTHORITATIVE_VECTOR_INTEGRITY_FAILED", Severity: DiagnosticSeverityError, Field: "item_id", Message: "authoritative vector integrity validation failed; restore is required"})
			}
			break
		}
	}
	if err := appendPath(filepath.Join("search", "lexical", scope.SpaceID, scope.DomainID), ClassificationRebuildableDerived, ItemKindLexicalGeneration, "lexical-generation-v1", true); err != nil {
		return Inspection{}, err
	}
	// This is the transitional semantic root owned by the pre-replacement
	// semantic subsystem. It is intentionally classified as ambiguous until a
	// conversion proves whether all contained values have authoritative owners.
	if err := appendPath(filepath.Join("graphs", scope.SpaceID, "semantic"), ClassificationAmbiguousLegacy, ItemKindLegacySemanticRoot, "legacy-semantic-root", false); err != nil {
		return Inspection{}, err
	}

	sort.Slice(items, func(a, b int) bool { return items[a].ItemID < items[b].ItemID })
	blocked := false
	for _, item := range items {
		if item.Classification == ClassificationAmbiguousLegacy || item.State == ItemStateCorrupt || item.State == ItemStateMigrationRequired || item.State == ItemStateUnknown {
			blocked = true
			break
		}
	}
	digest, err := inventoryDigest(scope, revision, items)
	if err != nil {
		return Inspection{}, fmt.Errorf("%w: digest inventory", ErrInspect)
	}
	return Inspection{Scope: scope, Revision: revision, InventoryDigest: digest, Items: items, ReadinessBlocked: blocked, InspectTime: i.now().UTC()}, nil
}

func (i *FileInspector) inspectPath(scope Scope, relative string, classification Classification, kind ItemKind, formatID string, regenerable bool) (InventoryItem, bool, error) {
	path := filepath.Join(i.dataDir, relative)
	if !pathWithin(i.dataDir, path) {
		return InventoryItem{}, false, ErrInvalidScope
	}
	info, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return InventoryItem{}, false, nil
	}
	if err != nil {
		return InventoryItem{}, false, fmt.Errorf("%w: read inventory item metadata", ErrInspect)
	}
	state := ItemStateHealthy
	var diagnostics []Diagnostic
	if info.Mode()&os.ModeSymlink != 0 {
		state = ItemStateMigrationRequired
		diagnostics = append(diagnostics, Diagnostic{Code: "STORAGE_SYMLINK_REQUIRES_REVIEW", Severity: DiagnosticSeverityError, Field: "item_id", Message: "storage item is a symbolic link and requires operator review"})
	} else if !info.IsDir() {
		state = ItemStateCorrupt
		diagnostics = append(diagnostics, Diagnostic{Code: "STORAGE_ROOT_NOT_DIRECTORY", Severity: DiagnosticSeverityError, Field: "item_id", Message: "storage item root is not a directory"})
	} else if classification == ClassificationAmbiguousLegacy {
		state = ItemStateMigrationRequired
		diagnostics = append(diagnostics, Diagnostic{Code: "MIGRATION_REQUIRED", Severity: DiagnosticSeverityWarning, Field: "item_id", Message: "legacy storage requires an explicit conversion or archive plan"})
	}
	itemID := opaqueItemID(scope, kind, formatID)
	return InventoryItem{ItemID: itemID, Classification: classification, Kind: kind, State: state, Scope: scope, ResourceID: scope.DomainID, FormatID: formatID, Regenerable: regenerable, Diagnostics: diagnostics}, true, nil
}

func validateScope(scope Scope) error {
	if !safeComponent(scope.SpaceID) || !safeComponent(scope.DomainID) {
		return ErrInvalidScope
	}
	return nil
}

func safeComponent(value string) bool {
	value = strings.TrimSpace(value)
	return value != "" && value != "." && value != ".." && value == filepath.Base(value) && !strings.ContainsAny(value, `/\\`) && strings.IndexByte(value, 0) < 0
}

func pathWithin(root, candidate string) bool {
	relative, err := filepath.Rel(root, candidate)
	return err == nil && relative != ".." && !strings.HasPrefix(relative, ".."+string(filepath.Separator))
}

func opaqueItemID(scope Scope, kind ItemKind, formatID string) string {
	digest := sha256.Sum256([]byte(fmt.Sprintf("retrieval-storage-item-v1\x00%s\x00%s\x00%d\x00%s", scope.SpaceID, scope.DomainID, kind, formatID)))
	return "rsi_" + hex.EncodeToString(digest[:16])
}

type digestItem struct {
	ItemID              string         `json:"item_id"`
	Classification      Classification `json:"classification"`
	Kind                ItemKind       `json:"kind"`
	State               ItemState      `json:"state"`
	ResourceID          string         `json:"resource_id"`
	VersionID           string         `json:"version_id"`
	NodeID              uint64         `json:"node_id"`
	FormatID            string         `json:"format_id"`
	Regenerable         bool           `json:"regenerable"`
	ExternallyGenerated bool           `json:"externally_generated"`
}

func inventoryDigest(scope Scope, revision uint64, items []InventoryItem) ([32]byte, error) {
	canonical := struct {
		Version  uint32       `json:"version"`
		Scope    Scope        `json:"scope"`
		Revision uint64       `json:"revision"`
		Items    []digestItem `json:"items"`
	}{Version: 1, Scope: scope, Revision: revision, Items: make([]digestItem, 0, len(items))}
	for _, item := range items {
		canonical.Items = append(canonical.Items, digestItem{ItemID: item.ItemID, Classification: item.Classification, Kind: item.Kind, State: item.State, ResourceID: item.ResourceID, VersionID: item.VersionID, NodeID: item.NodeID, FormatID: item.FormatID, Regenerable: item.Regenerable, ExternallyGenerated: item.ExternallyGenerated})
	}
	raw, err := json.Marshal(canonical)
	if err != nil {
		return [32]byte{}, err
	}
	return sha256.Sum256(raw), nil
}
