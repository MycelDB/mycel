package storage

import "time"

type Scope struct {
	SpaceID  string
	DomainID string
}

type Classification uint8

const (
	ClassificationUnspecified Classification = iota
	ClassificationAuthoritative
	ClassificationRebuildableDerived
	ClassificationAmbiguousLegacy
)

type ItemKind uint8

const (
	ItemKindUnspecified ItemKind = iota
	ItemKindDomainCatalog
	ItemKindEmbeddingSet
	ItemKindAuthoritativeVectorSegment
	ItemKindInferenceAttemptLog
	ItemKindTransactionLog
	ItemKindIndexGeneration
	ItemKindLexicalGeneration
	ItemKindLegacySemanticRoot
	ItemKindLegacyLexicalRoot
	ItemKindUnknownRoot
)

type ItemState uint8

const (
	ItemStateUnspecified ItemState = iota
	ItemStateHealthy
	ItemStateStale
	ItemStateCorrupt
	ItemStateQuarantined
	ItemStateMigrationRequired
	ItemStateUnknown
)

type DiagnosticSeverity uint8

const (
	DiagnosticSeverityUnspecified DiagnosticSeverity = iota
	DiagnosticSeverityInfo
	DiagnosticSeverityWarning
	DiagnosticSeverityError
)

type Diagnostic struct {
	Code     string
	Severity DiagnosticSeverity
	Field    string
	Message  string
}

type InventoryItem struct {
	ItemID              string
	Classification      Classification
	Kind                ItemKind
	State               ItemState
	Scope               Scope
	ResourceID          string
	VersionID           string
	NodeID              uint64
	FormatID            string
	Regenerable         bool
	ExternallyGenerated bool
	Diagnostics         []Diagnostic
}

type Inspection struct {
	Scope            Scope
	Revision         uint64
	InventoryDigest  [32]byte
	Items            []InventoryItem
	ReadinessBlocked bool
	Diagnostics      []Diagnostic
	InspectTime      time.Time
}

type Action uint8

const (
	ActionUnspecified Action = iota
	ActionValidate
	ActionRebuildDerived
	ActionArchiveAmbiguousLegacy
	ActionResetAuthoritativeEmbeddings
)

type Consequence uint8

const (
	ConsequenceUnspecified Consequence = iota
	ConsequenceReadinessBlockedDuringAction
	ConsequenceDerivedRebuildRequired
	ConsequenceLegacyArchiveCreated
	ConsequenceAuthoritativeEmbeddingsRemoved
	ConsequenceExternalDataMayNotRegenerate
	ConsequenceBackupRestoreRequiredForRollback
)

type Requirements struct {
	DomainQuiescence           bool
	VerifiedBackup             bool
	ExternalDataAcknowledgment bool
	DevelopmentOnly            bool
}

type Plan struct {
	PlanID             string
	Scope              Scope
	Action             Action
	BaseRevision       uint64
	InventoryDigest    [32]byte
	PlanDigest         [32]byte
	ConfirmationToken  []byte
	SelectedItemIDs    []string
	Consequences       []Consequence
	Requirements       Requirements
	Diagnostics        []Diagnostic
	Applicable         bool
	ExpireTime         time.Time
	confirmationSHA256 [32]byte
}

type OperationState uint8

const (
	OperationStateUnspecified OperationState = iota
	OperationStatePending
	OperationStateRunning
	OperationStateWaitingForConfirmation
	OperationStateSucceeded
	OperationStateFailed
	OperationStateCancelled
)

type Operation struct {
	OperationID         string
	PlanID              string
	PlanDigest          [32]byte
	InventoryDigest     [32]byte
	VerifiedBackupSetID string
	Action              Action
	Scope               Scope
	SelectedItemIDs     []string
	State               OperationState
	CompletedUnits      uint64
	TotalUnits          uint64
	Stage               string
	Cancellable         bool
	LogicalRevision     uint64
	TerminalReason      string
	TerminalMessage     string
	EventSequence       uint64
	CreateTime          time.Time
	UpdateTime          time.Time
}
