package model

import "time"

type Readiness string

const (
	ReadinessPending Readiness = "PENDING"
	ReadinessReady   Readiness = "READY"
	ReadinessBlocked Readiness = "BLOCKED"
	ReadinessFailed  Readiness = "FAILED"
)

type DiagnosticSeverity string

const (
	DiagnosticInfo    DiagnosticSeverity = "INFO"
	DiagnosticWarning DiagnosticSeverity = "WARNING"
	DiagnosticError   DiagnosticSeverity = "ERROR"
)

type ValidationDiagnostic struct {
	Code     string             `json:"code"`
	Severity DiagnosticSeverity `json:"severity"`
	Path     string             `json:"path,omitempty"`
	Message  string             `json:"message"`
	Metadata map[string]string  `json:"metadata,omitempty"`
}

type ParameterValueKind string

const (
	ParameterString     ParameterValueKind = "STRING"
	ParameterInteger    ParameterValueKind = "INTEGER"
	ParameterNumber     ParameterValueKind = "NUMBER"
	ParameterBoolean    ParameterValueKind = "BOOLEAN"
	ParameterStringList ParameterValueKind = "STRING_LIST"
)

type ParameterValue struct {
	Kind       ParameterValueKind `json:"kind"`
	String     string             `json:"string,omitempty"`
	Integer    int64              `json:"integer,omitempty"`
	Number     float64            `json:"number,omitempty"`
	Boolean    bool               `json:"boolean,omitempty"`
	StringList []string           `json:"string_list,omitempty"`
}

type ResolvedDependency struct {
	Identity              ResourceIdentity `json:"identity"`
	StructuralFingerprint string           `json:"structural_fingerprint"`
	DependencyKind        string           `json:"dependency_kind"`
}

type UsageReference struct {
	Owner         ResourceIdentity `json:"owner"`
	UsageKind     string           `json:"usage_kind"`
	OwnerRevision uint64           `json:"owner_revision,omitempty"`
	CreateTime    time.Time        `json:"create_time"`
}

type LocalClaimBindingState string

const (
	LocalClaimBound     LocalClaimBindingState = "BOUND"
	LocalClaimAbandoned LocalClaimBindingState = "ABANDONED"
	LocalClaimDeleted   LocalClaimBindingState = "DELETED"
)

type LocalClaimTombstone struct {
	UsageClaimID             string                 `json:"usage_claim_id"`
	EmbeddingTypeID          string                 `json:"embedding_type_id"`
	EmbeddingTypeFingerprint string                 `json:"embedding_type_fingerprint"`
	Root                     ResourceIdentity       `json:"root"`
	State                    LocalClaimBindingState `json:"state"`
	Diagnostic               string                 `json:"diagnostic,omitempty"`
	CreateTime               time.Time              `json:"create_time"`
	UpdateTime               time.Time              `json:"update_time"`
}
