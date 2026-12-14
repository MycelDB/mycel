package model

import (
	"time"

	derivedmodel "github.com/myceldb/mycel/internal/derived/model"
	"github.com/myceldb/mycel/internal/embedding/numerical"
	indexmodel "github.com/myceldb/mycel/internal/index/model"
)

type Fallback string

const (
	FallbackNone                Fallback = "NONE"
	FallbackPendingExactScan    Fallback = "PENDING_EXACT_SCAN"
	FallbackFullExactScan       Fallback = "FULL_EXACT_SCAN"
	FallbackAuthorizedExactScan Fallback = "AUTHORIZED_EXACT_SCAN"
)

type VectorEvidence struct {
	EmbeddingID          string
	SetID                string
	DefinitionVersionID  string
	IndexID              indexmodel.IndexID
	IndexVersionID       indexmodel.IndexVersionID
	IndexGenerationID    indexmodel.IndexGenerationID
	Metric               indexmodel.Metric
	RawMetricValue       float64
	RawMetricOrientation numerical.RawMetricOrientation
	Fallback             Fallback
	Freshness            derivedmodel.Freshness
}

type LexicalEvidence struct {
	DocumentID           string
	ProjectionID         string
	IndexID              indexmodel.IndexID
	IndexVersionID       indexmodel.IndexVersionID
	IndexGenerationID    indexmodel.IndexGenerationID
	RankingAlgorithm     indexmodel.LexicalRankingAlgorithm
	MatchedLexicalFields []string
}

type ScoredCandidate struct {
	EmbeddingID string
	Entity      EntityRef
	Score       float64
	Freshness   derivedmodel.Freshness
	Evidence    VectorEvidence
}

type ResultGraphEvidence struct {
	TraversalID string
	Role        string
	EdgeTypeID  string
	Depth       uint32
}

type ResultPathEvidence struct {
	PathID                     string
	OriginalRank               uint32
	RawScore                   float64
	ReciprocalRankContribution float64
	SourceEntity               EntityRef
	VectorEvidence             *VectorEvidence
	LexicalEvidence            *LexicalEvidence
	GraphEvidence              []ResultGraphEvidence
	Degraded                   bool
}

type FusionEvidence struct {
	Algorithm              string
	ReciprocalRankConstant uint32
	ContributingPathIDs    []string
}

type SearchResult struct {
	Entity          EntityRef
	Score           float64
	Rank            uint32
	Freshness       derivedmodel.Freshness
	Evidence        []VectorEvidence
	LexicalEvidence *LexicalEvidence
	PathEvidence    []ResultPathEvidence
	FusionEvidence  *FusionEvidence
}

type AccessPathKind string

const (
	AccessPathVector  AccessPathKind = "VECTOR"
	AccessPathLexical AccessPathKind = "LEXICAL"
)

type PathEvidence struct {
	PathID                         string
	Kind                           AccessPathKind
	IndexID                        indexmodel.IndexID
	IndexVersionID                 indexmodel.IndexVersionID
	IndexGenerationID              indexmodel.IndexGenerationID
	BaseRevision                   uint64
	SearchableRevision             uint64
	DurableRevision                uint64
	StatisticsRevision             uint64
	Fallback                       Fallback
	MissingDerivedData             uint64
	OutstandingWork                uint64
	Partial                        bool
	Truncated                      bool
	QueryLocalLexicalDocuments     uint64
	LexicalSourceBytesAnalyzed     uint64
	LexicalFallbackDocumentsScored uint64
}

type ReadEvidence struct {
	RequestedRevision           uint64
	ServedRevision              uint64
	VisibleRevision             uint64
	AuthorizationRevision       string
	SecurityPopulationID        indexmodel.SecurityPopulationID
	SecurityPopulationVersionID indexmodel.SecurityPopulationVersionID
	RequestedPolicy             RetrievalPolicy
	AchievedPolicy              RetrievalPolicy
	AccessPaths                 []PathEvidence
	MissingDerivedData          uint64
	Partial                     bool
	Truncated                   bool
}

type ExecutionStatistics struct {
	CandidatesExamined           uint64
	VectorsScored                uint64
	AuthoritativeVectorBytesRead uint64
	PendingRevisionsProcessed    uint64
	RetainedMemoryBytes          uint64
	Elapsed                      time.Duration
	LexicalDocumentsAnalyzed     uint64
	LexicalSourceBytesRead       uint64
	PostingsDecoded              uint64
	TermExpansions               uint64
}

type ExecuteResult struct {
	Results    []SearchResult
	Evidence   ReadEvidence
	Statistics ExecutionStatistics
}
