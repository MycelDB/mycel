// Package shadow performs bounded, side-effect-free Phase 7 lexical target
// comparisons. Reports contain only stable query identifiers and bounded codes.
package shadow

import (
	"context"
	"encoding/hex"
	"errors"
	"math"
	"reflect"
	"regexp"
	"strings"

	lexicalranking "github.com/myceldb/mycel/internal/search/lexical/ranking"
	lexicaltarget "github.com/myceldb/mycel/internal/search/lexical/target"
)

const (
	MaximumQueries           = 100
	MaximumEligibleDocuments = 10_000
	MaximumResultsPerQuery   = 10_000
)

var (
	ErrAdmission           = errors.New("lexical shadow: admission limit exceeded")
	ErrMismatch            = errors.New("lexical shadow: comparison mismatch")
	ErrTargetEvaluation    = errors.New("lexical shadow: target evaluation failed")
	ErrReferenceEvaluation = errors.New("lexical shadow: reference evaluation failed")
)

type Evaluator interface {
	Search(lexicalranking.SearchRequest) (lexicalranking.SearchResponse, error)
	Statistics() lexicaltarget.Statistics
	Binding() lexicaltarget.Binding
}

type Query struct {
	ID                              string
	Request                         lexicalranking.SearchRequest
	TargetAnalyzerEvidenceDigest    string
	ReferenceAnalyzerEvidenceDigest string
}

type Options struct {
	FirstGenerationDigest   string
	RebuiltGenerationDigest string
}

type QueryReport struct {
	ID           string  `json:"id"`
	Passed       bool    `json:"passed"`
	MismatchCode string  `json:"mismatch_code,omitempty"`
	MaximumDelta float64 `json:"maximum_delta,omitempty"`
}

type Report struct {
	SchemaVersion  int           `json:"schema_version"`
	Passed         bool          `json:"passed"`
	QueriesChecked int           `json:"queries_checked"`
	FailureCode    string        `json:"failure_code,omitempty"`
	Queries        []QueryReport `json:"queries"`
}

func Compare(ctx context.Context, target, reference Evaluator, queries []Query, options Options) (Report, error) {
	report := Report{SchemaVersion: 1, Passed: true}
	if target == nil || reference == nil || len(queries) == 0 || len(queries) > MaximumQueries {
		return Report{}, ErrAdmission
	}
	if target.Binding().Normalized() != reference.Binding().Normalized() {
		report.Passed, report.FailureCode = false, "BINDING_MISMATCH"
		return report, ErrMismatch
	}
	if !reflect.DeepEqual(target.Statistics(), reference.Statistics()) {
		report.Passed, report.FailureCode = false, "STATISTICS_MISMATCH"
		return report, ErrMismatch
	}
	firstDigest := strings.ToLower(strings.TrimSpace(options.FirstGenerationDigest))
	rebuiltDigest := strings.ToLower(strings.TrimSpace(options.RebuiltGenerationDigest))
	if !validDigest(firstDigest) || !validDigest(rebuiltDigest) || firstDigest != rebuiltDigest {
		report.Passed, report.FailureCode = false, "GENERATION_DIGEST_MISMATCH"
		return report, ErrMismatch
	}
	seen := make(map[string]struct{}, len(queries))
	for _, query := range queries {
		if err := ctx.Err(); err != nil {
			report.Passed, report.FailureCode = false, "CANCELLED"
			return report, err
		}
		if !validQueryID(query.ID) {
			return Report{}, ErrAdmission
		}
		if _, duplicate := seen[query.ID]; duplicate {
			return Report{}, ErrAdmission
		}
		seen[query.ID] = struct{}{}
		if len(query.Request.EligibleDocumentIDs) == 0 || len(query.Request.EligibleDocumentIDs) > MaximumEligibleDocuments {
			return Report{}, ErrAdmission
		}
		queryReport := QueryReport{ID: query.ID, Passed: true}
		if !validDigest(query.TargetAnalyzerEvidenceDigest) || !validDigest(query.ReferenceAnalyzerEvidenceDigest) || strings.ToLower(query.TargetAnalyzerEvidenceDigest) != strings.ToLower(query.ReferenceAnalyzerEvidenceDigest) {
			queryReport.Passed, queryReport.MismatchCode = false, "ANALYZER_EVIDENCE_MISMATCH"
			report.Passed, report.FailureCode = false, queryReport.MismatchCode
			report.Queries = append(report.Queries, queryReport)
			return report, ErrMismatch
		}
		targetResponse, err := search(ctx, target, query.Request)
		if err != nil {
			queryReport.Passed, queryReport.MismatchCode = false, "TARGET_ERROR"
			report.Passed, report.FailureCode = false, queryReport.MismatchCode
			report.Queries = append(report.Queries, queryReport)
			if ctx.Err() != nil {
				return report, ctx.Err()
			}
			return report, ErrTargetEvaluation
		}
		referenceResponse, err := search(ctx, reference, query.Request)
		if err != nil {
			queryReport.Passed, queryReport.MismatchCode = false, "REFERENCE_ERROR"
			report.Passed, report.FailureCode = false, queryReport.MismatchCode
			report.Queries = append(report.Queries, queryReport)
			if ctx.Err() != nil {
				return report, ctx.Err()
			}
			return report, ErrReferenceEvaluation
		}
		if len(targetResponse.Results) > MaximumResultsPerQuery || len(referenceResponse.Results) > MaximumResultsPerQuery {
			return Report{}, ErrAdmission
		}
		if len(targetResponse.Results) != len(referenceResponse.Results) {
			queryReport.Passed, queryReport.MismatchCode = false, "MATCH_SET_MISMATCH"
		} else {
			for index := range targetResponse.Results {
				left, right := targetResponse.Results[index], referenceResponse.Results[index]
				if left.DocumentID != right.DocumentID || !reflect.DeepEqual(left.MatchedTerms, right.MatchedTerms) || !reflect.DeepEqual(left.MatchedFields, right.MatchedFields) {
					queryReport.Passed, queryReport.MismatchCode = false, "ORDER_OR_EVIDENCE_MISMATCH"
					break
				}
				delta := math.Abs(left.Score - right.Score)
				if delta > queryReport.MaximumDelta {
					queryReport.MaximumDelta = delta
				}
				if delta > 1e-12 {
					queryReport.Passed, queryReport.MismatchCode = false, "SCORE_MISMATCH"
					break
				}
			}
		}
		report.QueriesChecked++
		report.Queries = append(report.Queries, queryReport)
		if !queryReport.Passed {
			report.Passed, report.FailureCode = false, queryReport.MismatchCode
			return report, ErrMismatch
		}
	}
	return report, nil
}

type contextEvaluator interface {
	SearchContext(context.Context, lexicalranking.SearchRequest) (lexicalranking.SearchResponse, error)
}

func search(ctx context.Context, evaluator Evaluator, request lexicalranking.SearchRequest) (lexicalranking.SearchResponse, error) {
	if value, ok := evaluator.(contextEvaluator); ok {
		return value.SearchContext(ctx, request)
	}
	if err := ctx.Err(); err != nil {
		return lexicalranking.SearchResponse{}, err
	}
	response, err := evaluator.Search(request)
	if err != nil {
		return lexicalranking.SearchResponse{}, err
	}
	if err := ctx.Err(); err != nil {
		return lexicalranking.SearchResponse{}, err
	}
	return response, nil
}

var queryIDPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$`)

func validQueryID(value string) bool { return queryIDPattern.MatchString(value) }

func validDigest(value string) bool {
	decoded, err := hex.DecodeString(strings.TrimSpace(value))
	return err == nil && len(decoded) == 32
}
