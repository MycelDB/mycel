package service

import (
	"errors"
	"fmt"

	indexmodel "github.com/myceldb/mycel/internal/index/model"
)

const (
	BenchmarkCandidateAdaptivePromotionEntryCount uint64 = 25_000
	BenchmarkCandidateAdaptiveDemotionEntryCount  uint64 = 10_000
)

// AdaptiveGenerationPolicy controls replica-local physical algorithm changes.
// Thresholds are operational policy, not immutable index-version structure.
// Demotion must remain below promotion to provide hysteresis.
type AdaptiveGenerationPolicy struct {
	PromotionEntryCount uint64
	DemotionEntryCount  uint64
}

// BenchmarkCandidateAdaptiveGenerationPolicy returns the current small-scale
// crossover candidate. It must not be enabled as the daemon default until the
// accepted large-dataset recall gate passes.
func BenchmarkCandidateAdaptiveGenerationPolicy() AdaptiveGenerationPolicy {
	return AdaptiveGenerationPolicy{PromotionEntryCount: BenchmarkCandidateAdaptivePromotionEntryCount, DemotionEntryCount: BenchmarkCandidateAdaptiveDemotionEntryCount}
}

func (policy AdaptiveGenerationPolicy) Validate() error {
	if policy.PromotionEntryCount == 0 {
		return errors.New("index adaptive policy: promotion entry count is required")
	}
	if policy.DemotionEntryCount >= policy.PromotionEntryCount {
		return errors.New("index adaptive policy: demotion entry count must be below promotion entry count")
	}
	return nil
}

func (policy AdaptiveGenerationPolicy) Select(current indexmodel.Algorithm, entryCount uint64, permitted []indexmodel.Algorithm) (indexmodel.Algorithm, error) {
	if err := policy.Validate(); err != nil {
		return "", err
	}
	hasFlat, hasHNSW := permittedAlgorithm(permitted, indexmodel.AlgorithmFlat), permittedAlgorithm(permitted, indexmodel.AlgorithmHNSW)
	switch {
	case hasFlat && !hasHNSW:
		return indexmodel.AlgorithmFlat, nil
	case hasHNSW && !hasFlat:
		return indexmodel.AlgorithmHNSW, nil
	case !hasFlat && !hasHNSW:
		return "", fmt.Errorf("%w: no supported physical algorithm is permitted", ErrUnsupportedAlgorithm)
	}
	if current == indexmodel.AlgorithmHNSW {
		if entryCount <= policy.DemotionEntryCount {
			return indexmodel.AlgorithmFlat, nil
		}
		return indexmodel.AlgorithmHNSW, nil
	}
	if entryCount >= policy.PromotionEntryCount {
		return indexmodel.AlgorithmHNSW, nil
	}
	return indexmodel.AlgorithmFlat, nil
}

func permittedAlgorithm(values []indexmodel.Algorithm, target indexmodel.Algorithm) bool {
	for _, value := range values {
		if value == target {
			return true
		}
	}
	return false
}
