package semantic

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"

	domainsemantic "github.com/myceldb/mycel/internal/semantic/model"
)

// UsageCatalog is the durable inventory used to verify retained vector usage.
type UsageCatalog struct {
	Rules         []domainsemantic.SemanticGenerationRule
	RuleStates    []domainsemantic.SemanticRuleState
	LegacyIndexes []domainsemantic.SemanticIndex
}

// ReadUsageCatalog does not run SpaceManager.Init: an accounting read must
// neither create a missing catalog nor normalize and rewrite an existing one.
func ReadUsageCatalog(ctx context.Context, location string) (UsageCatalog, error) {
	if err := ctx.Err(); err != nil {
		return UsageCatalog{}, err
	}
	mu := sharedSpaceManagerLock(location)
	mu.RLock()
	defer mu.RUnlock()
	var rules semanticRulesState
	var states semanticRuleStatesState
	var legacy semanticIndexesState
	rulesPath := filepath.Join(location, semanticRulesFileName)
	foundRules, err := readUsageJSON(rulesPath, &rules)
	if err != nil {
		return UsageCatalog{}, err
	}
	if _, err := readUsageJSON(filepath.Join(location, ruleStateFileName), &states); err != nil {
		return UsageCatalog{}, err
	}
	if _, err := readUsageJSON(filepath.Join(location, semanticIndexesFileName), &legacy); err != nil {
		return UsageCatalog{}, err
	}
	if !foundRules {
		// A fresh space has no semantic files. A missing catalog alongside
		// retained projections is not evidence that the space has no rules.
		if _, err := os.Stat(filepath.Join(location, "search_indexes")); !os.IsNotExist(err) || len(states.States) != 0 {
			return UsageCatalog{}, fmt.Errorf("semantic rule catalog is missing alongside retained index state")
		}
	} else if rules.Rules == nil {
		return UsageCatalog{}, fmt.Errorf("semantic rule catalog has no rules inventory")
	}
	if err := ValidateSemanticRuleCatalog(rules.Rules); err != nil {
		return UsageCatalog{}, err
	}
	return UsageCatalog{Rules: rules.Rules, RuleStates: states.States, LegacyIndexes: legacy.Indexes}, ctx.Err()
}

func ReadUsageVectorStores(ctx context.Context, metaDir string) ([]domainsemantic.VectorStoreBackend, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var state vectorStoresState
	ok, err := readUsageJSON(filepath.Join(metaDir, inferenceDirName, vectorStoresFileName), &state)
	if err != nil {
		return nil, err
	}
	if !ok || state.VectorStores == nil {
		return nil, fmt.Errorf("semantic vector store catalog is missing")
	}
	return state.VectorStores, ctx.Err()
}

func readUsageJSON(path string, out any) (bool, error) {
	const maxCatalogBytes = 16 << 20
	f, err := os.Open(path)
	if os.IsNotExist(err) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, maxCatalogBytes+1))
	if err != nil {
		return false, err
	}
	if len(data) > maxCatalogBytes {
		return false, fmt.Errorf("semantic usage catalog exceeds verification limit")
	}
	return true, json.Unmarshal(data, out)
}
