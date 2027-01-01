package service

import (
	"sort"
	"strings"
)

// LegacyInferenceMigrationBlockerCategory is a bounded, redacted summary of
// migration blockers. It intentionally contains no resource identity or raw
// reason text.
type LegacyInferenceMigrationBlockerCategory struct {
	ResourceType string `json:"resource_type"`
	ReasonCode   string `json:"reason_code"`
	Count        int    `json:"count"`
}

// SanitizedBlockerSummary groups blockers by allow-listed resource type and
// stable reason code. Unknown or newly added values are collapsed to "other"
// so callers can safely include this summary in startup diagnostics.
func (r LegacyInferenceMigrationReport) SanitizedBlockerSummary() []LegacyInferenceMigrationBlockerCategory {
	counts := make(map[string]int)
	for _, blocker := range r.Blockers {
		resourceType := legacyInferenceMigrationSafeResourceType(blocker.ResourceType)
		reasonCode := "other"
		if resourceType != "other" {
			reasonCode = legacyInferenceMigrationReasonCode(resourceType, blocker.Reason)
		}
		key := resourceType + "\x00" + reasonCode
		counts[key]++
	}

	keys := make([]string, 0, len(counts))
	for key := range counts {
		keys = append(keys, key)
	}
	sort.Strings(keys)

	categories := make([]LegacyInferenceMigrationBlockerCategory, 0, len(keys))
	for _, key := range keys {
		separator := strings.IndexByte(key, 0)
		categories = append(categories, LegacyInferenceMigrationBlockerCategory{
			ResourceType: key[:separator],
			ReasonCode:   key[separator+1:],
			Count:        counts[key],
		})
	}
	return categories
}

func legacyInferenceMigrationSafeResourceType(value string) string {
	switch value {
	case "space", "secret", "credential", "endpoint", "model", "capability",
		"profile", "credential_grant", "authorization_policy", "policy_decision",
		"budget_scope", "usage_event":
		return value
	default:
		return "other"
	}
}

func legacyInferenceMigrationReasonCode(resourceType, reason string) string {
	switch resourceType {
	case "space":
		switch reason {
		case "legacy inference inventory space id is invalid", "legacy inference storage directory does not have a UUID space identity":
			return "space_identity_invalid"
		}
	case "secret":
		if reason == "legacy secret versions require explicit credential recreation" {
			return "credential_recreation_required"
		}
	case "credential":
		if reason == "legacy credentials do not expose a reusable replacement secret-version contract" {
			return "secret_version_contract_missing"
		}
	case "endpoint":
		switch reason {
		case "legacy endpoint identity is missing":
			return "identity_missing"
		case "disabled legacy endpoints require an explicit lifecycle decision":
			return "disabled_requires_review"
		case "legacy endpoint metadata may contain unmapped provider configuration":
			return "unmapped_metadata"
		case "legacy endpoint key is missing":
			return "key_missing"
		}
		if strings.HasPrefix(reason, "legacy endpoint contract is not an exact replacement endpoint: ") {
			return "replacement_contract_invalid"
		}
	case "model":
		switch reason {
		case "legacy model identity is missing":
			return "identity_missing"
		case "disabled legacy models require an explicit lifecycle decision":
			return "disabled_requires_review"
		case "legacy model metadata or connector restrictions have no exact replacement contract":
			return "unmapped_metadata"
		case "legacy embedding models do not identify an exact embedding type and structural fingerprint":
			return "embedding_contract_ambiguous"
		case "legacy non-embedding model contains vector output fields":
			return "unexpected_vector_fields"
		case "legacy model token limits are invalid":
			return "invalid_limits"
		case "legacy model key is missing":
			return "key_missing"
		}
		if strings.HasPrefix(reason, "legacy model contract is not an exact replacement model: ") {
			return "replacement_contract_invalid"
		}
	case "capability":
		switch reason {
		case "legacy capability identity is missing":
			return "identity_missing"
		case "disabled legacy capabilities require an explicit lifecycle decision":
			return "disabled_requires_review"
		case "legacy capability provider overrides, metadata or untyped defaults have no exact replacement contract":
			return "unmapped_provider_fields"
		case "legacy capability limits are invalid":
			return "invalid_limits"
		case "legacy capability endpoint is missing or blocked", "legacy capability model is missing or blocked":
			return "dependency_missing_or_blocked"
		case "legacy capability key is missing":
			return "key_missing"
		}
		if strings.HasPrefix(reason, "legacy capability and model are incompatible: ") {
			return "model_capability_incompatible"
		}
		if strings.HasPrefix(reason, "legacy capability contract is not an exact replacement capability: ") {
			return "replacement_contract_invalid"
		}
	case "profile":
		if reason == "legacy profile aliases do not identify exact endpoint, model, preprocessing and output-contract versions" {
			return "mutable_alias_mapping"
		}
	case "credential_grant":
		if reason == "legacy grants reference mutable resource aliases" {
			return "mutable_alias_mapping"
		}
	case "authorization_policy":
		if reason == "legacy policies reference mutable resource aliases" {
			return "mutable_alias_mapping"
		}
	case "policy_decision":
		if reason == "legacy decision evidence cannot be attached to an exact replacement attempt without immutable route versions" {
			return "immutable_route_version_missing"
		}
	case "budget_scope":
		if reason == "legacy mutable budget scopes do not identify an immutable replacement budget-policy version" {
			return "immutable_policy_version_missing"
		}
	case "usage_event":
		if reason == "legacy usage evidence does not identify an exact replacement attempt and price version" {
			return "attempt_price_version_missing"
		}
	}

	if reason == "multiple legacy resources map to the same replacement key" {
		return "replacement_key_collision"
	}
	if reason == "replacement key is already owned by a different resource identity" {
		return "replacement_key_owned"
	}
	if reason == "deterministic replacement identity already exists with a different contract" {
		return "replacement_identity_conflict"
	}
	return "other"
}
