package model

import (
	"fmt"
	"strings"

	"github.com/google/uuid"
)

const SinglePartitionKey = "__single__"

func StableIndexID(commandID string) IndexID {
	return IndexID(stableID("index", strings.TrimSpace(commandID)))
}

func StableIndexVersionID(commandID string) IndexVersionID {
	return IndexVersionID(stableID("index-version", strings.TrimSpace(commandID)))
}

func StablePartitionID(versionID IndexVersionID, partitionKey string) IndexPartitionID {
	partitionKey = strings.TrimSpace(partitionKey)
	if partitionKey == "" {
		partitionKey = SinglePartitionKey
	}
	return IndexPartitionID(stableID("index-partition", string(versionID), partitionKey))
}

func StableGenerationID(versionID IndexVersionID, partitionKey string, nodeID, buildEpoch uint64, algorithm Algorithm) IndexGenerationID {
	return IndexGenerationID(stableID("index-generation", string(versionID), string(StablePartitionID(versionID, partitionKey)), fmt.Sprint(nodeID), fmt.Sprint(buildEpoch), string(algorithm)))
}

func StableSecurityPopulationID(spaceID, domainID string) SecurityPopulationID {
	return SecurityPopulationID(stableID("security-population", strings.TrimSpace(spaceID), strings.TrimSpace(domainID)))
}

func StableSecurityPopulationVersionID(populationID SecurityPopulationID, version uint64, membershipPolicyFingerprint string) SecurityPopulationVersionID {
	return SecurityPopulationVersionID(stableID("security-population-version", string(populationID), fmt.Sprint(version), strings.ToLower(strings.TrimSpace(membershipPolicyFingerprint))))
}

func StableOperationID(commandID string, kind OperationKind) OperationID {
	return OperationID(stableID("index-operation", strings.TrimSpace(commandID), string(kind)))
}

func stableID(parts ...string) string {
	return uuid.NewSHA1(uuid.NameSpaceURL, []byte("mycel:index:v1\x00"+strings.Join(parts, "\x00"))).String()
}
