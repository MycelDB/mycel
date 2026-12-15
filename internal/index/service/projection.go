package service

import (
	"fmt"
	"strconv"
	"strings"

	indexmodel "github.com/myceldb/mycel/internal/index/model"
	indexstorage "github.com/myceldb/mycel/internal/index/storage"
	"github.com/myceldb/mycel/internal/projection"
)

func ProjectionDefinition(version indexmodel.Version, partitionKey string, configurationEpoch uint64) (projection.Definition, error) {
	if err := version.Validate(); err != nil {
		return projection.Definition{}, err
	}
	if configurationEpoch == 0 {
		return projection.Definition{}, fmt.Errorf("%w: projection configuration epoch is required", ErrInvalidArgument)
	}
	partitionKey = strings.TrimSpace(partitionKey)
	if partitionKey == "" {
		partitionKey = indexmodel.SinglePartitionKey
	}
	partitionID := indexmodel.StablePartitionID(version.ID, partitionKey)
	scope := projection.Scope{SpaceID: version.SpaceID, DomainID: version.DomainID}
	key := strings.Join([]string{"vector-index", string(version.ID), string(partitionID)}, "/")
	id, err := projection.IDFor(projection.KindVectorIndex, scope, key)
	if err != nil {
		return projection.Definition{}, err
	}
	definition := projection.Definition{
		ID: id, Kind: projection.KindVectorIndex, Scope: scope, Key: key,
		ConfigurationHash: version.StructuralFingerprint, ConfigurationEpoch: configurationEpoch,
		MaterializerVersion: indexstorage.MaterializerVersion,
	}
	return definition, definition.Validate()
}

func ProjectionDefinitionRecord(version indexmodel.Version, partitionKey string, configurationEpoch uint64) (projection.Record, error) {
	definition, err := ProjectionDefinition(version, partitionKey, configurationEpoch)
	if err != nil {
		return projection.Record{}, err
	}
	return projection.Record{Version: projection.RecordVersion, Type: projection.RecordTypeDefinitionUpsert, Definition: &definition}, nil
}

func ProjectionFrontierRecord(definition projection.Definition, revision uint64) (projection.Record, error) {
	if err := definition.Validate(); err != nil {
		return projection.Record{}, err
	}
	if revision == 0 {
		return projection.Record{}, fmt.Errorf("%w: projection frontier revision is required", ErrInvalidArgument)
	}
	frontier := projection.DesiredFrontier{ProjectionID: definition.ID, Required: projection.Frontier{Revision: revision}, ConfigurationEpoch: definition.ConfigurationEpoch}
	return projection.Record{Version: projection.RecordVersion, Type: projection.RecordTypeFrontierAdvance, Frontier: &frontier}, nil
}

func ProjectionReplicaStatus(definition projection.Definition, generation indexmodel.Generation, nodeID string, requiredRevision, fencingEpoch uint64) (projection.ReplicaStatus, error) {
	if err := definition.Validate(); err != nil {
		return projection.ReplicaStatus{}, err
	}
	if err := generation.Validate(); err != nil {
		return projection.ReplicaStatus{}, err
	}
	if strings.TrimSpace(nodeID) == "" || requiredRevision == 0 || fencingEpoch == 0 {
		return projection.ReplicaStatus{}, fmt.Errorf("%w: replica node, frontier, and fence are required", ErrInvalidArgument)
	}
	state, reasons := projectionState(generation.State)
	status := projection.ReplicaStatus{
		ProjectionID: definition.ID, NodeID: strings.TrimSpace(nodeID), State: state, Reasons: reasons,
		Required: projection.Frontier{Revision: requiredRevision}, Published: projection.Frontier{Revision: generation.DurableRevision},
		ConfigurationEpoch: definition.ConfigurationEpoch, MaterializerVersion: definition.MaterializerVersion,
		FencingEpoch: fencingEpoch, ArtifactGeneration: string(generation.ID),
	}
	if generation.State == indexmodel.GenerationStateBuilding || generation.State == indexmodel.GenerationStateFailed {
		status.ArtifactGeneration = ""
	}
	if err := status.Validate(); err != nil {
		return projection.ReplicaStatus{}, err
	}
	return status, nil
}

func ProjectionReplicaStatusRecord(status projection.ReplicaStatus) (projection.Record, error) {
	if err := status.Validate(); err != nil {
		return projection.Record{}, err
	}
	return projection.Record{Version: projection.RecordVersion, Type: projection.RecordTypeReplicaStatus, Replica: &status}, nil
}

func ProjectionCommandID(operation string, definition projection.Definition, revision, fencingEpoch uint64) string {
	return strings.Join([]string{"index-projection-v1", strings.TrimSpace(operation), definition.ID.String(), strconv.FormatUint(revision, 10), strconv.FormatUint(fencingEpoch, 10)}, ":")
}

func projectionState(state indexmodel.GenerationState) (projection.State, []projection.Reason) {
	switch state {
	case indexmodel.GenerationStateBuilding:
		return projection.StateBuilding, nil
	case indexmodel.GenerationStateCatchingUp:
		return projection.StateCatchingUp, []projection.Reason{projection.ReasonSourceLag}
	case indexmodel.GenerationStateReady, indexmodel.GenerationStateServing:
		return projection.StateReady, nil
	case indexmodel.GenerationStateSuperseded:
		return projection.StateStale, nil
	case indexmodel.GenerationStateFailed:
		return projection.StateRebuildRequired, []projection.Reason{projection.ReasonRebuildRequired}
	default:
		return projection.StateDegraded, []projection.Reason{projection.ReasonInvalidRecord}
	}
}
