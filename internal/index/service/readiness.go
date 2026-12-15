package service

import (
	"context"
	"errors"
	"strconv"

	indexmodel "github.com/myceldb/mycel/internal/index/model"
	maintenancescheduler "github.com/myceldb/mycel/internal/maintenance/scheduler"
	"github.com/myceldb/mycel/internal/projection"
)

type LexicalActivationReadiness interface {
	ReadyForLexicalActivation(context.Context, Scope, indexmodel.Version) (bool, error)
}

type ProjectionActivationReadiness struct {
	source    BuildSource
	control   ProjectionControl
	scheduler *maintenancescheduler.Scheduler
	lexical   LexicalActivationReadiness
}

func NewProjectionActivationReadiness(source BuildSource, control ProjectionControl, schedulers ...*maintenancescheduler.Scheduler) *ProjectionActivationReadiness {
	readiness := &ProjectionActivationReadiness{source: source, control: control}
	if len(schedulers) > 0 {
		readiness.scheduler = schedulers[0]
	}
	return readiness
}

func (r *ProjectionActivationReadiness) SetScheduler(scheduler *maintenancescheduler.Scheduler) {
	if r != nil {
		r.scheduler = scheduler
	}
}

func (r *ProjectionActivationReadiness) SetLexicalReadiness(readiness LexicalActivationReadiness) {
	if r != nil {
		r.lexical = readiness
	}
}

func (r *ProjectionActivationReadiness) ReadyForActivation(ctx context.Context, scope Scope, version indexmodel.Version) (bool, error) {
	if r == nil || r.source == nil || r.control == nil || r.scheduler == nil {
		return false, errors.New("index activation readiness dependencies are unavailable")
	}
	if scope.SpaceID != version.SpaceID || scope.DomainID != version.DomainID {
		return false, errors.New("index activation readiness scope does not match the version")
	}
	if version.Kind == indexmodel.KindLexical {
		if r.lexical == nil {
			return false, nil
		}
		return r.lexical.ReadyForLexicalActivation(ctx, scope, version)
	}
	permit, err := r.scheduler.Acquire(ctx, maintenancescheduler.Request{Class: maintenancescheduler.WorkIndexValidation, SpaceID: version.SpaceID, DomainID: version.DomainID, CPUUnits: 1, MemoryBytes: 1 << 20, IOBytes: 1 << 20})
	if err != nil {
		return false, err
	}
	defer permit.Release()
	revision, err := r.source.IndexBuildCurrentRevision(ctx, version.SpaceID, version.DomainID)
	if err != nil {
		return false, err
	}
	partitions, served, err := r.source.CaptureIndexMembership(ctx, version, revision)
	if err != nil {
		return false, err
	}
	if served != revision {
		return false, errors.New("index activation readiness observed a different domain revision")
	}
	if len(partitions) == 0 {
		return true, nil
	}
	nodeID, fencingEpoch, err := r.control.LocalIndexProjectionFence(ctx, version.SpaceID)
	if err != nil {
		return false, err
	}
	snapshot, err := r.control.IndexProjectionSnapshot(ctx, version.SpaceID)
	if err != nil {
		return false, err
	}
	localNodeID := strconv.FormatUint(nodeID, 10)
	definitions := map[projection.ProjectionID]projection.Definition{}
	for _, definition := range snapshot.Definitions {
		definitions[definition.ID] = definition
	}
	checkpoints := map[projection.ProjectionID]projection.Checkpoint{}
	for _, checkpoint := range snapshot.Checkpoints {
		checkpoints[checkpoint.ProjectionID] = checkpoint
	}
	for partitionKey, ids := range partitions {
		if len(ids) == 0 {
			continue
		}
		definition, err := ProjectionDefinition(version, partitionKey, 1)
		if err != nil {
			return false, err
		}
		observedDefinition, ok := definitions[definition.ID]
		if !ok || observedDefinition.ConfigurationHash != definition.ConfigurationHash || observedDefinition.MaterializerVersion != definition.MaterializerVersion || observedDefinition.ConfigurationEpoch == 0 {
			return false, nil
		}
		checkpoint, ok := checkpoints[definition.ID]
		if !ok || checkpoint.State != projection.StateReady || checkpoint.Published.Revision < revision || checkpoint.ConfigurationEpoch != observedDefinition.ConfigurationEpoch || checkpoint.ConfigurationHash != definition.ConfigurationHash || checkpoint.MaterializerVersion != definition.MaterializerVersion || checkpoint.FencingEpoch != fencingEpoch || checkpoint.ArtifactGeneration == "" {
			return false, nil
		}
		readyReplica := false
		for _, replica := range snapshot.Replicas {
			if replica.ProjectionID != definition.ID || replica.NodeID != localNodeID || replica.State != projection.StateReady {
				continue
			}
			if replica.Published.Revision < revision || replica.Required.Revision < revision || replica.ConfigurationEpoch != observedDefinition.ConfigurationEpoch || replica.MaterializerVersion != definition.MaterializerVersion || replica.ArtifactGeneration != checkpoint.ArtifactGeneration || replica.FencingEpoch != checkpoint.FencingEpoch {
				continue
			}
			readyReplica = true
			break
		}
		if !readyReplica {
			return false, nil
		}
	}
	return true, nil
}
