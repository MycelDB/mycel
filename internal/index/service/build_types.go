package service

import (
	"context"

	graphstorage "github.com/myceldb/mycel/internal/graph/storage"
	indexmodel "github.com/myceldb/mycel/internal/index/model"
	"github.com/myceldb/mycel/internal/projection"
)

type BuildScopeLister interface {
	ListIndexBuildScopes(context.Context) ([]Scope, error)
}

type BuildSource interface {
	IndexBuildCurrentRevision(context.Context, string, string) (uint64, error)
	CaptureIndexMembership(context.Context, indexmodel.Version, uint64) (map[string][]string, uint64, error)
	CaptureIndexVectors(context.Context, indexmodel.Version, []string, uint64) (map[string][]byte, uint64, error)
	CommittedIndexChangesAfter(context.Context, string, string, uint64) ([]graphstorage.CommittedChangeBatch, uint64, error)
}

type ProjectionControl interface {
	LocalIndexProjectionFence(context.Context, string) (nodeID uint64, fencingEpoch uint64, err error)
	IndexProjectionSnapshot(context.Context, string) (projection.Snapshot, error)
	PublishIndexProjectionRecord(context.Context, string, projection.Record, string) error
}
