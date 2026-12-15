package admin

import (
	"strings"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func parseSemanticUUID[T ~[16]byte](raw string, name string) (T, error) {
	id, err := uuid.Parse(strings.TrimSpace(raw))
	if err != nil || id == uuid.Nil {
		var zero T
		return zero, status.Errorf(codes.InvalidArgument, "%s must be a UUID", name)
	}
	return T(id), nil
}

func optionalSemanticUUID[T ~[16]byte](raw string, name string) (T, error) {
	if strings.TrimSpace(raw) == "" {
		var zero T
		return zero, nil
	}
	return parseSemanticUUID[T](raw, name)
}

func timestampOrNil(value time.Time) *timestamppb.Timestamp {
	if value.IsZero() {
		return nil
	}
	return timestamppb.New(value.UTC())
}
