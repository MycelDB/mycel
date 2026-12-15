package service

import (
	"errors"
	"strconv"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func reasonError(code codes.Code, reason, message, retry string, metadata map[string]string) error {
	if metadata == nil {
		metadata = map[string]string{}
	}
	if retry != "" {
		metadata["retry_disposition"] = retry
	}
	st := status.New(code, message)
	withDetails, err := st.WithDetails(&errdetails.ErrorInfo{Reason: reason, Domain: "myceldb.io", Metadata: metadata})
	if err != nil {
		return st.Err()
	}
	return withDetails.Err()
}

func limitError(reason, message string, limit, actual uint64) error {
	return reasonError(codes.ResourceExhausted, reason, message, "AFTER_STATE_CHANGE", map[string]string{
		"limit":  strconv.FormatUint(limit, 10),
		"actual": strconv.FormatUint(actual, 10),
	})
}

func invalidPreconditionError() error {
	return status.Error(codes.Aborted, "embedding set revision precondition changed")
}

func invalidTokenError(message string) error {
	return status.Error(codes.InvalidArgument, message)
}

func mapLifecycleCommitError(err error) error {
	if err == nil {
		return nil
	}
	if status.Code(err) != codes.Unknown {
		if status.Code(err) == codes.FailedPrecondition && errors.Is(err, ErrInvalidPrecondition) {
			return invalidPreconditionError()
		}
		return err
	}
	return err
}
