// Package grpcstatus translates transport-neutral statuscode errors at the
// gRPC boundary. Embedded packages must not import this package.
package grpcstatus

import (
	"errors"

	"github.com/OrisunLabs/Orisun/internal/statuscode"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ErrorDomain qualifies the reasons in ErrorInfo details.
const ErrorDomain = "orisun"

func FromError(err error) error {
	if err == nil {
		return nil
	}
	code, message, ok := statuscode.FromError(err)
	if !ok {
		return err
	}
	result := status.New(grpcCode(code), message)
	var coded *statuscode.Error
	if errors.As(err, &coded) && coded.Reason() != "" {
		detailed, detailErr := result.WithDetails(&errdetails.ErrorInfo{
			Reason: coded.Reason(), Domain: ErrorDomain, Metadata: coded.Metadata(),
		})
		if detailErr == nil {
			result = detailed
		}
	}
	return result.Err()
}

func grpcCode(code statuscode.Code) codes.Code {
	switch code {
	case statuscode.Canceled:
		return codes.Canceled
	case statuscode.InvalidArgument:
		return codes.InvalidArgument
	case statuscode.DeadlineExceeded:
		return codes.DeadlineExceeded
	case statuscode.NotFound:
		return codes.NotFound
	case statuscode.AlreadyExists:
		return codes.AlreadyExists
	case statuscode.PermissionDenied:
		return codes.PermissionDenied
	case statuscode.Unauthenticated:
		return codes.Unauthenticated
	case statuscode.Unavailable:
		return codes.Unavailable
	case statuscode.Unimplemented:
		return codes.Unimplemented
	case statuscode.FailedPrecondition:
		return codes.FailedPrecondition
	case statuscode.Internal:
		return codes.Internal
	default:
		return codes.Unknown
	}
}
