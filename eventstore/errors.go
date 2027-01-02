package eventstore

import "github.com/OrisunLabs/Orisun/internal/statuscode"

// ErrorCode classifies an error returned by an Orisun operation.
type ErrorCode = statuscode.Code

const (
	CodeOK                 = statuscode.OK
	CodeUnknown            = statuscode.Unknown
	CodeCanceled           = statuscode.Canceled
	CodeInvalidArgument    = statuscode.InvalidArgument
	CodeDeadlineExceeded   = statuscode.DeadlineExceeded
	CodeNotFound           = statuscode.NotFound
	CodeAlreadyExists      = statuscode.AlreadyExists
	CodeUnavailable        = statuscode.Unavailable
	CodeUnimplemented      = statuscode.Unimplemented
	CodeFailedPrecondition = statuscode.FailedPrecondition
	CodeInternal           = statuscode.Internal
)

// CodeOf returns the code of err, looking through wrapped errors. It is CodeOK
// for nil and CodeUnknown for an error that did not come from Orisun. A save
// whose consistency context is stale has CodeAlreadyExists.
func CodeOf(err error) ErrorCode {
	return statuscode.CodeOf(err)
}
