// Package statuscode defines transport-neutral error codes shared by storage
// backends and embedded clients. The server-only adapter maps these errors to
// gRPC statuses without making gRPC a dependency of embedded binaries.
package statuscode

import (
	"context"
	"errors"
	"fmt"
)

type Code uint8

const (
	OK Code = iota
	Unknown
	Canceled
	InvalidArgument
	DeadlineExceeded
	NotFound
	AlreadyExists
	PermissionDenied
	Unauthenticated
	Unavailable
	Unimplemented
	FailedPrecondition
	Internal
)

func CodeOf(err error) Code {
	if err == nil {
		return OK
	}
	code, _, ok := FromError(err)
	if !ok {
		return Unknown
	}
	return code
}

// Reasons identify errors that share a code but need different handling. They
// are part of the public API: gRPC clients receive them as ErrorInfo details.
const (
	// ReasonRuleViolation means a rule does not allow the event in the current
	// state. Retrying the same request does not help.
	ReasonRuleViolation = "RULE_VIOLATION"
	// ReasonRuleMissing means the caller asked for a rule to judge the event,
	// and none did. The boundary lacks the rule, or the rule's "when" left the
	// event out.
	ReasonRuleMissing = "RULE_MISSING"
	// ReasonTypeViolation means an event does not have the form that its type
	// defines. The event must change before it can be saved.
	ReasonTypeViolation = "TYPE_VIOLATION"
	// ReasonBoundaryNotActive means this node does not serve the boundary, or
	// not yet. After the catalog reports it active, retrying succeeds.
	ReasonBoundaryNotActive = "BOUNDARY_NOT_ACTIVE"
)

type Error struct {
	code     Code
	message  string
	reason   string
	metadata map[string]string
}

// WithReason returns an error that callers can identify without parsing its
// message. Metadata must not be modified afterwards.
func WithReason(code Code, reason string, metadata map[string]string, message string) error {
	return &Error{code: code, message: message, reason: reason, metadata: metadata}
}

// Reason is empty unless the error was created by WithReason.
func (e *Error) Reason() string { return e.reason }

// Metadata describes the reason. Callers must not modify it.
func (e *Error) Metadata() map[string]string { return e.metadata }

func New(code Code, message string) error {
	return &Error{code: code, message: message}
}

func Errorf(code Code, format string, args ...any) error {
	return New(code, fmt.Sprintf(format, args...))
}

func (e *Error) Error() string {
	return e.message
}

func (e *Error) Code() Code {
	return e.code
}

func FromContextError(err error) error {
	switch {
	case errors.Is(err, context.Canceled):
		return New(Canceled, context.Canceled.Error())
	case errors.Is(err, context.DeadlineExceeded):
		return New(DeadlineExceeded, context.DeadlineExceeded.Error())
	default:
		return New(Unknown, err.Error())
	}
}

func FromError(err error) (Code, string, bool) {
	var coded *Error
	if !errors.As(err, &coded) {
		return Unknown, err.Error(), false
	}
	return coded.code, coded.message, true
}
