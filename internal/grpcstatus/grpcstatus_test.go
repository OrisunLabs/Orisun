package grpcstatus

import (
	"fmt"
	"testing"

	"github.com/OrisunLabs/Orisun/internal/statuscode"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestFromError(t *testing.T) {
	err := FromError(statuscode.New(statuscode.AlreadyExists, "position conflict"))
	if got := status.Code(err); got != codes.AlreadyExists {
		t.Fatalf("status.Code() = %v, want %v", got, codes.AlreadyExists)
	}
	if got := status.Convert(err).Message(); got != "position conflict" {
		t.Fatalf("status message = %q", got)
	}
}

func TestFromErrorCarriesReason(t *testing.T) {
	plain := status.Convert(FromError(statuscode.New(statuscode.FailedPrecondition, "plain")))
	if len(plain.Details()) != 0 {
		t.Fatalf("unexpected details: %v", plain.Details())
	}
	err := statuscode.WithReason(statuscode.FailedPrecondition, statuscode.ReasonRuleViolation, map[string]string{"rule": "once"}, "rejected")
	converted := status.Convert(FromError(fmt.Errorf("save: %w", err)))
	if converted.Code() != codes.FailedPrecondition || converted.Message() != "rejected" || len(converted.Details()) != 1 {
		t.Fatalf("status = %v", converted)
	}
	info, ok := converted.Details()[0].(*errdetails.ErrorInfo)
	if !ok || info.Reason != "RULE_VIOLATION" || info.Domain != ErrorDomain || info.Metadata["rule"] != "once" {
		t.Fatalf("details = %v", converted.Details())
	}
}
