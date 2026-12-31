package admin

import (
	"context"
	"testing"

	"github.com/OrisunLabs/Orisun/orisun/grpcapi"
)

func TestAdminServiceUsesEventCountDependency(t *testing.T) {
	t.Parallel()

	var countedBoundary string
	server := NewGRPCAdminServer(nil, "orisun_admin", GRPCAdminDependencies{
		GetEventCount: func(ctx context.Context, boundary string) (int, error) {
			countedBoundary = boundary
			return 42, nil
		},
	})

	events, err := server.GetEventCount(t.Context(), &grpcapi.GetEventCountRequest{
		Boundary: "orders",
	})
	if err != nil {
		t.Fatalf("GetEventCount returned an error: %v", err)
	}
	if events.Count != 42 {
		t.Fatalf("GetEventCount count = %d, want 42", events.Count)
	}
	if countedBoundary != "orders" {
		t.Fatalf("GetEventCount boundary = %q, want orders", countedBoundary)
	}
}
