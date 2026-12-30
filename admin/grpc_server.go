package admin

import (
	"context"

	boundarycatalog "github.com/OrisunLabs/Orisun/admin/slices/boundary_catalog"
	createboundary "github.com/OrisunLabs/Orisun/admin/slices/create_boundary"
	boundarymodel "github.com/OrisunLabs/Orisun/boundary"
	coreeventstore "github.com/OrisunLabs/Orisun/eventstore"
	"github.com/OrisunLabs/Orisun/internal/eventstoreadapter"
	"github.com/OrisunLabs/Orisun/internal/grpcstatus"
	l "github.com/OrisunLabs/Orisun/logging"
	"github.com/OrisunLabs/Orisun/orisun"
	"github.com/OrisunLabs/Orisun/orisun/grpcapi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// AdminServiceServer implements the Admin gRPC service
type AdminServiceServer struct {
	grpcapi.UnimplementedAdminServer
	logger         l.Logger
	boundary       string
	getEventCount  GetEventCountFunc
	boundaryEvents *eventstoreadapter.Adapter
}

var _ grpcapi.AdminServer = (*AdminServiceServer)(nil)

type GetEventCountFunc func(ctx context.Context, boundary string) (int, error)

type GRPCAdminDependencies struct {
	GetEventCount  GetEventCountFunc
	BoundarySaver  orisun.EventsSaver
	BoundaryReader orisun.EventsRetriever
}

// NewGRPCAdminServer creates a new AdminServiceServer
func NewGRPCAdminServer(
	logger l.Logger,
	boundary string,
	dependencies GRPCAdminDependencies,
) *AdminServiceServer {
	return &AdminServiceServer{
		logger:         logger,
		boundary:       boundary,
		getEventCount:  dependencies.GetEventCount,
		boundaryEvents: eventstoreadapter.New(dependencies.BoundarySaver, dependencies.BoundaryReader, nil),
	}
}

// CreateBoundary emits the definition event. Physical provisioning is handled
// asynchronously by the boundary_provisioning slice subscriber.
func (s *AdminServiceServer) CreateBoundary(ctx context.Context, req *grpcapi.CreateBoundaryRequest) (*grpcapi.CreateBoundaryResponse, error) {
	if req == nil || req.Placement == nil {
		return nil, status.Error(codes.InvalidArgument, "boundary placement is required")
	}
	result, err := createboundary.CreateBoundaryCommandHandler(
		ctx,
		createboundary.CreateBoundaryCommand{
			Name:        req.Name,
			Description: req.Description,
			Placement: boundarymodel.Placement{
				Backend:   req.Placement.Backend,
				Namespace: req.Placement.Namespace,
			},

			Metadata: createboundary.CommandMetadata{"source": "grpc", "operation": "create_boundary"},
		},
		s.boundary,
		s.boundaryEvents,
		s.boundaryEvents,
	)
	if err != nil {
		return nil, grpcstatus.FromError(err)
	}
	return &grpcapi.CreateBoundaryResponse{Boundary: boundaryInfo(result.Boundary)}, nil
}

func (s *AdminServiceServer) ListBoundaries(ctx context.Context, _ *grpcapi.ListBoundariesRequest) (*grpcapi.ListBoundariesResponse, error) {
	boundaries, err := boundarycatalog.ListBoundariesQueryHandler(
		ctx,
		boundarycatalog.ListBoundariesQuery{},
		s.boundary,
		s.boundaryEvents,
	)
	if err != nil {
		return nil, grpcstatus.FromError(err)
	}
	response := &grpcapi.ListBoundariesResponse{Boundaries: make([]*grpcapi.BoundaryInfo, len(boundaries))}
	for i, boundary := range boundaries {
		response.Boundaries[i] = boundaryInfo(boundary)
	}
	return response, nil
}

func (s *AdminServiceServer) GetBoundary(ctx context.Context, req *grpcapi.GetBoundaryRequest) (*grpcapi.GetBoundaryResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "boundary name is required")
	}
	boundary, err := boundarycatalog.GetBoundaryQueryHandler(
		ctx,
		boundarycatalog.GetBoundaryQuery{Name: req.Name},
		s.boundary,
		s.boundaryEvents,
	)
	if err != nil {
		return nil, grpcstatus.FromError(err)
	}
	return &grpcapi.GetBoundaryResponse{Boundary: boundaryInfo(boundary)}, nil
}

// GetEventCount returns the number of events in a boundary
func (s *AdminServiceServer) GetEventCount(ctx context.Context, req *grpcapi.GetEventCountRequest) (*grpcapi.GetEventCountResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request is required")
	}
	if req.Boundary == "" {
		return nil, status.Errorf(codes.InvalidArgument, "boundary is required")
	}
	if s.getEventCount == nil {
		return nil, status.Error(codes.Internal, "event count store is not configured")
	}
	count, err := s.getEventCount(ctx, req.Boundary)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "failed to count events: %v", err)
	}
	return &grpcapi.GetEventCountResponse{Count: int64(count)}, nil
}

func boundaryInfo(boundary boundarymodel.Boundary) *grpcapi.BoundaryInfo {
	status := grpcapi.BoundaryLifecycleStatus_BOUNDARY_LIFECYCLE_STATUS_UNSPECIFIED
	switch boundary.Status {
	case boundarymodel.StatusProvisioning:
		status = grpcapi.BoundaryLifecycleStatus_BOUNDARY_LIFECYCLE_STATUS_PROVISIONING
	case boundarymodel.StatusActive:
		status = grpcapi.BoundaryLifecycleStatus_BOUNDARY_LIFECYCLE_STATUS_ACTIVE
	case boundarymodel.StatusFailed:
		status = grpcapi.BoundaryLifecycleStatus_BOUNDARY_LIFECYCLE_STATUS_FAILED
	}
	return &grpcapi.BoundaryInfo{
		Name:        boundary.Name,
		Description: boundary.Description,
		Placement: &grpcapi.BoundaryPlacementInput{
			Backend:   boundary.Placement.Backend,
			Namespace: boundary.Placement.Namespace,
		},
		Status: status,

		LastError:          boundary.LastError,
		DefinitionPosition: grpcPosition(boundary.DefinitionPosition),
		StatusPosition:     grpcPosition(boundary.StatusPosition),
	}
}

func grpcPosition(position *coreeventstore.Position) *grpcapi.Position {
	if position == nil {
		return nil
	}
	return &grpcapi.Position{
		CommitPosition:  position.CommitPosition,
		PreparePosition: position.PreparePosition,
	}
}
