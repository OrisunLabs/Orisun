// Package embedding runs an Orisun store inside a host process. The packages
// under embedded choose its storage backend and coordination.
package embedding

import (
	"context"
	"fmt"

	boundarycatalog "github.com/OrisunLabs/Orisun/admin/slices/boundary_catalog"
	boundaryprovisioning "github.com/OrisunLabs/Orisun/admin/slices/boundary_provisioning"
	createboundary "github.com/OrisunLabs/Orisun/admin/slices/create_boundary"
	boundarymodel "github.com/OrisunLabs/Orisun/boundary"
	c "github.com/OrisunLabs/Orisun/config"
	"github.com/OrisunLabs/Orisun/internal/eventstoreadapter"
	l "github.com/OrisunLabs/Orisun/logging"
	"github.com/OrisunLabs/Orisun/orisun"
	"golang.org/x/sync/errgroup"
)

// Coordination is a running coordinator that the store closes.
type Coordination interface {
	orisun.Coordinator
	Close()
}

// Backend is a running storage backend. It stops when its context ends.
type Backend struct {
	SaveEvents        orisun.EventsSaver
	GetEvents         orisun.EventsRetriever
	Indexes           orisun.BoundaryIndexManager
	SignalProvider    func(string) orisun.EventSignal
	ProvisionBoundary func(context.Context, boundarymodel.Definition) error
	InstallBoundary   func(context.Context, boundarymodel.Definition) error
	AdminBoundary     boundarymodel.Definition
	// Source labels the boundary commands that this store issues.
	Source string
	// Claim is nil when no other process can use the storage.
	Claim orisun.StorageClaim
}

type Store struct {
	notifications *orisun.BoundaryNotificationManager
	*orisun.OrisunServer

	indexManager    orisun.BoundaryIndexManager
	adminBoundary   string
	source          string
	boundaryEvents  *eventstoreadapter.Adapter
	cancel          context.CancelFunc
	boundaryWorkers *errgroup.Group
	coordination    Coordination
	claim           orisun.StorageClaim
}

func Start(
	ctx context.Context,
	config c.AppConfig,
	logger l.Logger,
	startCoordination func(context.Context) (Coordination, error),
	startBackend func(context.Context) (Backend, error),
) (*Store, error) {
	runCtx, cancel := context.WithCancel(ctx)
	started := false
	cleanup := func() { cancel() }
	defer func() {
		if !started {
			cleanup()
		}
	}()

	coordination, err := startCoordination(runCtx)
	if err != nil {
		return nil, err
	}
	cleanup = func() { cancel(); coordination.Close() }
	backend, err := startBackend(runCtx)
	if err != nil {
		return nil, err
	}
	stopCoordination := func() {
		coordination.Close()
		if backend.Claim != nil {
			backend.Claim.Close()
		}
	}
	cleanup = func() { cancel(); stopCoordination() }
	coordinator := orisun.RequireClaim(coordination, backend.Claim)
	store, err := orisun.NewOrisunServer(backend.SaveEvents, backend.GetEvents, coordinator, logger)
	if err != nil {
		return nil, err
	}
	if err := store.EnsureBoundary(runCtx, config.Admin.Boundary); err != nil {
		return nil, err
	}
	if err := store.EnableBoundaryActivationGate(config.Admin.Boundary); err != nil {
		return nil, err
	}
	boundaryEvents := eventstoreadapter.New(backend.SaveEvents, backend.GetEvents, store.SubscribeToEvents)

	notificationManager := orisun.StartNotificationRelays(runCtx, coordinator, backend.SignalProvider, logger)
	cleanup = func() { cancel(); notificationManager.Stop(); stopCoordination() }
	if err := notificationManager.StartBoundary(config.Admin.Boundary); err != nil {
		return nil, err
	}
	provisionBoundary := func(provisionCtx context.Context, definition boundarymodel.Definition) error {
		return backend.ProvisionBoundary(provisionCtx, definition)
	}
	installBoundary := func(installCtx context.Context, definition boundarymodel.Definition) error {
		if err := backend.InstallBoundary(installCtx, definition); err != nil {
			return err
		}
		return notificationManager.StartBoundary(definition.Name)
	}
	provisioningHandler := boundaryprovisioning.NewBoundaryProvisioningEventHandler(
		config.Admin.Boundary,
		boundaryEvents,
		boundaryEvents,
		provisionBoundary,
		store.EnsureBoundary,
	)
	runtimeHandler := boundaryprovisioning.NewBoundaryRuntimeEventHandler(
		config.Admin.Boundary,
		boundaryEvents,
		installBoundary,
		store.ActivateBoundary,
	)
	createdAdmin, err := createboundary.EnsureBootstrapBoundary(
		runCtx,
		backend.AdminBoundary,
		config.Admin.Boundary,
		boundaryEvents,
		boundaryEvents,
	)
	if err != nil {
		return nil, fmt.Errorf("bootstrap admin boundary catalog: %w", err)
	}
	logger.Infof("Admin boundary catalog bootstrap completed: created=%t", createdAdmin)
	provisioningSubscriber := boundaryprovisioning.NewBoundaryProvisioningSubscriber(
		config.Admin.Boundary,
		boundaryEvents,
		boundaryEvents.Subscribe,
		provisioningHandler.Handle,
		logger,
	)
	runtimeSubscriber := boundaryprovisioning.NewBoundaryRuntimeSubscriber(
		config.Admin.Boundary,
		boundaryEvents,
		boundaryEvents.Subscribe,
		runtimeHandler.Handle,
		logger,
	)
	if err := runtimeSubscriber.Replay(runCtx); err != nil {
		return nil, fmt.Errorf("replay boundary catalog into embedded runtime: %w", err)
	}
	boundaryWorkers, boundaryCtx := errgroup.WithContext(runCtx)
	boundaryWorkers.Go(func() error {
		runtimeSubscriber.Run(boundaryCtx)
		return nil
	})
	boundaryWorkers.Go(func() error {
		provisioningSubscriber.RunExclusive(boundaryCtx)
		return nil
	})

	started = true
	return &Store{
		OrisunServer:    store,
		indexManager:    backend.Indexes,
		adminBoundary:   config.Admin.Boundary,
		boundaryEvents:  boundaryEvents,
		cancel:          cancel,
		source:          backend.Source,
		notifications:   notificationManager,
		boundaryWorkers: boundaryWorkers,
		coordination:    coordination,
		claim:           backend.Claim,
	}, nil
}

// CreateBoundary emits a boundary definition event. The store's provisioning
// subscriber creates the physical boundary and activates it asynchronously.
func (s *Store) CreateBoundary(ctx context.Context, definition boundarymodel.Definition) (boundarymodel.Boundary, error) {
	result, err := createboundary.CreateBoundaryCommandHandler(
		ctx,
		createboundary.CreateBoundaryCommand{
			Name:        definition.Name,
			Description: definition.Description,
			Placement:   definition.Placement,

			Metadata: createboundary.CommandMetadata{"source": s.source, "operation": "create_boundary"},
		},
		s.adminBoundary,
		s.boundaryEvents,
		s.boundaryEvents,
	)
	return result.Boundary, err
}

func (s *Store) ListBoundaries(ctx context.Context) ([]boundarymodel.Boundary, error) {
	return boundarycatalog.ListBoundariesQueryHandler(
		ctx,
		boundarycatalog.ListBoundariesQuery{},
		s.adminBoundary,
		s.boundaryEvents,
	)
}

func (s *Store) GetBoundary(ctx context.Context, name string) (boundarymodel.Boundary, error) {
	return boundarycatalog.GetBoundaryQueryHandler(
		ctx,
		boundarycatalog.GetBoundaryQuery{Name: name},
		s.adminBoundary,
		s.boundaryEvents,
	)
}

func (s *Store) CreateBoundaryIndex(ctx context.Context, boundary, name string, fields []orisun.BoundaryIndexField, conditions []orisun.BoundaryIndexCondition, combinator string) error {
	if err := s.RequireBoundaryActive(boundary); err != nil {
		return err
	}
	return s.indexManager.CreateBoundaryIndex(ctx, boundary, name, fields, conditions, combinator)
}

func (s *Store) DropBoundaryIndex(ctx context.Context, boundary, name string) error {
	if err := s.RequireBoundaryActive(boundary); err != nil {
		return err
	}
	return s.indexManager.DropBoundaryIndex(ctx, boundary, name)
}

func (s *Store) ListBoundaryIndexes(ctx context.Context, boundary string) ([]orisun.BoundaryIndex, error) {
	if err := s.RequireBoundaryActive(boundary); err != nil {
		return nil, err
	}
	return s.indexManager.ListBoundaryIndexes(ctx, boundary)
}

func (s *Store) GetBoundaryIndex(ctx context.Context, boundary, name string) (*orisun.BoundaryIndex, error) {
	if err := s.RequireBoundaryActive(boundary); err != nil {
		return nil, err
	}
	return s.indexManager.GetBoundaryIndex(ctx, boundary, name)
}

// Close stops the store. It returns once no handler is running for the store's
// own workers and other processes may claim its storage.
func (s *Store) Close() {
	if s == nil {
		return
	}
	if s.cancel != nil {
		s.cancel()
		if s.notifications != nil {
			s.notifications.Stop()
		}
	}
	if s.boundaryWorkers != nil {
		_ = s.boundaryWorkers.Wait()
	}
	if s.coordination != nil {
		s.coordination.Close()
	}
	if s.claim != nil {
		s.claim.Close()
	}
}
