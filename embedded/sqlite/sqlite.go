package sqlite

import (
	"context"
	"fmt"
	"time"

	boundarycatalog "github.com/OrisunLabs/Orisun/admin/slices/boundary_catalog"
	boundaryprovisioning "github.com/OrisunLabs/Orisun/admin/slices/boundary_provisioning"
	createboundary "github.com/OrisunLabs/Orisun/admin/slices/create_boundary"
	boundarymodel "github.com/OrisunLabs/Orisun/boundary"
	c "github.com/OrisunLabs/Orisun/config"
	"github.com/OrisunLabs/Orisun/indexing"
	"github.com/OrisunLabs/Orisun/internal/eventstoreadapter"
	l "github.com/OrisunLabs/Orisun/logging"
	natsruntime "github.com/OrisunLabs/Orisun/nats"
	"github.com/OrisunLabs/Orisun/orisun"
	"github.com/OrisunLabs/Orisun/rules"
	sqlitebackend "github.com/OrisunLabs/Orisun/sqlite"
	"github.com/OrisunLabs/Orisun/views"
	natsgo "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"golang.org/x/sync/errgroup"
)

type Store struct {
	notifications *orisun.BoundaryNotificationManager
	*orisun.OrisunServer

	indexManager     orisun.BoundaryIndexManager
	indexControllers *indexing.Controllers
	viewControllers  *views.Controllers
	previewer        *views.Previewer
	dryRunRule       rules.DryRunner
	storageClosed    <-chan struct{}
	adminBoundary    string
	boundaryEvents   *eventstoreadapter.Adapter
	cancel           context.CancelFunc
	boundaryWorkers  *errgroup.Group
	natsRuntime      *natsruntime.Runtime
}

type StartOption func(*startOptions)

type startOptions struct {
	natsOptions []natsruntime.Option
	now         func() time.Time
}

// WithClock makes now the source of every stored event's date, which rules read
// as __dateCreated. Positions still define the order of events. Saves call now
// concurrently. The default is the system time.
func WithClock(now func() time.Time) StartOption {
	return func(o *startOptions) { o.now = now }
}

func WithNATSURL(url string, opts ...natsgo.Option) StartOption {
	return func(o *startOptions) {
		o.natsOptions = append(o.natsOptions, natsruntime.WithURL(url, opts...))
	}
}

func WithNATSConnection(conn *natsgo.Conn, opts ...jetstream.JetStreamOpt) StartOption {
	return func(o *startOptions) {
		o.natsOptions = append(o.natsOptions, natsruntime.WithConnection(conn, opts...))
	}
}

func WithJetStream(js jetstream.JetStream) StartOption {
	return func(o *startOptions) {
		o.natsOptions = append(o.natsOptions, natsruntime.WithJetStream(js))
	}
}

func Start(ctx context.Context, config c.AppConfig, logger l.Logger, opts ...StartOption) (_ *Store, err error) {
	config.Backend.Type = "sqlite"
	if config.Nats.Cluster.Enabled {
		return nil, fmt.Errorf("embedded sqlite does not support NATS clustering")
	}
	if !config.Sqlite.InMemory && config.Sqlite.Dir == "" {
		return nil, fmt.Errorf("embedded sqlite requires ORISUN_SQLITE_DIR")
	}

	runCtx, cancel := context.WithCancel(ctx)
	startOpts := startOptions{}
	for _, apply := range opts {
		apply(&startOpts)
	}

	natsRuntime, err := natsruntime.Start(runCtx, config.Nats, logger, startOpts.natsOptions...)
	if err != nil {
		cancel()
		return nil, err
	}
	js := natsRuntime.JetStream
	runtime, err := sqlitebackend.InitializeSqliteDatabaseRuntime(
		runCtx,
		config.Sqlite,
		config.Admin,
		js,
		logger,
		sqlitebackend.WithClock(startOpts.now),
	)
	if err != nil {
		cancel()
		natsRuntime.Close()
		return nil, err
	}

	// Every failure below cancels runCtx. Wait for the files to close, so that
	// the caller can start again on the same directory.
	defer func() {
		if err != nil {
			<-runtime.Closed
		}
	}()

	store, err := orisun.NewOrisunServer(runCtx, runtime.SaveEvents, runtime.GetEvents, runtime.LockProvider, js, logger)
	if err != nil {
		cancel()
		natsRuntime.Close()
		return nil, err
	}
	if err := store.ConfigureSubscriptions(config.SubscriptionIdleThreshold); err != nil {
		cancel()
		natsRuntime.Close()
		return nil, err
	}
	if err := store.EnsureBoundary(runCtx, config.Admin.Boundary); err != nil {
		cancel()
		natsRuntime.Close()
		return nil, err
	}
	if err := store.EnableBoundaryActivationGate(config.Admin.Boundary); err != nil {
		cancel()
		natsRuntime.Close()
		return nil, err
	}
	boundaryEvents := eventstoreadapter.New(runtime.SaveEvents, runtime.GetEvents, store.SubscribeToEvents)

	notificationManager := orisun.StartNotificationRelays(
		runCtx, js.Conn(), runtime.SignalProvider, logger,
	)
	if err := notificationManager.StartBoundary(config.Admin.Boundary); err != nil {
		cancel()
		notificationManager.Stop()
		natsRuntime.Close()
		return nil, err
	}
	indexControllers := indexing.StartControllers(runCtx, runtime.SaveEvents, runtime.GetEvents, runtime.Indexes, runtime.LockProvider, store.SubscribeToEvents, logger)
	indexControllers.StartBoundary(config.Admin.Boundary)
	viewControllers := views.StartControllers(runCtx, runtime.Views, runtime.SaveEvents, runtime.GetEvents, runtime.LockProvider, store.SubscribeToEvents, store.RequireBoundaryActive, logger)
	viewControllers.StartBoundary(config.Admin.Boundary)
	store.SetViewReader(views.NewReader(runtime.Views, runtime.GetEvents).Query)
	provisionBoundary := func(provisionCtx context.Context, definition boundarymodel.Definition) error {
		return runtime.ProvisionBoundary(provisionCtx, definition)
	}
	installBoundary := func(installCtx context.Context, definition boundarymodel.Definition) error {
		if err := runtime.InstallBoundary(installCtx, definition); err != nil {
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
		func(activateCtx context.Context, boundary string) error {
			if err := store.ActivateBoundary(activateCtx, boundary); err != nil {
				return err
			}
			indexControllers.StartBoundary(boundary)
			viewControllers.StartBoundary(boundary)
			return nil
		},
	)
	createdAdmin, err := createboundary.EnsureBootstrapBoundary(
		runCtx,
		sqlitebackend.AdminBoundaryDefinition(config.Admin),
		config.Admin.Boundary,
		boundaryEvents,
		boundaryEvents,
	)
	if err != nil {
		cancel()
		indexControllers.Stop()
		viewControllers.Stop()
		notificationManager.Stop()
		natsRuntime.Close()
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
		cancel()
		indexControllers.Stop()
		viewControllers.Stop()
		notificationManager.Stop()
		natsRuntime.Close()
		return nil, fmt.Errorf("replay boundary catalog into embedded SQLite runtime: %w", err)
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

	return &Store{
		OrisunServer:     store,
		indexManager:     indexing.NewManager(runtime.SaveEvents, runtime.GetEvents, runtime.Indexes),
		indexControllers: indexControllers,
		viewControllers:  viewControllers,
		previewer:        views.NewPreviewer(runtime.Views, runtime.GetEvents, store.RequireBoundaryActive),
		dryRunRule:       runtime.DryRunRule,
		storageClosed:    runtime.Closed,
		adminBoundary:    config.Admin.Boundary,
		boundaryEvents:   boundaryEvents,
		cancel:           cancel,
		notifications:    notificationManager,
		boundaryWorkers:  boundaryWorkers,
		natsRuntime:      natsRuntime,
	}, nil
}

func (s *Store) CreateBoundary(ctx context.Context, definition boundarymodel.Definition) (boundarymodel.Boundary, error) {
	result, err := createboundary.CreateBoundaryCommandHandler(
		ctx,
		createboundary.CreateBoundaryCommand{
			Name: definition.Name, Description: definition.Description, Placement: definition.Placement,

			Metadata: createboundary.CommandMetadata{"source": "embedded_sqlite", "operation": "create_boundary"},
		},
		s.adminBoundary,
		s.boundaryEvents,
		s.boundaryEvents,
	)
	return result.Boundary, err
}

func (s *Store) ListBoundaries(ctx context.Context) ([]boundarymodel.Boundary, error) {
	return boundarycatalog.ListBoundariesQueryHandler(
		ctx, boundarycatalog.ListBoundariesQuery{}, s.adminBoundary, s.boundaryEvents,
	)
}

func (s *Store) GetBoundary(ctx context.Context, name string) (boundarymodel.Boundary, error) {
	return boundarycatalog.GetBoundaryQueryHandler(
		ctx, boundarycatalog.GetBoundaryQuery{Name: name}, s.adminBoundary, s.boundaryEvents,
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

// DryRunRule reports how a proposed rule would have judged the boundary's
// history, and which indexes it needs. definition is the JSON payload of a
// $RuleDefined event; saving that event is what enables the rule. All
// violations are counted, and the earliest limit of them are returned.
func (s *Store) DryRunRule(ctx context.Context, boundary, definition string, limit int) (rules.DryRunResult, error) {
	if err := s.RequireBoundaryActive(boundary); err != nil {
		return rules.DryRunResult{}, err
	}
	return s.dryRunRule(ctx, boundary, definition, limit)
}

// PreviewView builds a proposed view from the whole log without saving it, and
// shows its first rows. definition is the JSON payload of a $ViewDefined event.
func (s *Store) PreviewView(ctx context.Context, boundary, definition string, limit int) (views.ViewPreview, error) {
	if err := s.RequireBoundaryActive(boundary); err != nil {
		return views.ViewPreview{}, err
	}
	return s.previewer.View(ctx, boundary, definition, limit)
}

// PreviewReaction shows the first requests that a proposed reaction would save
// now, and how many there are. It saves none. definition is the JSON payload of
// a $ReactionDefined event, whose view must be defined.
func (s *Store) PreviewReaction(ctx context.Context, boundary, definition string, limit int) (views.ReactionPreview, error) {
	if err := s.RequireBoundaryActive(boundary); err != nil {
		return views.ReactionPreview{}, err
	}
	return s.previewer.Reaction(ctx, boundary, definition, limit)
}

func (s *Store) NATSConnection() *natsgo.Conn {
	if s == nil || s.natsRuntime == nil {
		return nil
	}
	return s.natsRuntime.Conn
}

func (s *Store) JetStream() jetstream.JetStream {
	if s == nil || s.natsRuntime == nil {
		return nil
	}
	return s.natsRuntime.JetStream
}

// Close stops the store and returns once its files are closed, after which
// another store may open the same directory.
func (s *Store) Close() {
	if s == nil {
		return
	}
	if s.cancel != nil {
		s.cancel()
		if s.indexControllers != nil {
			s.indexControllers.Stop()
		}
		if s.viewControllers != nil {
			s.viewControllers.Stop()
		}
		if s.notifications != nil {
			s.notifications.Stop()
		}
	}
	if s.boundaryWorkers != nil {
		_ = s.boundaryWorkers.Wait()
	}
	if s.natsRuntime != nil {
		s.natsRuntime.Close()
	}
	if s.storageClosed != nil {
		<-s.storageClosed
	}
}
