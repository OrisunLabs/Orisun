package storagecontract

import (
	"context"
	"sync"
	"time"

	coreeventstore "github.com/OrisunLabs/Orisun/eventstore"
	"github.com/OrisunLabs/Orisun/indexing"
	"github.com/OrisunLabs/Orisun/logging"
	"github.com/OrisunLabs/Orisun/orisun"
)

// IndexBackend is what a backend needs to have indexes.
type IndexBackend struct {
	Saver    orisun.EventsSaver
	Reader   orisun.EventsRetriever
	Physical indexing.Physical
}

// StartControllers runs index controllers without NATS: leases are held in
// memory by each call, and subscriptions poll.
func (b IndexBackend) StartControllers(ctx context.Context) *indexing.Controllers {
	logger, err := logging.ZapLogger("error")
	if err != nil {
		panic(err)
	}
	return indexing.StartControllers(ctx, b.Saver, b.Reader, b.Physical, memoryLocks{}, b.follow, logger)
}

func (b IndexBackend) follow(ctx context.Context, request coreeventstore.SubscribeRequest, handle coreeventstore.EventHandler) error {
	query := &orisun.Query{}
	for _, criterion := range request.Query.Criteria {
		tags := make([]*orisun.Tag, len(criterion.Tags))
		for i, tag := range criterion.Tags {
			tags[i] = &orisun.Tag{Key: tag.Key, Value: tag.Value}
		}
		query.Criteria = append(query.Criteria, &orisun.Criterion{Tags: tags})
	}
	after := orisun.Position(*request.AfterPosition)
	for {
		from := orisun.Position{CommitPosition: max(after.CommitPosition, 0), PreparePosition: max(after.PreparePosition, 0)}
		batch, err := b.Reader.GetBatch(ctx, &orisun.GetEventsRequest{Boundary: request.Boundary, Query: query, FromPosition: &from, Count: 100})
		if err != nil {
			return err
		}
		for _, event := range batch {
			if event.PreparePosition <= after.PreparePosition {
				continue
			}
			after = orisun.Position{CommitPosition: event.CommitPosition, PreparePosition: event.PreparePosition}
			if err := handle(ctx, coreeventstore.ReadEvent{EventType: event.EventType, Data: event.Data, Position: coreeventstore.Position(after)}); err != nil {
				return err
			}
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(2 * time.Millisecond):
		}
	}
}

type memoryLocks struct{}

func (memoryLocks) AcquireLock(ctx context.Context, _ string) (orisun.LockLease, error) {
	ctx, cancel := context.WithCancel(ctx)
	return memoryLease{ctx, cancel}, nil
}

type memoryLease struct {
	ctx    context.Context
	cancel context.CancelFunc
}

func (l memoryLease) Context() context.Context    { return l.ctx }
func (l memoryLease) Check(context.Context) error { return l.ctx.Err() }
func (l memoryLease) Release()                    { l.cancel() }

// SynchronousIndexes is the index API for tests that have no controller
// running: each change starts one for as long as the call takes.
type SynchronousIndexes struct {
	*indexing.Manager
	backend IndexBackend
	mu      sync.Mutex
}

func NewSynchronousIndexes(backend IndexBackend) *SynchronousIndexes {
	return &SynchronousIndexes{Manager: indexing.NewManager(backend.Saver, backend.Reader, backend.Physical), backend: backend}
}

func (s *SynchronousIndexes) CreateBoundaryIndex(ctx context.Context, boundary, name string, fields []orisun.BoundaryIndexField, conditions []orisun.BoundaryIndexCondition, combinator string) error {
	defer s.control(boundary)()
	return s.Manager.CreateBoundaryIndex(ctx, boundary, name, fields, conditions, combinator)
}

func (s *SynchronousIndexes) DropBoundaryIndex(ctx context.Context, boundary, name string) error {
	defer s.control(boundary)()
	return s.Manager.DropBoundaryIndex(ctx, boundary, name)
}

func (s *SynchronousIndexes) control(boundary string) (stop func()) {
	s.mu.Lock()
	controllers := s.backend.StartControllers(context.Background())
	controllers.StartBoundary(boundary)
	s.mu.Unlock()
	return controllers.Stop
}
