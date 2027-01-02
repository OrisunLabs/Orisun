package library

import (
	"context"
	"path/filepath"
	"sync"
	"time"

	boundarymodel "github.com/OrisunLabs/Orisun/boundary"
	"github.com/OrisunLabs/Orisun/config"
	"github.com/OrisunLabs/Orisun/embedded/sqlite"
	"github.com/OrisunLabs/Orisun/eventstore"
	"github.com/OrisunLabs/Orisun/internal/eventstoreadapter"
	"github.com/OrisunLabs/Orisun/internal/statuscode"
	"github.com/OrisunLabs/Orisun/logging"
	"github.com/OrisunLabs/Orisun/orisun"
	"github.com/goccy/go-json"
)

const boundaryPollInterval = 10 * time.Millisecond

type openOptions struct {
	// Dir holds the SQLite files and the embedded NATS state.
	Dir      string `json:"dir"`
	LogLevel string `json:"log_level"`
	// Owner is the part of the host whose end closes the store. Zero means none.
	Owner uint64 `json:"owner"`
}

type store struct {
	sqlite *sqlite.Store

	// waiting ends calls that wait for something that may never happen. Saves and
	// reads are left to finish.
	waiting     context.Context
	stopWaiting context.CancelFunc

	mu            sync.Mutex
	closing       bool
	calls         sync.WaitGroup
	closed        chan struct{}
	nextID        uint64
	subscriptions map[uint64]*subscription
}

func openStore(options openOptions) (*store, error) {
	if options.Dir == "" {
		return nil, statuscode.New(statuscode.InvalidArgument, "dir is required")
	}
	cfg, err := config.LoadConfig()
	if err != nil {
		return nil, err
	}
	cfg.Sqlite.Dir = filepath.Join(options.Dir, "events")
	cfg.Nats.StoreDir = filepath.Join(options.Dir, "nats")
	level := options.LogLevel
	if level == "" {
		level = "warn"
	}
	logger, err := logging.ZapLogger(level)
	if err != nil {
		return nil, statuscode.Errorf(statuscode.InvalidArgument, "log_level: %v", err)
	}
	embedded, err := sqlite.Start(context.Background(), cfg, logger)
	if err != nil {
		return nil, err
	}
	waiting, stopWaiting := context.WithCancel(context.Background())
	return &store{
		sqlite:        embedded,
		waiting:       waiting,
		stopWaiting:   stopWaiting,
		closed:        make(chan struct{}),
		subscriptions: make(map[uint64]*subscription),
	}, nil
}

// close lets running calls finish, and returns only once the files are released,
// even when several callers close at the same time.
func (s *store) close() {
	s.mu.Lock()
	if s.closing {
		s.mu.Unlock()
		<-s.closed
		return
	}
	s.closing = true
	s.mu.Unlock()

	s.stopWaiting()
	s.calls.Wait()
	for _, sub := range s.subscriptions {
		<-sub.done
	}
	s.sqlite.Close()
	close(s.closed)
}

func (s *store) begin() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closing {
		return errClosed
	}
	s.calls.Add(1)
	return nil
}

func (s *store) dispatch(method string, params json.RawMessage) (any, error) {
	if err := s.begin(); err != nil {
		return nil, err
	}
	defer s.calls.Done()
	switch method {
	case "ensure_boundary":
		return call(params, s.ensureBoundary)
	case "append":
		return call(params, s.append)
	case "read":
		return call(params, s.read)
	case "latest":
		return call(params, s.latest)
	case "subscribe":
		return call(params, s.subscribe)
	case "next":
		return call(params, s.next)
	case "unsubscribe":
		return call(params, s.unsubscribe)
	default:
		return nil, unknownMethod(method)
	}
}

type boundaryRequest struct {
	Name        string `json:"name"`
	Description string `json:"description"`
}

// ensureBoundary creates the boundary if it is missing and waits until this
// process can use it.
func (s *store) ensureBoundary(request boundaryRequest) (any, error) {
	_, err := s.sqlite.CreateBoundary(s.waiting, boundarymodel.Definition{
		Name: request.Name, Description: request.Description,
		Placement: boundarymodel.Placement{Backend: "sqlite", Namespace: request.Name},
	})
	if err != nil && statuscode.CodeOf(err) != statuscode.AlreadyExists {
		return nil, err
	}
	for s.sqlite.RequireBoundaryActive(request.Name) != nil {
		boundary, err := s.sqlite.GetBoundary(s.waiting, request.Name)
		if err != nil {
			return nil, err
		}
		if boundary.Status == boundarymodel.StatusFailed {
			return nil, statuscode.Errorf(statuscode.FailedPrecondition, "boundary %s: %s", request.Name, boundary.LastError)
		}
		select {
		case <-s.waiting.Done():
			return nil, s.waiting.Err()
		case <-time.After(boundaryPollInterval):
		}
	}
	return nil, nil
}

func (s *store) append(request eventstore.AppendRequest) (any, error) {
	events := make([]orisun.EventWithMapTags, len(request.Events))
	for i, event := range request.Events {
		events[i] = orisun.EventWithMapTags{EventType: event.EventType, Data: event.Data, Metadata: event.Metadata}
	}
	observations := make([]*orisun.ConsistencyObservation, len(request.Consistency))
	for i, observation := range request.Consistency {
		observations[i] = &orisun.ConsistencyObservation{
			Query:    eventstoreadapter.StorageQuery(observation.Query),
			Position: eventstoreadapter.StoragePosition(&observation.Position),
		}
	}
	position, err := s.sqlite.SaveEventsV2(context.Background(), events, request.Boundary, observations)
	if err != nil {
		return nil, err
	}
	return eventstore.AppendResult{Position: eventstore.Position{
		CommitPosition: position.CommitPosition, PreparePosition: position.PreparePosition,
	}}, nil
}

func (s *store) read(request eventstore.ReadRequest) (any, error) {
	batch, err := s.sqlite.GetEvents(context.Background(), &orisun.GetEventsRequest{
		Boundary:     request.Boundary,
		FromPosition: eventstoreadapter.StoragePosition(request.FromPosition),
		Count:        request.Count,
		Direction:    eventstoreadapter.StorageDirection(request.Direction),
		Query:        eventstoreadapter.StorageQuery(request.Query),
	})
	if err != nil {
		return nil, err
	}
	events := make(eventstore.ReadEventBatch, len(batch))
	for i, event := range batch {
		events[i] = eventstoreadapter.NeutralReadEvent(event)
	}
	return map[string]eventstore.ReadEventBatch{"events": events}, nil
}

func (s *store) latest(request eventstore.LatestByCriteriaRequest) (any, error) {
	batch, err := s.sqlite.GetLatestByCriteria(context.Background(), orisun.LatestByCriteriaQuery{
		Boundary: request.Boundary,
		Criteria: eventstoreadapter.ReadCriteria(request.Criteria),
	})
	if err != nil {
		return nil, err
	}
	matches := make([]eventstore.LatestCriterionMatch, len(batch.Matches))
	for i, match := range batch.Matches {
		matches[i] = eventstore.LatestCriterionMatch{Event: eventstoreadapter.NeutralReadEvent(match.Event), Found: match.Found}
	}
	return eventstore.LatestByCriteriaResult{Matches: matches, ContextPosition: eventstore.Position{
		CommitPosition: batch.ContextCommitPosition, PreparePosition: batch.ContextPreparePosition,
	}}, nil
}
