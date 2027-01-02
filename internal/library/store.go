package library

import (
	"context"
	"sync"
	"time"

	boundarymodel "github.com/OrisunLabs/Orisun/boundary"
	"github.com/OrisunLabs/Orisun/eventstore"
	"github.com/OrisunLabs/Orisun/internal/eventstoreadapter"
	"github.com/OrisunLabs/Orisun/internal/statuscode"
	"github.com/OrisunLabs/Orisun/orisun"
	"github.com/goccy/go-json"
)

const boundaryPollInterval = 10 * time.Millisecond

type store struct {
	embedded embeddedStore
	backend  string
	stop     func()

	// waiting ends calls that may take forever when the store closes. Saves and
	// reads use calling, and end early only if nobody is left to hear the answer.
	waiting     context.Context
	stopWaiting context.CancelFunc
	calling     context.Context
	stopCalling context.CancelFunc

	mu            sync.Mutex
	closing       bool
	calls         sync.WaitGroup
	closed        chan struct{}
	nextID        uint64
	subscriptions map[uint64]*subscription
}

func newStore(embedded embeddedStore, backend string, closeEmbedded func()) *store {
	s := &store{
		embedded:      embedded,
		backend:       backend,
		stop:          closeEmbedded,
		closed:        make(chan struct{}),
		subscriptions: make(map[uint64]*subscription),
	}
	s.waiting, s.stopWaiting = context.WithCancel(context.Background())
	s.calling, s.stopCalling = context.WithCancel(context.Background())
	return s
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
	s.stop()
	s.stopCalling()
	close(s.closed)
}

// abandon closes the store of an owner that has ended. An unreachable database must
// not hold up the end of a thread, or of the process.
func (s *store) abandon() {
	s.stopCalling()
	s.close()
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
	case "create_index":
		return call(params, s.createIndex)
	case "drop_index":
		return call(params, s.dropIndex)
	case "list_indexes":
		return call(params, s.listIndexes)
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
	// Schema is where PostgreSQL keeps the boundary's tables. It defaults to a
	// schema named after the boundary, and cannot change later.
	Schema string `json:"schema"`
}

// ensureBoundary creates the boundary if it is missing and waits until this
// process can use it.
func (s *store) ensureBoundary(request boundaryRequest) (any, error) {
	namespace := request.Schema
	if namespace == "" {
		namespace = request.Name
	} else if s.backend != backendPostgres {
		return nil, statuscode.New(statuscode.InvalidArgument, "schema applies to PostgreSQL only")
	}
	_, err := s.embedded.CreateBoundary(s.waiting, boundarymodel.Definition{
		Name: request.Name, Description: request.Description,
		Placement: boundarymodel.Placement{Backend: s.backend, Namespace: namespace},
	})
	if err != nil && statuscode.CodeOf(err) != statuscode.AlreadyExists {
		return nil, err
	}
	for {
		boundary, err := s.embedded.GetBoundary(s.waiting, request.Name)
		if err != nil {
			return nil, err
		}
		if request.Schema != "" && boundary.Placement.Namespace != request.Schema {
			return nil, statuscode.Errorf(statuscode.AlreadyExists, "boundary %s already exists in schema %s", request.Name, boundary.Placement.Namespace)
		}
		if s.embedded.RequireBoundaryActive(request.Name) == nil {
			return nil, nil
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
	position, err := s.embedded.SaveEventsV2(s.calling, events, request.Boundary, observations)
	if err != nil {
		return nil, err
	}
	return eventstore.AppendResult{Position: eventstore.Position{
		CommitPosition: position.CommitPosition, PreparePosition: position.PreparePosition,
	}}, nil
}

func (s *store) read(request eventstore.ReadRequest) (any, error) {
	batch, err := s.embedded.GetEvents(s.calling, &orisun.GetEventsRequest{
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
	batch, err := s.embedded.GetLatestByCriteria(s.calling, orisun.LatestByCriteriaQuery{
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
