package indexing

import (
	"context"
	"errors"
	"fmt"

	"github.com/OrisunLabs/Orisun/internal/statuscode"
	"github.com/OrisunLabs/Orisun/orisun"
	"github.com/goccy/go-json"
)

var (
	// ErrUnbuildable marks a definition that the database cannot hold, now or on
	// a later attempt. Any other error from Physical is temporary.
	ErrUnbuildable = errors.New("index cannot be built")
	// ErrHeld reports that another controller is changing the boundary's indexes.
	ErrHeld = errors.New("the boundary's indexes are held by another controller")
)

// Physical gives access to the indexes that the database really has.
type Physical interface {
	// CheckIndex reports, without touching the database, a definition that
	// EnsureIndex would refuse as unbuildable in every state of the database.
	CheckIndex(boundary string, definition Definition) error
	// Hold gives one controller the sole right to change a boundary's indexes
	// until it is released, or returns ErrHeld. Saves are not affected.
	Hold(ctx context.Context, boundary string) (Held, error)
}

// Held changes the indexes of one boundary. Every method must be safe to
// repeat, because a controller can stop between changing the database and
// recording the outcome.
type Held interface {
	// HasIndex reports whether the database holds a valid index for the definition.
	HasIndex(ctx context.Context, definition Definition) (bool, error)
	// EnsureIndex returns once HasIndex is true. An index of that name with
	// another shape is replaced if it matches one of the earlier definitions,
	// and is otherwise not Orisun's to touch, which makes the definition
	// unbuildable.
	EnsureIndex(ctx context.Context, definition Definition, earlier []Definition) error
	// RemoveIndex returns once the database holds no index that matches one of
	// the definitions under this name.
	RemoveIndex(ctx context.Context, index string, definitions []Definition) error
	Release()
}

// controller carries out what index events ask for and records the outcome.
// Rules say which outcome may follow which request. The consistency check of
// each outcome says that it answers the very request that was carried out.
type controller struct {
	log
	physical Physical
}

// reconcile acts on the latest event of one index until none asks for work. A
// returned error is temporary: nothing was recorded, and calling it again
// continues from the log.
//
// The latest event is read only while the boundary is held. A controller that
// was suspended after reading could otherwise rebuild an index that its
// successor has dropped.
func (c controller) reconcile(ctx context.Context, boundary, index string) error {
	held, err := c.physical.Hold(ctx, boundary)
	if err != nil {
		return err
	}
	defer held.Release()
	for {
		current, err := c.view(ctx, boundary, index)
		if err != nil {
			return fmt.Errorf("read index %q: %w", index, err)
		}
		outcome, err := c.act(ctx, held, boundary, index, current)
		if err != nil || outcome == nil {
			return err
		}
		saved, err := c.save(ctx, boundary, current, *outcome)
		if err != nil {
			return fmt.Errorf("record outcome of index %q: %w", index, err)
		}
		if saved {
			return nil
		}
		// A newer request arrived while this one was carried out.
	}
}

// act makes the database agree with the latest event and returns the outcome to
// record, or nil if there is nothing to say.
func (c controller) act(ctx context.Context, held Held, boundary, index string, current view) (*orisun.PreparedEvent, error) {
	record := func(outcome orisun.PreparedEvent, err error) (*orisun.PreparedEvent, error) { return &outcome, err }
	switch current.latest.EventType {
	case orisun.IndexDefinedEventType:
		definition, err := ParseDefinition(current.defined.Data)
		if err != nil {
			return record(Failed(index, err.Error()))
		}
		earlier, err := c.definitions(ctx, boundary, index, current.defined.PreparePosition)
		if err != nil {
			return nil, err
		}
		err = held.EnsureIndex(ctx, definition, earlier)
		if errors.Is(err, ErrUnbuildable) {
			return record(Failed(index, err.Error()))
		}
		if err != nil {
			return nil, fmt.Errorf("build index %q: %w", index, err)
		}
		return record(Ready(index))
	case orisun.IndexDropRequestedEventType:
		definitions, err := c.definitions(ctx, boundary, index, current.latest.PreparePosition)
		if err != nil {
			return nil, err
		}
		if err := held.RemoveIndex(ctx, index, definitions); err != nil {
			return nil, fmt.Errorf("drop index %q: %w", index, err)
		}
		return record(Dropped(index))
	case orisun.IndexReadyEventType:
		definition, err := ParseDefinition(current.defined.Data)
		if err != nil {
			return record(Failed(index, err.Error()))
		}
		exists, err := held.HasIndex(ctx, definition)
		if err != nil {
			return nil, fmt.Errorf("check index %q: %w", index, err)
		}
		if !exists {
			// Rebuilding can scan the whole boundary, so that stays a request.
			return record(Failed(index, "the database no longer holds a valid index for this definition"))
		}
	}
	return nil, nil
}

// unsettled lists the indexes that a controller must look at when it starts:
// those that ask for work, and those that should exist. It also returns the
// position of the last index event it has seen.
func (c controller) unsettled(ctx context.Context, boundary string) ([]string, orisun.Position, error) {
	latest := make(map[string]string)
	var order []string
	through := orisun.NotExistsPosition()
	err := c.scan(ctx, boundary, func(index string, event orisun.ReadEvent) {
		if _, seen := latest[index]; !seen {
			order = append(order, index)
		}
		latest[index] = event.EventType
		through = orisun.Position{CommitPosition: event.CommitPosition, PreparePosition: event.PreparePosition}
	})
	var indexes []string
	for _, index := range order {
		if asksForWork(latest[index]) || latest[index] == orisun.IndexReadyEventType {
			indexes = append(indexes, index)
		}
	}
	return indexes, through, err
}

func asksForWork(eventType string) bool {
	return eventType == orisun.IndexDefinedEventType || eventType == orisun.IndexDropRequestedEventType
}

// indexName reads the name as rules and criteria compare it: a number or
// boolean is the text that spells it.
func indexName(data string) (string, error) {
	var event struct {
		Index json.RawMessage `json:"index"`
	}
	if err := json.Unmarshal([]byte(data), &event); err != nil {
		return "", err
	}
	if len(event.Index) == 0 || event.Index[0] != '"' {
		return string(event.Index), nil
	}
	var name string
	err := json.Unmarshal(event.Index, &name)
	return name, err
}

// log reads and writes the index events of any boundary.
type log struct {
	saver  orisun.EventsSaver
	reader orisun.EventsRetriever
}

// view is what the log says about one index at one position.
type view struct {
	latest   orisun.ReadEvent
	defined  orisun.ReadEvent
	observed orisun.ConsistencyCheck
}

func (l log) view(ctx context.Context, boundary, index string) (view, error) {
	criteria := make([]orisun.ReadCriterion, len(eventTypes))
	for i, eventType := range eventTypes {
		criteria[i].Tags = []orisun.ReadTag{{Key: orisun.EventTypeKey, Value: eventType}, {Key: "index", Value: index}}
	}
	batch, err := l.reader.GetLatestByCriteria(ctx, orisun.LatestByCriteriaQuery{Boundary: boundary, Criteria: criteria})
	if err != nil {
		return view{}, err
	}
	current := view{observed: orisun.ConsistencyCheck{
		Criteria: criteria,
		Position: orisun.Position{CommitPosition: batch.ContextCommitPosition, PreparePosition: batch.ContextPreparePosition},
	}}
	current.latest.PreparePosition = -1
	for _, match := range batch.Matches {
		if !match.Found {
			continue
		}
		if match.Event.PreparePosition > current.latest.PreparePosition {
			current.latest = match.Event
		}
		if match.Event.EventType == orisun.IndexDefinedEventType {
			current.defined = match.Event
		}
	}
	return current, nil
}

// save records an event against the view it was based on. It reports false if
// the index has changed since, in which case the caller must look again.
func (l log) save(ctx context.Context, boundary string, current view, event orisun.PreparedEvent) (bool, error) {
	_, _, err := l.saver.SavePrepared(ctx, orisun.PreparedEventBatch{event}, boundary, []orisun.ConsistencyCheck{current.observed})
	if statuscode.CodeOf(err) == statuscode.AlreadyExists {
		return false, nil
	}
	return err == nil, err
}

// scan visits every index event of a boundary in order.
func (l log) scan(ctx context.Context, boundary string, visit func(index string, event orisun.ReadEvent)) error {
	var failed error
	err := l.read(ctx, boundary, indexEvents(), orisun.Direction_ASC, func(event orisun.ReadEvent) {
		name, err := indexName(event.Data)
		if err != nil {
			failed = errors.Join(failed, fmt.Errorf("index event at position %d: %w", event.PreparePosition, err))
			return
		}
		visit(name, event)
	})
	if err != nil {
		return fmt.Errorf("read index events: %w", err)
	}
	return failed
}

// definitions returns the readable definitions of an index before a position,
// newest first. They are what the database may still hold under its name.
func (l log) definitions(ctx context.Context, boundary, index string, before int64) ([]Definition, error) {
	query := &orisun.Query{Criteria: []*orisun.Criterion{{Tags: []*orisun.Tag{
		{Key: orisun.EventTypeKey, Value: orisun.IndexDefinedEventType}, {Key: "index", Value: index},
	}}}}
	var definitions []Definition
	err := l.read(ctx, boundary, query, orisun.Direction_DESC, func(event orisun.ReadEvent) {
		if definition, err := ParseDefinition(event.Data); err == nil && event.PreparePosition < before {
			definitions = append(definitions, definition)
		}
	})
	if err != nil {
		return nil, fmt.Errorf("read definitions of index %q: %w", index, err)
	}
	return definitions, nil
}

// read visits every match of a query once, whatever the number of pages.
func (l log) read(ctx context.Context, boundary string, query *orisun.Query, direction orisun.Direction, visit func(orisun.ReadEvent)) error {
	var from *orisun.Position
	if direction == orisun.Direction_ASC {
		first := orisun.FirstPosition()
		from = &first
	}
	last := int64(-1)
	for {
		batch, err := l.reader.GetBatch(ctx, &orisun.GetEventsRequest{
			Boundary: boundary, Query: query, Direction: direction, FromPosition: from, Count: orisun.DefaultReadBatchSize,
		})
		if err != nil {
			return err
		}
		for _, event := range batch {
			// Pages include the event they start from.
			if event.PreparePosition != last {
				visit(event)
			}
			last = event.PreparePosition
			from = &orisun.Position{CommitPosition: event.CommitPosition, PreparePosition: event.PreparePosition}
		}
		if len(batch) < int(orisun.DefaultReadBatchSize) {
			return nil
		}
	}
}

func indexEvents() *orisun.Query {
	query := &orisun.Query{}
	for _, eventType := range eventTypes {
		query.Criteria = append(query.Criteria, &orisun.Criterion{Tags: []*orisun.Tag{{Key: orisun.EventTypeKey, Value: eventType}}})
	}
	return query
}
