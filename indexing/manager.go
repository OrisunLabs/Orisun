package indexing

import (
	"context"
	"slices"
	"strings"
	"time"

	"github.com/OrisunLabs/Orisun/internal/statuscode"
	"github.com/OrisunLabs/Orisun/orisun"
	"github.com/goccy/go-json"
)

// Manager offers the index API as shorthand for saving and reading index
// events. It never touches an index itself: a caller that saves the same events
// gets the same result. A call that gives up waiting withdraws nothing.
type Manager struct {
	log
	physical Physical
}

var _ orisun.BoundaryIndexManager = (*Manager)(nil)

func NewManager(saver orisun.EventsSaver, reader orisun.EventsRetriever, physical Physical) *Manager {
	return &Manager{log: log{saver: saver, reader: reader}, physical: physical}
}

// CreateBoundaryIndex defines an index and waits until it is ready. An index
// that already has this definition is success, one with another definition is
// ALREADY_EXISTS, and one that failed is tried again.
func (m *Manager) CreateBoundaryIndex(ctx context.Context, boundary, name string, fields []orisun.BoundaryIndexField, conditions []orisun.BoundaryIndexCondition, combinator string) error {
	definition, err := NewDefinition(name, fields, conditions, combinator)
	if err == nil {
		err = m.physical.CheckIndex(boundary, definition)
	}
	if err != nil {
		return statuscode.Errorf(statuscode.InvalidArgument, "index %q: %v", name, err)
	}
	event, err := definition.Event()
	if err != nil {
		return err
	}
	for {
		current, err := m.view(ctx, boundary, name)
		if err != nil {
			return err
		}
		switch current.latest.EventType {
		case orisun.IndexDefinedEventType, orisun.IndexReadyEventType:
			return m.awaitReady(ctx, boundary, definition)
		}
		saved, err := m.save(ctx, boundary, current, event)
		if err != nil {
			return err
		}
		if saved {
			return m.awaitReady(ctx, boundary, definition)
		}
	}
}

func (m *Manager) awaitReady(ctx context.Context, boundary string, definition Definition) error {
	name := definition.Index
	return m.wait(ctx, boundary, name, func(current view) (bool, error) {
		switch current.latest.EventType {
		case orisun.IndexDefinedEventType, orisun.IndexReadyEventType:
			// An unreadable definition is another writer's, and not this one.
			defined, err := ParseDefinition(current.defined.Data)
			if err != nil || !defined.Equal(definition) {
				return false, statuscode.Errorf(statuscode.AlreadyExists, "index %q already exists with a different definition; drop it before replacing it", name)
			}
			return current.latest.EventType == orisun.IndexReadyEventType, nil
		case orisun.IndexFailedEventType:
			return false, statuscode.Errorf(statuscode.FailedPrecondition, "index %q could not be built: %s", name, failure(current.latest.Data))
		}
		return false, statuscode.Errorf(statuscode.FailedPrecondition, "index %q was dropped before it was ready", name)
	})
}

// DropBoundaryIndex asks for an index to be removed and waits until it is. An
// index that does not exist is success.
func (m *Manager) DropBoundaryIndex(ctx context.Context, boundary, name string) error {
	event, err := DropRequested(name)
	if err != nil {
		return err
	}
	for {
		current, err := m.view(ctx, boundary, name)
		if err != nil {
			return err
		}
		requested := current.latest.PreparePosition
		switch current.latest.EventType {
		case "", orisun.IndexDroppedEventType:
			return nil
		case orisun.IndexDropRequestedEventType:
		default:
			saved, err := m.save(ctx, boundary, current, event)
			if err != nil {
				return err
			}
			if !saved {
				continue
			}
		}
		// Any later event other than a request to drop means that this request
		// was carried out, or that a newer definition took its place.
		return m.wait(ctx, boundary, name, func(current view) (bool, error) {
			return current.latest.PreparePosition > requested && current.latest.EventType != orisun.IndexDropRequestedEventType, nil
		})
	}
}

// ListBoundaryIndexes returns the indexes that exist, ordered by name.
func (m *Manager) ListBoundaryIndexes(ctx context.Context, boundary string) ([]orisun.BoundaryIndex, error) {
	return List(ctx, m.reader, boundary)
}

// List returns the indexes that exist according to the log, ordered by name.
func List(ctx context.Context, reader orisun.EventsRetriever, boundary string) ([]orisun.BoundaryIndex, error) {
	views := make(map[string]view)
	err := (log{reader: reader}).scan(ctx, boundary, func(index string, event orisun.ReadEvent) {
		current := views[index]
		current.latest = event
		if event.EventType == orisun.IndexDefinedEventType {
			current.defined = event
		}
		views[index] = current
	})
	if err != nil {
		return nil, err
	}
	indexes := make([]orisun.BoundaryIndex, 0, len(views))
	for name, current := range views {
		index, exists, err := current.index(name)
		if err != nil {
			return nil, err
		}
		if exists {
			indexes = append(indexes, index)
		}
	}
	slices.SortFunc(indexes, func(a, b orisun.BoundaryIndex) int { return strings.Compare(a.Name, b.Name) })
	return indexes, nil
}

func (m *Manager) GetBoundaryIndex(ctx context.Context, boundary, name string) (*orisun.BoundaryIndex, error) {
	current, err := m.view(ctx, boundary, name)
	if err != nil {
		return nil, err
	}
	index, exists, err := current.index(name)
	if err != nil {
		return nil, err
	}
	if !exists {
		return nil, statuscode.Errorf(statuscode.NotFound, "index %q does not exist in boundary %q", name, boundary)
	}
	return &index, nil
}

// index describes the index for the API. A definition that cannot be read has
// no fields to show, but its name and state are still true.
func (v view) index(name string) (orisun.BoundaryIndex, bool, error) {
	state, exists, err := State(v.latest.EventType)
	if err != nil || !exists {
		return orisun.BoundaryIndex{}, false, err
	}
	index := orisun.BoundaryIndex{Name: name, State: state, Combinator: orisun.IndexCombinatorAND}
	if definition, err := ParseDefinition(v.defined.Data); err == nil {
		index.Combinator = definition.Combinator
		for _, field := range definition.Fields {
			index.Fields = append(index.Fields, orisun.BoundaryIndexField{JsonKey: field.Key, ValueType: field.Type})
		}
		for _, condition := range definition.Conditions {
			index.Conditions = append(index.Conditions, orisun.BoundaryIndexCondition(condition))
		}
	}
	return index, true, nil
}

// wait reads the index until done reports true or an error. The outcome can be
// recorded by any node, so the log is the only place to look for it.
func (m *Manager) wait(ctx context.Context, boundary, index string, done func(view) (bool, error)) error {
	backoff := orisun.Backoff{Base: 5 * time.Millisecond, Max: 250 * time.Millisecond}
	for {
		current, err := m.view(ctx, boundary, index)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err != nil {
			return err
		}
		if finished, err := done(current); finished || err != nil {
			return err
		}
		if err := backoff.Wait(ctx); err != nil {
			return err
		}
	}
}

// failure reads the reason from the data of a $IndexFailed event.
func failure(data string) string {
	var event outcome
	if err := json.Unmarshal([]byte(data), &event); err != nil || event.Error == "" {
		return "no reason recorded"
	}
	return event.Error
}
