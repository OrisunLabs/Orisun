package orisun

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/OrisunLabs/Orisun/internal/eventdata"
	"github.com/OrisunLabs/Orisun/internal/statuscode"
	"github.com/goccy/go-json"
)

// EventsSaver accepts canonical batches prepared at an API boundary.
type EventsSaver interface {
	SavePrepared(
		ctx context.Context,
		events PreparedEventBatch,
		boundary string,
		consistency []ConsistencyCheck,
	) (transactionID string, globalID int64, err error)
}

// EventsRetriever reads backend-neutral event batches and carried-state
// snapshots without depending on a network transport.
type EventsRetriever interface {
	GetBatch(ctx context.Context, req *GetEventsRequest) (ReadEventBatch, error)
	GetLatestByCriteria(ctx context.Context, query LatestByCriteriaQuery) (LatestByCriteriaBatch, error)
}

// LockProvider owns explicit lease lifecycles for named work.
type LockProvider interface {
	AcquireLock(ctx context.Context, lockName string) (LockLease, error)
}

// LockLease proves ongoing lock ownership until it is released or lost.
type LockLease interface {
	Context() context.Context
	Check(ctx context.Context) error
	Release()
}

// NotExistsPosition is the optimistic-concurrency position before any event.
func NotExistsPosition() Position {
	return Position{CommitPosition: -1, PreparePosition: -1}
}

// FirstPosition returns the first persisted event position.
func FirstPosition() Position {
	return Position{}
}

// EventWithMapTags is the flexible input representation used by embedding APIs.
type EventWithMapTags struct {
	EventType string `json:"event_type"`
	Data      any    `json:"data"`
	Metadata  any    `json:"metadata"`
}

// PreparedEvent is the validated backend-facing event envelope; DataJSON contains only application data.
type PreparedEvent struct {
	EventType    string
	DataJSON     string
	MetadataJSON string
}

type preparedWireEvent struct {
	EventType string          `json:"event_type"`
	Data      json.RawMessage `json:"data"`
	Metadata  json.RawMessage `json:"metadata"`
}

func (e PreparedEvent) wireEvent() preparedWireEvent {
	return preparedWireEvent{
		EventType: e.EventType,
		Data:      json.RawMessage(e.DataJSON), Metadata: json.RawMessage(e.MetadataJSON),
	}
}

// MarshalJSON preserves the canonical data and metadata as JSON values.
func (e PreparedEvent) MarshalJSON() ([]byte, error) {
	return json.Marshal(e.wireEvent())
}

// PreparedEventBatch keeps canonical event descriptors contiguous.
type PreparedEventBatch []PreparedEvent

// MarshalJSON encodes the batch in one pass instead of allocating and
// recompacting a separately marshaled envelope for every event.
func (events PreparedEventBatch) MarshalJSON() ([]byte, error) {
	var wire []preparedWireEvent
	if events != nil {
		wire = make([]preparedWireEvent, len(events))
	}
	for i, event := range events {
		wire[i] = event.wireEvent()
	}
	return json.Marshal(wire)
}

// PrepareEventsForSave validates and normalizes flexible embedding input exactly
// once. Every save path uses it, and its errors carry InvalidArgument.
func PrepareEventsForSave(events []EventWithMapTags) (PreparedEventBatch, error) {
	if len(events) == 0 {
		return nil, statuscode.New(statuscode.InvalidArgument, "no events provided")
	}
	prepared := make(PreparedEventBatch, len(events))
	for i, event := range events {
		if event.EventType == "" {
			return nil, statuscode.Errorf(statuscode.InvalidArgument, "event %d has no event type", i)
		}
		dataJSON, err := prepareEventDataJSON(event.Data)
		if err != nil {
			return nil, statuscode.Errorf(statuscode.InvalidArgument, "event %d data: %v", i, err)
		}
		metadataJSON, err := prepareMetadataJSON(event.Metadata)
		if err != nil {
			return nil, statuscode.Errorf(statuscode.InvalidArgument, "event %d metadata: %v", i, err)
		}
		prepared[i] = PreparedEvent{
			EventType:    event.EventType,
			DataJSON:     dataJSON,
			MetadataJSON: metadataJSON,
		}
	}
	return prepared, nil
}

// prepareEventDataJSON normalizes an object and validates the reserved root
// namespace without adding storage fields.
// Raw values preserve integer and decimal precision during normalization.
// The object is discarded after producing the prepared application data.
func prepareEventDataJSON(value any) (string, error) {
	var object map[string]json.RawMessage
	switch value := value.(type) {
	case nil:
		object = make(map[string]json.RawMessage, 1)
	case string:
		if value == "" {
			object = make(map[string]json.RawMessage, 1)
		} else if err := json.Unmarshal([]byte(value), &object); err != nil {
			return "", err
		}
	case []byte:
		if len(value) == 0 {
			object = make(map[string]json.RawMessage, 1)
		} else if err := json.Unmarshal(value, &object); err != nil {
			return "", err
		}
	default:
		encoded, err := json.Marshal(value)
		if err != nil {
			return "", err
		}
		if err := json.Unmarshal(encoded, &object); err != nil {
			return "", err
		}
	}
	if object == nil {
		object = make(map[string]json.RawMessage, 1)
	}
	for key := range object {
		if eventdata.IsReservedKey(key) {
			return "", fmt.Errorf("top-level field %q is reserved for Orisun (prefix __)", key)
		}
	}
	encoded, err := json.Marshal(object)
	if err != nil {
		return "", err
	}
	return string(encoded), nil
}

// prepareMetadataJSON accepts an object or null, and keeps an object's bytes.
func prepareMetadataJSON(value any) (string, error) {
	metadata, err := prepareJSONValue(value)
	if err != nil {
		return "", err
	}
	trimmed := strings.TrimSpace(metadata)
	if trimmed == "null" {
		return "{}", nil
	}
	if !strings.HasPrefix(trimmed, "{") {
		return "", errors.New("must be a JSON object")
	}
	return metadata, nil
}

func prepareJSONValue(value any) (string, error) {
	if value == nil {
		return "{}", nil
	}
	switch value := value.(type) {
	case string:
		if value == "" {
			return "{}", nil
		}
		if !json.Valid([]byte(value)) {
			return "", fmt.Errorf("invalid JSON")
		}
		return value, nil
	case []byte:
		if len(value) == 0 {
			return "{}", nil
		}
		if !json.Valid(value) {
			return "", fmt.Errorf("invalid JSON")
		}
		return string(value), nil
	default:
		encoded, err := json.Marshal(value)
		if err != nil {
			return "", err
		}
		return string(encoded), nil
	}
}

// EventSignal reports that new events may be available.
type EventSignal interface {
	Wait(ctx context.Context) error
	Stop()
}
