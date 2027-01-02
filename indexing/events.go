// Package indexing defines the events by which a boundary describes its own
// indexes, and the rules that keep their order meaningful.
//
// Callers save $IndexDefined and $IndexDropRequested. The boundary's index
// controller makes the database match and saves the outcome. The state of an
// index is its latest event; nothing else records it.
package indexing

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/OrisunLabs/Orisun/orisun"
	"github.com/OrisunLabs/Orisun/rules"
	"github.com/goccy/go-json"
)

// eventTypes lists every index event. All carry the index name in "index".
var eventTypes = []string{
	orisun.IndexDefinedEventType,
	orisun.IndexReadyEventType,
	orisun.IndexFailedEventType,
	orisun.IndexDropRequestedEventType,
	orisun.IndexDroppedEventType,
}

// Definition is the data of a $IndexDefined event:
//
//	{"index": "open_orders",
//	 "fields": [{"key": "customer_id", "type": "text"}],
//	 "conditions": [{"key": "status", "operator": "=", "value": "open"}],
//	 "combinator": "AND"}
//
// Conditions and combinator are optional, and type defaults to text.
type Definition struct {
	Index      string      `json:"index"`
	Fields     []Field     `json:"fields"`
	Conditions []Condition `json:"conditions,omitempty"`
	Combinator string      `json:"combinator,omitempty"`
}

type Field struct {
	Key  string `json:"key"`
	Type string `json:"type"`
}

type Condition struct {
	Key      string `json:"key"`
	Operator string `json:"operator"`
	Value    string `json:"value"`
}

// ParseDefinition reads the data of a $IndexDefined event. Saving does not
// validate definitions, so the controller must handle an error by recording
// $IndexFailed. Unknown fields are errors: ignoring a misspelled "conditions"
// would build a different index than the caller described.
func ParseDefinition(data string) (Definition, error) {
	var definition Definition
	decoder := json.NewDecoder(strings.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&definition); err != nil {
		return Definition{}, fmt.Errorf("invalid index definition: %w", err)
	}
	return definition.normalize()
}

// NewDefinition describes an index in the terms of the existing index API.
func NewDefinition(name string, fields []orisun.BoundaryIndexField, conditions []orisun.BoundaryIndexCondition, combinator string) (Definition, error) {
	definition := Definition{Index: name, Combinator: combinator}
	for _, field := range fields {
		definition.Fields = append(definition.Fields, Field{Key: field.JsonKey, Type: field.ValueType})
	}
	for _, condition := range conditions {
		definition.Conditions = append(definition.Conditions, Condition(condition))
	}
	return definition.normalize()
}

// normalize gives equivalent definitions one spelling and refuses unusable
// ones. Limits on names belong to the storage backends.
func (d Definition) normalize() (Definition, error) {
	invalid := func(format string, args ...any) (Definition, error) {
		return Definition{}, fmt.Errorf("invalid index definition: "+format, args...)
	}
	if d.Index == "" {
		return invalid("index is required")
	}
	if len(d.Fields) == 0 {
		return invalid("at least one field is required")
	}
	d.Fields = slices.Clone(d.Fields)
	for i := range d.Fields {
		field := &d.Fields[i]
		if field.Type == "" {
			field.Type = "text"
		}
		if field.Key == "" {
			return invalid("field %d has no key", i)
		}
		if !slices.Contains([]string{"text", "numeric", "boolean", "timestamptz"}, field.Type) {
			return invalid("field %q has unknown type %q", field.Key, field.Type)
		}
	}
	for i, condition := range d.Conditions {
		if condition.Key == "" {
			return invalid("condition %d has no key", i)
		}
		if !slices.Contains([]string{"=", ">", "<", ">=", "<="}, condition.Operator) {
			return invalid("condition on %q has unknown operator %q", condition.Key, condition.Operator)
		}
	}
	switch d.Combinator {
	case "", orisun.IndexCombinatorAND, orisun.IndexCombinatorOR:
	default:
		return invalid("combinator must be AND or OR, not %q", d.Combinator)
	}
	// One condition has nothing to combine.
	if d.Combinator == "" || len(d.Conditions) < 2 {
		d.Combinator = orisun.IndexCombinatorAND
	}
	return d, nil
}

// Equal reports whether two parsed definitions describe the same index.
func (d Definition) Equal(other Definition) bool {
	return d.Index == other.Index && d.Combinator == other.Combinator &&
		slices.Equal(d.Fields, other.Fields) && slices.Equal(d.Conditions, other.Conditions)
}

// Event returns the $IndexDefined event that asks for this index.
func (d Definition) Event() (orisun.PreparedEvent, error) {
	return prepare(orisun.IndexDefinedEventType, d)
}

// outcome is the data of every index event except $IndexDefined.
type outcome struct {
	Index string `json:"index"`
	Error string `json:"error,omitempty"`
}

// Ready records that the database holds a valid index for its definition.
func Ready(index string) (orisun.PreparedEvent, error) {
	return prepare(orisun.IndexReadyEventType, outcome{Index: index})
}

// Failed records why the database does not hold the index.
func Failed(index, reason string) (orisun.PreparedEvent, error) {
	return prepare(orisun.IndexFailedEventType, outcome{Index: index, Error: reason})
}

// DropRequested asks for the index to be removed.
func DropRequested(index string) (orisun.PreparedEvent, error) {
	return prepare(orisun.IndexDropRequestedEventType, outcome{Index: index})
}

// Dropped records that the database no longer holds the index.
func Dropped(index string) (orisun.PreparedEvent, error) {
	return prepare(orisun.IndexDroppedEventType, outcome{Index: index})
}

func prepare(eventType string, data any) (orisun.PreparedEvent, error) {
	encoded, err := json.Marshal(data)
	if err != nil {
		return orisun.PreparedEvent{}, fmt.Errorf("encode %s: %w", eventType, err)
	}
	return orisun.PreparedEvent{EventType: eventType, DataJSON: string(encoded), MetadataJSON: "{}"}, nil
}

// transitions states, for each index event, what the latest event of the same
// index must be. $IndexDefined also accepts an index with no events. It may
// follow $IndexFailed, which is how a failed build is retried.
var transitions = []struct {
	rule, on, law string
	after         []string
}{
	{"$index-defined-once", orisun.IndexDefinedEventType, "no index with this name is building or ready",
		[]string{orisun.IndexFailedEventType, orisun.IndexDropRequestedEventType, orisun.IndexDroppedEventType}},
	{"$index-ready-after-defined", orisun.IndexReadyEventType, "the index is building",
		[]string{orisun.IndexDefinedEventType}},
	{"$index-failed-after-defined-or-ready", orisun.IndexFailedEventType, "the index is building or ready",
		[]string{orisun.IndexDefinedEventType, orisun.IndexReadyEventType}},
	{"$index-drop-requested-after-defined", orisun.IndexDropRequestedEventType, "the index exists and is not being dropped",
		[]string{orisun.IndexDefinedEventType, orisun.IndexReadyEventType, orisun.IndexFailedEventType}},
	{"$index-dropped-after-requested", orisun.IndexDroppedEventType, "the index is being dropped",
		[]string{orisun.IndexDropRequestedEventType}},
}

// Rules returns the $RuleDefined events that a boundary needs before its first
// index event. They make "an index is never defined twice" a law of the log,
// which holds for every writer.
func Rules() (orisun.PreparedEventBatch, error) {
	type object = map[string]any
	lookup := []object{{orisun.EventTypeKey: eventTypes, "index": object{"$": "event.index"}}}
	var batch orisun.PreparedEventBatch
	for _, transition := range transitions {
		// Forbidding what may not come before also accepts an index with no
		// events; requiring what must come before does not.
		first := transition.on == orisun.IndexDefinedEventType
		var isListed []object
		for _, eventType := range eventTypes {
			if slices.Contains(transition.after, eventType) != first {
				isListed = append(isListed, object{"$equal": []any{object{"$": "latest." + orisun.EventTypeKey}, eventType}})
			}
		}
		condition := object{"$any": isListed}
		if first {
			condition = object{"$not": condition}
		}
		event, err := prepare(rules.DefinedEventType, object{
			"rule": transition.rule, "on": transition.on,
			"find":    object{"latest": lookup},
			"require": []any{object{transition.law: condition}},
		})
		if err != nil {
			return nil, err
		}
		batch = append(batch, event)
	}
	return batch, nil
}

// State returns the state of an index whose latest event has this type. An
// index with no events, or whose latest event is $IndexDropped, does not exist.
func State(latestEventType string) (state string, exists bool, err error) {
	switch latestEventType {
	case orisun.IndexDefinedEventType:
		return orisun.BoundaryIndexStateBuilding, true, nil
	case orisun.IndexReadyEventType:
		return orisun.BoundaryIndexStateReady, true, nil
	case orisun.IndexFailedEventType:
		return orisun.BoundaryIndexStateFailed, true, nil
	case orisun.IndexDropRequestedEventType:
		return orisun.BoundaryIndexStateDropping, true, nil
	case orisun.IndexDroppedEventType, "":
		return "", false, nil
	}
	return "", false, errors.New(latestEventType + " is not an index event")
}

// FirstEvents returns what a boundary's log says about indexes before anyone
// uses it: the rules, and then the indexes that an earlier release recorded
// outside the log. An index in any state but ready is recorded as failed, so
// that defining it again builds it.
func FirstEvents(existing []orisun.BoundaryIndex) (orisun.PreparedEventBatch, error) {
	batch, err := Rules()
	if err != nil {
		return nil, err
	}
	for _, index := range existing {
		definition, err := NewDefinition(index.Name, index.Fields, index.Conditions, index.Combinator)
		if err != nil {
			return nil, fmt.Errorf("index %q: %w", index.Name, err)
		}
		defined, err := definition.Event()
		if err != nil {
			return nil, err
		}
		outcome, err := Ready(index.Name)
		if index.State != orisun.BoundaryIndexStateReady {
			outcome, err = Failed(index.Name, "the database held no valid index for this definition when the boundary was upgraded")
		}
		if err != nil {
			return nil, err
		}
		batch = append(batch, defined, outcome)
	}
	return batch, nil
}
