package eventstore

import (
	"context"
	"time"
)

// Position identifies one event in the total order of a boundary.
type Position struct {
	CommitPosition  int64 `json:"commit_position"`
	PreparePosition int64 `json:"prepare_position"`
}

// NotExistsPosition is the optimistic-concurrency position used when no
// matching event exists.
func NotExistsPosition() Position {
	return Position{CommitPosition: -1, PreparePosition: -1}
}

// BeginningPosition is the public cursor for reading from the start of a
// boundary.
func BeginningPosition() Position {
	return Position{}
}

// Compare returns -1 when p is before other, 0 when they are equal, and 1 when
// p is after other.
func (p Position) Compare(other Position) int {
	if p.CommitPosition < other.CommitPosition ||
		p.CommitPosition == other.CommitPosition && p.PreparePosition < other.PreparePosition {
		return -1
	}
	if p == other {
		return 0
	}
	return 1
}

// After reports whether p is strictly after other.
func (p Position) After(other Position) bool {
	return p.Compare(other) > 0
}

// Before reports whether p is strictly before other.
func (p Position) Before(other Position) bool {
	return p.Compare(other) < 0
}

// Tag is one predicate over canonical event data.
type Tag struct {
	Key      string `json:"key"`
	Value    string `json:"value"`
	Operator string `json:"operator,omitempty"`
}

// Criterion is a conjunction of tags. A Query matches when any one of its
// criteria matches.
type Criterion struct {
	Tags []Tag `json:"tags"`
}

// Query selects events by canonical data content.
type Query struct {
	Criteria []Criterion `json:"criteria"`
}

// Direction controls event read order.
type Direction uint8

const (
	DirectionAscending Direction = iota
	DirectionDescending
)

// ReadRequest describes one bounded page read.
//
// A nil FromPosition starts at the backend's default cursor. Query with no
// criteria selects all events.
type ReadRequest struct {
	Boundary     string    `json:"boundary"`
	FromPosition *Position `json:"from_position,omitempty"`
	Count        uint32    `json:"count"`
	Direction    Direction `json:"direction"`
	Query        Query     `json:"query"`
}

// ReadEvent is one committed event in a boundary.
type ReadEvent struct {
	WriteID     string    `json:"write_id,omitempty"`
	EventType   string    `json:"event_type"`
	Data        string    `json:"data"`
	Metadata    string    `json:"metadata"`
	Position    Position  `json:"position"`
	DateCreated time.Time `json:"date_created"`
}

// ReadEventBatch is one contiguous page of committed events.
type ReadEventBatch []ReadEvent

// LatestByCriteriaRequest asks for the latest match of each criterion from one
// consistent read snapshot.
type LatestByCriteriaRequest struct {
	Boundary string      `json:"boundary"`
	Criteria []Criterion `json:"criteria"`
}

// LatestCriterionMatch is positionally aligned with its request criterion.
// Event is meaningful only when Found is true.
type LatestCriterionMatch struct {
	Event ReadEvent `json:"event"`
	Found bool      `json:"found"`
}

// LatestByCriteriaResult contains the latest match for every request criterion
// and the combined context position for a subsequent append.
type LatestByCriteriaResult struct {
	Matches         []LatestCriterionMatch `json:"matches"`
	ContextPosition Position               `json:"context_position"`
}

// EventToAppend is one canonical event ready to append. Data and Metadata are
// JSON values encoded as strings.
type EventToAppend struct {
	EventType string `json:"event_type"`
	Data      string `json:"data"`
	Metadata  string `json:"metadata"`
	// NeedsRule refuses the append unless a rule applies to the event. Set it on
	// requests: without their rules, they would be stored and nothing would
	// answer them. It is not stored.
	NeedsRule bool `json:"needs_rule,omitempty"`
}

// AppendRequest describes one atomic append and its consistency condition.
type AppendRequest struct {
	Boundary    string                   `json:"boundary"`
	Events      []EventToAppend          `json:"events"`
	Consistency []ConsistencyObservation `json:"consistency,omitempty"`
}

// AppendResult identifies the final position committed by an append.
type AppendResult struct {
	Position Position `json:"position"`
}

// SubscribeRequest describes a durable catch-up subscription.
type SubscribeRequest struct {
	Boundary       string    `json:"boundary"`
	SubscriberName string    `json:"subscriber_name"`
	AfterPosition  *Position `json:"after_position,omitempty"`
	Query          Query     `json:"query"`
}

// QueryRequest reads matching events once, or continuously with Follow.
type QueryRequest struct {
	Boundary string `json:"boundary"`
	// Query with no criteria selects every event except the system events that
	// describe rules and indexes.
	Query Query `json:"query"`
	// AfterPosition is exclusive and follows Direction: a descending read
	// continues with the events before it. Nil starts at the first event in that
	// direction.
	AfterPosition *Position `json:"after_position,omitempty"`
	Direction     Direction `json:"direction"`
	// Limit bounds the number of events. Zero reads every match.
	Limit uint32 `json:"limit"`
	// LatestPerCriterion reads only the newest match of each criterion, all from
	// one snapshot.
	LatestPerCriterion bool `json:"latest_per_criterion"`
	// Follow keeps delivering new events until the context ends.
	Follow bool `json:"follow"`
	// SubscriberName allows one follower with this name in the boundary at a
	// time. Empty means that followers do not exclude each other.
	SubscriberName string `json:"subscriber_name,omitempty"`
	// View reads the rows of a view instead of events. Query then selects rows by
	// their fields, and Limit bounds them. The other fields must be empty.
	View *ViewRead `json:"view,omitempty"`
}

// ViewRead says how to read the rows of a view. All of it is answered from one
// snapshot.
type ViewRead struct {
	Name string `json:"name"`
	// OrderBy puts rows in order. Rows that are equal in all of it follow the key
	// of the view. A row without a field comes before those that have it.
	OrderBy []ViewOrder `json:"order_by,omitempty"`
	// AfterRow continues after the row with this cursor. To read the page before a
	// row, turn every direction around.
	AfterRow string `json:"after_row,omitempty"`
	// Reached waits until the view includes every event up to this position, such
	// as the one that a save returned.
	Reached *Position `json:"reached,omitempty"`
	// Totals describe every selected row, whatever Limit and AfterRow are.
	Totals []ViewTotal `json:"totals,omitempty"`
}

type ViewOrder struct {
	Field      string `json:"field"`
	Descending bool   `json:"descending,omitempty"`
}

// ViewTotal counts the selected rows that also match its own Query.
type ViewTotal struct {
	Query Query `json:"query"`
	// Sum names a field to add up. Rows without it add nothing.
	Sum string `json:"sum,omitempty"`
	// By gives one total for each value of this field.
	By string `json:"by,omitempty"`
}

// ViewRow is one row of a view.
type ViewRow struct {
	// Data is a JSON object.
	Data string `json:"data"`
	// Cursor continues a read after this row, in the same order.
	Cursor string `json:"cursor"`
}

// ViewTotalResult answers the ViewTotal at index Total of the request. Without
// By there is one result for each; with it, one for each value, in order.
type ViewTotalResult struct {
	Total int    `json:"total"`
	By    string `json:"by,omitempty"`
	Count int64  `json:"count"`
	Sum   string `json:"sum,omitempty"`
}

// QueryResponse carries exactly one of its fields.
type QueryResponse struct {
	Event *ReadEvent `json:"event,omitempty"`
	// Latest arrives once per criterion, in request order, whether or not the
	// criterion has a match.
	Latest *LatestCriterionMatch `json:"latest,omitempty"`
	// ContextPosition is the newest matching position, or NotExistsPosition. A
	// save that observes the same Query at this position is rejected if a newer
	// match exists. It arrives once, after every existing match, and never when
	// that would be untrue: when Limit ended the read, or when a descending read
	// began at a position and so did not see the events after it.
	//
	// For a view it is the position of the last event that the rows include.
	ContextPosition *Position `json:"context_position,omitempty"`
	// Row and Total answer a read of a view. Rows come first.
	Row   *ViewRow         `json:"row,omitempty"`
	Total *ViewTotalResult `json:"total,omitempty"`
}

// QueryHandler receives one response at a time. Returning an error ends the
// query with that error.
type QueryHandler = func(context.Context, QueryResponse) error

// EventHandler receives one event at a time in subscription order. Returning
// an error stops the subscription.
type EventHandler = func(context.Context, ReadEvent) error

// ConsistencyObservation pairs a complete content query with its latest observed position.
type ConsistencyObservation struct {
	Query    Query    `json:"query"`
	Position Position `json:"position"`
}
