package orisun

import (
	"fmt"
	"slices"
	"strings"

	boundaryevents "github.com/OrisunLabs/Orisun/boundary/events"
	"github.com/OrisunLabs/Orisun/internal/eventdata"
	"github.com/OrisunLabs/Orisun/internal/statuscode"
)

const (
	// EventTypeKey is the content-query key of an event's type.
	EventTypeKey = "__eventType"

	// RuleDefinedEventType and RuleRetiredEventType change a boundary's rules.
	RuleDefinedEventType = "$RuleDefined"
	RuleRetiredEventType = "$RuleRetired"

	// Function events change the calculations that rules can call.
	FunctionDefinedEventType = "$FunctionDefined"
	FunctionRetiredEventType = "$FunctionRetired"

	// Type events change which fields events must have.
	TypeDefinedEventType = "$TypeDefined"
	TypeRetiredEventType = "$TypeRetired"

	// View events describe a boundary's views. See package views.
	ViewDefinedEventType = "$ViewDefined"
	ViewReadyEventType   = "$ViewReady"
	ViewFailedEventType  = "$ViewFailed"
	ViewRetiredEventType = "$ViewRetired"

	// Reaction events describe the requests that Orisun saves by itself.
	ReactionDefinedEventType = "$ReactionDefined"
	ReactionBlockedEventType = "$ReactionBlocked"
	ReactionRetiredEventType = "$ReactionRetired"

	// Index events describe a boundary's indexes. See package indexing.
	IndexDefinedEventType       = "$IndexDefined"
	IndexReadyEventType         = "$IndexReady"
	IndexFailedEventType        = "$IndexFailed"
	IndexDropRequestedEventType = "$IndexDropRequested"
	IndexDroppedEventType       = "$IndexDropped"
)

// SystemPrefix starts every name that belongs to Orisun: event types, metadata
// fields, and the names and fields of definitions. Callers can use none of them
// unless Orisun gave it a meaning, so a later version can give a meaning to any
// other one without changing what a log already says.
const SystemPrefix = "$"

// systemEventTypes are those that this version knows.
var systemEventTypes = []string{
	RuleDefinedEventType, RuleRetiredEventType, FunctionDefinedEventType, FunctionRetiredEventType,
	TypeDefinedEventType, TypeRetiredEventType,
	ViewDefinedEventType, ViewReadyEventType, ViewFailedEventType, ViewRetiredEventType,
	ReactionDefinedEventType, ReactionBlockedEventType, ReactionRetiredEventType,
	IndexDefinedEventType, IndexReadyEventType, IndexFailedEventType, IndexDropRequestedEventType, IndexDroppedEventType,
	boundaryevents.EventTypeBoundaryCreated, boundaryevents.EventTypeBoundaryActivated, boundaryevents.EventTypeBoundaryFailed,
}

// outcomeEventTypes report what Orisun itself did. Nobody else can know, so
// callers cannot save them.
var outcomeEventTypes = []string{
	ViewReadyEventType, ViewFailedEventType, ReactionBlockedEventType,
	IndexReadyEventType, IndexFailedEventType, IndexDroppedEventType,
	boundaryevents.EventTypeBoundaryCreated, boundaryevents.EventTypeBoundaryActivated, boundaryevents.EventTypeBoundaryFailed,
}

// EarlierSystemEventTypes lists what Orisun itself saved before v0.19.0, in the
// admin boundary. The types of users have no meaning any more. An upgrade finds
// any other type with SystemPrefix only if an application used it.
func EarlierSystemEventTypes() []string {
	return []string{
		boundaryevents.EventTypeBoundaryCreated, boundaryevents.EventTypeBoundaryActivated, boundaryevents.EventTypeBoundaryFailed,
		"$UserCreated", "$UserDeleted", "$UserPasswordChanged", "$RolesChanged",
	}
}

// SystemEventTypes returns the system event types that this version knows.
func SystemEventTypes() []string { return slices.Clone(systemEventTypes) }

// IsSystemEventType reports whether events of this type describe the boundary
// itself. They share the log with application events, but a criterion matches one
// only if it requires that type by name, so application queries never observe
// them by accident. Reads, latest lookups, consistency checks, and rules must all
// apply this in the same way: otherwise a caller could observe one context and be
// judged against another.
func IsSystemEventType(eventType string) bool { return strings.HasPrefix(eventType, SystemPrefix) }

// CheckEventType refuses a system event type that this version does not know.
func CheckEventType(eventType string) error {
	if IsSystemEventType(eventType) && !slices.Contains(systemEventTypes, eventType) {
		return fmt.Errorf("unknown event type %s: types that start with %s belong to Orisun", eventType, SystemPrefix)
	}
	return nil
}

// checkCaller refuses events in which a caller speaks for Orisun. Every way in
// for callers includes it. Orisun saves its own events without it.
func (events PreparedEventBatch) checkCaller() error {
	for i, event := range events {
		if err := event.checkCaller(); err != nil {
			return statuscode.Errorf(statuscode.InvalidArgument, "event %d: %v", i, err)
		}
	}
	return nil
}

func (e PreparedEvent) checkCaller() error {
	if err := CheckEventType(e.EventType); err != nil {
		return err
	}
	if IsSystemEventType(e.EventType) && slices.Contains(outcomeEventTypes, e.EventType) {
		return fmt.Errorf("callers cannot save %s, which reports what Orisun did", e.EventType)
	}
	metadata := strings.TrimLeft(e.MetadataJSON, " \t\r\n")
	if !strings.HasPrefix(metadata, "{") {
		return nil // metadata can be any JSON value, and only an object has fields
	}
	reserved := ""
	err := eventdata.VisitRootMembers(metadata, func(key, _ string) bool {
		if strings.HasPrefix(key, SystemPrefix) {
			reserved = key
		}
		return reserved == ""
	})
	if err == nil && reserved != "" {
		err = fmt.Errorf("metadata field %q: fields that start with %s belong to Orisun", reserved, SystemPrefix)
	}
	return err
}

// RequiresEventType reports whether an encoded criterion matches only events of
// one named type. Any other criterion must exclude system events.
func RequiresEventType(fields map[string]any) bool {
	value, ok := fields[EventTypeKey]
	if !ok {
		return false
	}
	predicates, err := DecodeTagPredicates(value)
	if err != nil {
		return false
	}
	return slices.ContainsFunc(predicates, func(p TagPredicate) bool { return p.Operator == "" || p.Operator == "eq" })
}

// CanHideSystemEventsLate reports whether a query may be run without excluding
// system events, on the condition that it is run again with the exclusion if
// its result contains one. System events are rare, so nearly every query then
// avoids evaluating the exclusion for each event it reads. It does not apply
// once a criterion names a type: a system event may then belong in the result.
func CanHideSystemEventsLate(criteria []map[string]any) bool {
	return !slices.ContainsFunc(criteria, RequiresEventType)
}
