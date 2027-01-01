package orisun

import (
	"slices"
	"strings"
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

// systemEventTypes share the log with application events but describe the
// boundary itself. A criterion matches one only if it requires that type by
// name, so application queries never observe them by accident. Reads, latest
// lookups, consistency checks, and rules must all apply this in the same way:
// otherwise a caller could observe one context and be judged against another.
var systemEventTypes = []string{
	RuleDefinedEventType, RuleRetiredEventType, FunctionDefinedEventType, FunctionRetiredEventType,
	TypeDefinedEventType, TypeRetiredEventType,
	ViewDefinedEventType, ViewReadyEventType, ViewFailedEventType, ViewRetiredEventType,
	ReactionDefinedEventType, ReactionBlockedEventType, ReactionRetiredEventType,
	IndexDefinedEventType, IndexReadyEventType, IndexFailedEventType, IndexDropRequestedEventType, IndexDroppedEventType,
}

// SystemEventTypes returns the event types hidden from unnamed queries.
func SystemEventTypes() []string { return slices.Clone(systemEventTypes) }

// IsSystemEventType reports whether queries must name this type to match it.
func IsSystemEventType(eventType string) bool {
	return strings.HasPrefix(eventType, "$") && slices.Contains(systemEventTypes, eventType)
}

// CanBeSystemEventType reports whether any system event type has this length.
func CanBeSystemEventType(length int) bool {
	return slices.ContainsFunc(systemEventTypes, func(name string) bool { return len(name) == length })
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
