package rules

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/OrisunLabs/Orisun/internal/statuscode"
	"github.com/OrisunLabs/Orisun/orisun"
	"github.com/goccy/go-json"
)

// Change is the effect of one definition on a Set.
type Change struct {
	eventType string
	name      string
	rule      *Rule
	function  *Function
	typed     *Type
	view      *View
	reaction  *Reaction
}

var definitionEventTypes = []string{
	DefinedEventType, RetiredEventType, orisun.FunctionDefinedEventType, orisun.FunctionRetiredEventType,
	orisun.TypeDefinedEventType, orisun.TypeRetiredEventType,
	orisun.ViewDefinedEventType, orisun.ViewRetiredEventType,
	orisun.ReactionDefinedEventType, orisun.ReactionRetiredEventType,
}

// DefinitionEventTypes lists the events that change a Set.
func DefinitionEventTypes() []string { return slices.Clone(definitionEventTypes) }

// IsDefinition reports whether events of this type have to be read by ParseChange
// before they are saved.
func IsDefinition(eventType string) bool {
	return strings.HasPrefix(eventType, "$") && slices.Contains(definitionEventTypes, eventType)
}

// definesCode reports whether events of this type hold expressions.
func definesCode(eventType string) bool {
	return IsDefinition(eventType) && strings.HasSuffix(eventType, "Defined")
}

// ParseNewChange reads a definition that is about to be saved. What it refuses
// beyond ParseChange does not affect definitions that a log already holds, so a
// check that a later version adds belongs here.
func ParseNewChange(eventType, data string) (Change, error) {
	change, err := ParseChange(eventType, data)
	if err == nil && strings.HasPrefix(change.name, orisun.SystemPrefix) {
		err = fmt.Errorf("%s: the name %q is not allowed, because %w", eventType, change.name, errSystemName)
	}
	return change, err
}

// ParseChange reads a definition from a log. The event type must satisfy
// IsDefinition. It must accept everything that any earlier version saved:
// otherwise an upgrade would stop the boundary from saving at all.
func ParseChange(eventType, data string) (Change, error) {
	change := Change{eventType: eventType}
	var err error
	switch eventType {
	case DefinedEventType:
		if change.rule, err = Parse(data); err == nil {
			change.name = change.rule.name
		}
	case orisun.FunctionDefinedEventType:
		if change.function, err = ParseFunction(data); err == nil {
			change.name = change.function.name
		}
	case orisun.TypeDefinedEventType:
		if change.typed, err = ParseType(data); err == nil {
			change.name = change.typed.name
		}
	case orisun.ViewDefinedEventType:
		if change.view, err = ParseView(data); err == nil {
			change.name = change.view.name
		}
	case orisun.ReactionDefinedEventType:
		if change.reaction, err = ParseReaction(data); err == nil {
			change.name = change.reaction.name
		}
	case orisun.ViewRetiredEventType:
		change.name, err = parseRetired("view", data)
	case orisun.ReactionRetiredEventType:
		change.name, err = parseRetired("reaction", data)
	case RetiredEventType:
		change.name, err = parseRetired("rule", data)
	case orisun.FunctionRetiredEventType:
		change.name, err = parseRetired("function", data)
	case orisun.TypeRetiredEventType:
		change.name, err = parseRetired("type", data)
	default:
		err = fmt.Errorf("%s defines nothing", eventType)
	}
	return change, err
}

// parseRetired reads only the name, so callers may record why a definition
// ended.
func parseRetired(what, data string) (name string, err error) {
	if !json.Valid([]byte(data)) {
		return "", fmt.Errorf("%s retirement is not valid JSON", what)
	}
	err = visitObject(data, func(key, value string) (err error) {
		if key == what {
			name, err = parseName(value)
		}
		return err
	})
	if err == nil && name == "" {
		err = errors.New(what + " is required")
	}
	if err != nil {
		return "", fmt.Errorf("invalid %s retirement: %w", what, err)
	}
	return name, nil
}

// Name is what the change defines or retires.
func (c Change) Name() string { return c.name }

// At records where the log holds the change, which facts and reactions refer to.
func (c Change) At(position orisun.Position) Change {
	if c.rule != nil {
		rule := *c.rule
		rule.position = position
		c.rule = &rule
	}
	if c.reaction != nil {
		reaction := *c.reaction
		reaction.position = position
		c.reaction = &reaction
	}
	return c
}

// Set is an immutable collection of active rules, the functions they can call,
// the types of events, and the views and reactions that depend on them. The nil
// Set is empty.
type Set struct {
	byName      map[string]*Rule
	byEventType map[string][]*Rule
	functions   map[string]*Function
	types       map[string]*Type
	views       map[string]*View
	reactions   map[string]*Reaction
	// recorded maps each type that a rule was ever defined to record to that
	// rule. It outlives the rule: otherwise retiring the rule that records
	// credits would let callers save credits.
	recorded map[string]string
}

// With returns the set after the changes, in log order. The last change to a
// name wins.
func (s *Set) With(changes ...Change) *Set {
	next := &Set{
		byName: make(map[string]*Rule), byEventType: make(map[string][]*Rule),
		functions: make(map[string]*Function), types: make(map[string]*Type),
		views: make(map[string]*View), reactions: make(map[string]*Reaction), recorded: make(map[string]string),
	}
	if s != nil {
		maps.Copy(next.byName, s.byName)
		maps.Copy(next.functions, s.functions)
		maps.Copy(next.types, s.types)
		maps.Copy(next.views, s.views)
		maps.Copy(next.reactions, s.reactions)
		maps.Copy(next.recorded, s.recorded)
	}
	for _, change := range changes {
		switch change.eventType {
		case DefinedEventType:
			next.byName[change.name] = change.rule
			for _, fact := range change.rule.record {
				if _, known := next.recorded[fact.eventType]; !known {
					next.recorded[fact.eventType] = change.name
				}
			}
		case RetiredEventType:
			delete(next.byName, change.name)
		case orisun.FunctionDefinedEventType:
			next.functions[change.name] = change.function
		case orisun.FunctionRetiredEventType:
			delete(next.functions, change.name)
		case orisun.TypeDefinedEventType:
			next.types[change.name] = change.typed
		case orisun.TypeRetiredEventType:
			delete(next.types, change.name)
		case orisun.ViewDefinedEventType:
			next.views[change.name] = change.view
		case orisun.ViewRetiredEventType:
			delete(next.views, change.name)
		case orisun.ReactionDefinedEventType:
			next.reactions[change.name] = change.reaction
		case orisun.ReactionRetiredEventType:
			delete(next.reactions, change.name)
		}
	}
	for _, rule := range next.byName {
		next.byEventType[rule.on] = append(next.byEventType[rule.on], rule)
	}
	// Order has no effect on the outcome. A fixed one makes the reported
	// violation and the order of facts repeatable.
	for _, active := range next.byEventType {
		slices.SortFunc(active, func(a, b *Rule) int { return strings.Compare(a.name, b.name) })
	}
	return next
}

// check refuses definitions that do not fit together. Saves are checked as a
// whole, so that a function or type and the rules that use it can change at once.
// It covers definitions that were saved long ago, too, because a new one can break
// them. A check that a later version adds must not refuse those that fitted
// together before.
func (s *Set) check() error {
	if err := s.checkSenders(); err != nil {
		return err
	}
	if err := s.checkCalls(); err != nil {
		return err
	}
	if err := s.checkShapes(); err != nil {
		return err
	}
	return s.checkReactions()
}

// checkSenders keeps requests and facts apart: a type is saved by callers or
// recorded by rules, never both. Definitions that rules took over must remain
// possible.
func (s *Set) checkSenders() error {
	for _, name := range slices.Sorted(maps.Keys(s.byName)) {
		rule := s.byName[name]
		if by, ok := s.recorded[rule.on]; ok {
			return statuscode.Errorf(statuscode.FailedPrecondition, "rule %q cannot answer %s, because rule %q records it", rule.name, rule.on, by)
		}
	}
	for _, eventType := range slices.Sorted(maps.Keys(s.recorded)) {
		if !IsDefinition(eventType) {
			continue
		}
		if !slices.ContainsFunc(slices.Collect(maps.Values(s.byName)), func(rule *Rule) bool { return rule.records(eventType) }) {
			return statuscode.Errorf(statuscode.FailedPrecondition,
				"no rule would record %s any more, and callers cannot save it since rule %q took it over, so nobody ever could again", eventType, s.recorded[eventType])
		}
	}
	return nil
}

func (s *Set) newWork(created string) *work {
	if s == nil {
		return &work{created: created}
	}
	return &work{functions: s.functions, types: s.types, created: created}
}

// For returns the active rules triggered by an event type, ordered by name.
// Callers must not modify the result.
func (s *Set) For(eventType string) []*Rule {
	if s == nil {
		return nil
	}
	return s.byEventType[eventType]
}
