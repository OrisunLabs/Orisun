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

// Change is the effect of one definition on the active rules and functions.
type Change struct {
	eventType string
	name      string
	rule      *Rule
	function  *Function
}

var definitionEventTypes = []string{
	DefinedEventType, RetiredEventType, orisun.FunctionDefinedEventType, orisun.FunctionRetiredEventType,
}

// DefinitionEventTypes lists the events that change a Set.
func DefinitionEventTypes() []string { return slices.Clone(definitionEventTypes) }

// IsDefinition reports whether events of this type change a Set.
func IsDefinition(eventType string) bool {
	return strings.HasPrefix(eventType, "$") && slices.Contains(definitionEventTypes, eventType)
}

// ParseChange reads a definition. The event type must satisfy IsDefinition.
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
	case RetiredEventType:
		change.name, err = parseRetired("rule", data)
	case orisun.FunctionRetiredEventType:
		change.name, err = parseRetired("function", data)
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

// At records where the log holds the change, which facts refer to.
func (c Change) At(position orisun.Position) Change {
	if c.rule != nil {
		rule := *c.rule
		rule.position = position
		c.rule = &rule
	}
	return c
}

// Set is an immutable collection of active rules and the functions they can
// call. The nil Set is empty.
type Set struct {
	byName      map[string]*Rule
	byEventType map[string][]*Rule
	functions   map[string]*Function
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
		functions: make(map[string]*Function), recorded: make(map[string]string),
	}
	if s != nil {
		maps.Copy(next.byName, s.byName)
		maps.Copy(next.functions, s.functions)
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
// whole, so that a function and the rules that use it can change at once.
func (s *Set) check() error {
	if err := s.checkTypes(); err != nil {
		return err
	}
	return s.checkCalls()
}

// checkTypes keeps requests and facts apart: a type is saved by callers or
// recorded by rules, never both.
func (s *Set) checkTypes() error {
	for _, name := range slices.Sorted(maps.Keys(s.byName)) {
		rule := s.byName[name]
		if by, ok := s.recorded[rule.on]; ok {
			return statuscode.Errorf(statuscode.FailedPrecondition, "rule %q cannot answer %s, because rule %q records it", rule.name, rule.on, by)
		}
	}
	return nil
}

func (s *Set) newWork(created string) *work {
	if s == nil {
		return &work{created: created}
	}
	return &work{functions: s.functions, created: created}
}

// For returns the active rules triggered by an event type, ordered by name.
// Callers must not modify the result.
func (s *Set) For(eventType string) []*Rule {
	if s == nil {
		return nil
	}
	return s.byEventType[eventType]
}
