package rules

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/OrisunLabs/Orisun/orisun"
	"github.com/goccy/go-json"
)

// Change is the effect of one rule event on the active rules.
type Change struct {
	name string
	rule *Rule // nil retires the rule
}

// IsRuleEvent reports whether an event of this type changes the active rules.
func IsRuleEvent(eventType string) bool {
	return eventType == DefinedEventType || eventType == RetiredEventType
}

// ParseChange reads a rule event. The event type must satisfy IsRuleEvent.
func ParseChange(eventType, data string) (Change, error) {
	if eventType == DefinedEventType {
		rule, err := Parse(data)
		if err != nil {
			return Change{}, err
		}
		return Change{name: rule.name, rule: rule}, nil
	}
	name, err := parseRetired(data)
	return Change{name: name}, err
}

// parseRetired reads only the name, so callers may record why a rule ended.
func parseRetired(data string) (name string, err error) {
	if !json.Valid([]byte(data)) {
		return "", errors.New("rule retirement is not valid JSON")
	}
	err = visitObject(data, func(key, value string) (err error) {
		if key == "rule" {
			name, err = parseName(value)
		}
		return err
	})
	if err == nil && name == "" {
		err = errors.New("rule is required")
	}
	if err != nil {
		return "", fmt.Errorf("invalid rule retirement: %w", err)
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

// Set is an immutable collection of active rules. The nil Set is empty.
type Set struct {
	byName      map[string]*Rule
	byEventType map[string][]*Rule
	// recorded maps each type that a rule was ever defined to record to that
	// rule. It outlives the rule: otherwise retiring the rule that records
	// credits would let callers save credits.
	recorded map[string]string
}

// With returns the set after the changes, in log order. The last change to a
// name wins.
func (s *Set) With(changes ...Change) *Set {
	next := &Set{byName: make(map[string]*Rule), byEventType: make(map[string][]*Rule), recorded: make(map[string]string)}
	if s != nil {
		maps.Copy(next.byName, s.byName)
		maps.Copy(next.recorded, s.recorded)
	}
	for _, change := range changes {
		if change.rule == nil {
			delete(next.byName, change.name)
		} else {
			next.byName[change.name] = change.rule
			for _, fact := range change.rule.record {
				if _, known := next.recorded[fact.eventType]; !known {
					next.recorded[fact.eventType] = change.name
				}
			}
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

// For returns the active rules triggered by an event type, ordered by name.
// Callers must not modify the result.
func (s *Set) For(eventType string) []*Rule {
	if s == nil {
		return nil
	}
	return s.byEventType[eventType]
}
