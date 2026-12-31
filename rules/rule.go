// Package rules defines the language in which a boundary states its own laws.
//
// A rule is the data of a $RuleDefined event. It makes the same kind of
// statement as a CCC observation, about the latest event matching a query, but
// the log supplies it instead of the caller. The package owns the language only:
// storage backends look up positions and decide when rules run.
package rules

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/OrisunLabs/Orisun/internal/eventdata"
	"github.com/OrisunLabs/Orisun/internal/statuscode"
	"github.com/OrisunLabs/Orisun/orisun"
	"github.com/goccy/go-json"
)

const (
	// DefinedEventType starts or replaces the rule named in its data.
	DefinedEventType = orisun.RuleDefinedEventType
	// RetiredEventType stops the rule named in its data.
	RetiredEventType = orisun.RuleRetiredEventType

	// eventReference marks a value taken from the event being saved, as in
	// {"$event": "username"}.
	eventReference = "$event"
)

// Rule is a parsed, immutable rule. It is safe for concurrent use.
type Rule struct {
	name     string
	on       string
	rejectIf bool
	latest   []pattern
	// outcomes holds every combination of a latest criterion and an outcome
	// criterion that one event could satisfy.
	outcomes []pattern
}

// pattern is a conjunction of equalities with at most one term per key.
type pattern []term

// term compares key with a literal, or with a field of the event being saved.
type term struct {
	key       string
	value     string
	fromEvent bool // value names an event field
}

// Name identifies the rule within its boundary.
func (r *Rule) Name() string { return r.name }

// On is the event type that triggers the rule.
func (r *Rule) On() string { return r.on }

// Parse reads the data of a $RuleDefined event. It is strict because a rule
// that was misread would silently protect nothing.
func Parse(data string) (*Rule, error) {
	if !json.Valid([]byte(data)) {
		return nil, errors.New("rule is not valid JSON")
	}
	rule := &Rule{}
	var rejectIf, rejectUnless []pattern
	err := visitObject(data, func(key, value string) (err error) {
		switch key {
		case "rule":
			rule.name, err = parseName(value)
		case "on":
			rule.on, err = parseName(value)
		case "latest":
			rule.latest, err = parsePatterns(value)
		case "reject_if":
			rejectIf, err = parsePatterns(value)
		case "reject_unless":
			rejectUnless, err = parsePatterns(value)
		default:
			return fmt.Errorf("unknown field %q", key)
		}
		if err != nil {
			return fmt.Errorf("%s: %w", key, err)
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("invalid rule: %w", err)
	}
	switch {
	case rule.name == "":
		return nil, errors.New("invalid rule: rule is required")
	case rule.on == "":
		return nil, errors.New("invalid rule: on is required")
	case rule.latest == nil:
		return nil, errors.New("invalid rule: latest is required")
	case (rejectIf == nil) == (rejectUnless == nil):
		return nil, errors.New("invalid rule: exactly one of reject_if and reject_unless is required")
	}
	rule.rejectIf = rejectIf != nil
	for _, context := range rule.latest {
		for _, outcome := range append(rejectIf, rejectUnless...) {
			if combined, ok := combine(context, outcome); ok {
				rule.outcomes = append(rule.outcomes, combined)
			}
		}
	}
	if rule.rejectIf && len(rule.outcomes) == 0 {
		return nil, errors.New("invalid rule: no event matching latest can satisfy reject_if")
	}
	return rule, nil
}

// combine joins two conjunctions. It reports false when their literals
// contradict, because no event can then satisfy both.
func combine(a, b pattern) (pattern, bool) {
	combined := append(pattern(nil), a...)
next:
	for _, added := range b {
		for _, existing := range a {
			if existing.key != added.key {
				continue
			}
			if existing == added {
				continue next
			}
			if !existing.fromEvent && !added.fromEvent {
				return nil, false
			}
		}
		combined = append(combined, added)
	}
	return combined, true
}

func parsePatterns(raw string) ([]pattern, error) {
	var items []json.RawMessage
	if !strings.HasPrefix(raw, "[") {
		return nil, errors.New("must be an array of criteria")
	}
	if err := json.Unmarshal([]byte(raw), &items); err != nil {
		return nil, err
	}
	if len(items) == 0 {
		return nil, errors.New("must contain at least one criterion")
	}
	patterns := make([]pattern, len(items))
	for i, item := range items {
		err := visitObject(string(item), func(key, value string) error {
			parsed, err := parseTerm(key, value)
			patterns[i] = append(patterns[i], parsed)
			return err
		})
		if err != nil {
			return nil, fmt.Errorf("criterion %d: %w", i, err)
		}
		if len(patterns[i]) == 0 {
			return nil, fmt.Errorf("criterion %d has no fields", i)
		}
	}
	return patterns, nil
}

func parseTerm(key, raw string) (term, error) {
	parsed := term{key: key}
	var err error
	if strings.HasPrefix(raw, "{") {
		parsed.fromEvent = true
		err = visitObject(raw, func(reference, field string) error {
			if reference != eventReference {
				return fmt.Errorf("unknown reference %q", reference)
			}
			var err error
			parsed.value, err = parseName(field)
			return err
		})
		if err == nil && parsed.value == "" {
			err = fmt.Errorf("%s is required", eventReference)
		}
		// Event data cannot hold these names, so the rule could never be bound.
		if err == nil && eventdata.IsReservedKey(parsed.value) {
			err = fmt.Errorf("%s cannot name reserved field %q", eventReference, parsed.value)
		}
	} else {
		parsed.value, err = scalarText(raw)
	}
	if err == nil {
		err = orisun.ValidateTag(key, parsed.value, "")
	}
	if err != nil {
		return term{}, fmt.Errorf("field %q: %w", key, err)
	}
	return parsed, nil
}

func parseName(raw string) (string, error) {
	if !strings.HasPrefix(raw, `"`) {
		return "", errors.New("must be a string")
	}
	name, err := scalarText(raw)
	if err == nil && name == "" {
		err = errors.New("cannot be empty")
	}
	return name, err
}

// visitObject visits an object's members and refuses repeated keys, on which
// JSON readers disagree.
func visitObject(raw string, visit func(key, value string) error) error {
	if !strings.HasPrefix(strings.TrimLeft(raw, " \t\r\n"), "{") {
		return errors.New("must be an object")
	}
	seen := make(map[string]struct{})
	var visitErr error
	err := eventdata.VisitRootMembers(raw, func(key, value string) bool {
		if _, repeated := seen[key]; repeated {
			visitErr = fmt.Errorf("field %q is repeated", key)
			return false
		}
		seen[key] = struct{}{}
		visitErr = visit(key, value)
		return visitErr == nil
	})
	if err != nil {
		return err
	}
	return visitErr
}

// scalarText renders a JSON scalar as the text that content queries compare. It
// refuses values that backends store or render differently, such as 1e2: bound
// into a query, they might not match the very event they came from.
func scalarText(raw string) (string, error) {
	switch raw[0] {
	case '"':
		var text string
		if err := json.Unmarshal([]byte(raw), &text); err != nil {
			return "", err
		}
		// Decoding also yields U+FFFD for text that is not valid Unicode.
		if !utf8.ValidString(raw) || strings.ContainsRune(text, utf8.RuneError) || strings.ContainsRune(text, 0) {
			return "", errors.New("text must be valid Unicode without NUL or U+FFFD")
		}
		return text, nil
	case 't', 'f':
		return raw, nil
	case 'n':
		return "", errors.New("null never equals anything")
	case '{', '[':
		return "", errors.New("must be a string, boolean, or integer")
	}
	number, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || strconv.FormatInt(number, 10) != raw {
		return "", fmt.Errorf("number %s must be a plain 64-bit integer; use a string for other numbers", raw)
	}
	return raw, nil
}

// violation is the error for an event that a rule does not allow. It differs
// from a stale CCC observation, which asks the caller to reload and decide again.
func (r *Rule) violation(reason string) error {
	return statuscode.WithReason(statuscode.FailedPrecondition, statuscode.ReasonRuleViolation,
		map[string]string{"rule": r.name, "event_type": r.on},
		fmt.Sprintf("rule %q rejected %s: %s", r.name, r.on, reason))
}
