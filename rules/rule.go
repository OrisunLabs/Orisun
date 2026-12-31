// Package rules defines the language in which a boundary states its own laws.
//
// A rule is the data of a $RuleDefined event. It says what is true about events
// of one type: which earlier events matter (latest), which fields follow from
// them (compute), what must hold (require), and which events happen with them
// (emit). The package owns the language only: storage backends look up events and
// decide when rules run.
package rules

import (
	"errors"
	"fmt"
	"slices"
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
	// latestReference marks a value taken from a found event, as in
	// {"$latest": "course.capacity"}.
	latestReference = "$latest"
)

// Rule is a parsed, immutable rule. It is safe for concurrent use.
type Rule struct {
	name    string
	on      string
	latest  []lookup
	compute []computation
	require []expression
	emit    []emission
	// onlyEmittedBy names the one rule whose emitted events are allowed. Empty
	// allows events from callers and from every rule.
	onlyEmittedBy string
	// position is where the log defines the rule, once a backend has said so.
	position orisun.Position
}

// lookup finds the latest event matching any of its patterns.
type lookup struct {
	name     string
	patterns []pattern
}

// computation fills one field of the event being saved.
type computation struct {
	field string
	value expression
}

// emission describes one event that is stored together with the judged event.
type emission struct {
	eventType string
	fields    []computation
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

// Position is where the log defines the rule.
func (r *Rule) Position() orisun.Position { return r.position }

// Parse reads the data of a $RuleDefined event. It is strict because a rule
// that was misread would silently protect nothing.
func Parse(data string) (*Rule, error) {
	if !json.Valid([]byte(data)) {
		return nil, errors.New("rule is not valid JSON")
	}
	rule := &Rule{}
	var compute, require, emit string
	err := visitObject(data, func(key, value string) (err error) {
		switch key {
		case "rule":
			rule.name, err = parseName(value)
		case "on":
			rule.on, err = parseName(value)
		case "latest":
			rule.latest, err = parseLookups(value)
		// Expressions refer to lookups, which can be written after them.
		case "compute":
			compute = value
		case "require":
			require = value
		case "emit":
			emit = value
		case "only_emitted_by":
			rule.onlyEmittedBy, err = parseName(value)
		default:
			return fmt.Errorf("unknown field %q", key)
		}
		if err != nil {
			return fmt.Errorf("%s: %w", key, err)
		}
		return nil
	})
	if err == nil && compute != "" {
		if rule.compute, err = parseCompute(compute); err != nil {
			err = fmt.Errorf("compute: %w", err)
		}
	}
	if err == nil && require != "" {
		if rule.require, err = parseRequire(require); err != nil {
			err = fmt.Errorf("require: %w", err)
		}
	}
	if err == nil && emit != "" {
		if rule.emit, err = parseEmit(emit); err != nil {
			err = fmt.Errorf("emit: %w", err)
		}
	}
	if err == nil {
		err = rule.validate()
	}
	if err != nil {
		return nil, fmt.Errorf("invalid rule: %w", err)
	}
	return rule, nil
}

func (r *Rule) validate() error {
	switch {
	case r.name == "":
		return errors.New("rule is required")
	case r.on == "":
		return errors.New("on is required")
	case len(r.compute) == 0 && len(r.require) == 0 && len(r.emit) == 0 && r.onlyEmittedBy == "":
		return errors.New("compute, require, emit, or only_emitted_by is required")
	case len(r.compute) > 0 && orisun.IsSystemEventType(r.on):
		// Orisun reads these events strictly, and before rules judge them.
		return fmt.Errorf("compute cannot change %s events", r.on)
	}
	computed := func(field string) bool {
		return slices.ContainsFunc(r.compute, func(c computation) bool { return c.field == field })
	}
	for _, l := range r.latest {
		for _, p := range l.patterns {
			for _, t := range p {
				if t.fromEvent && computed(t.value) {
					return fmt.Errorf("latest: %q uses field %q, which this rule computes from what it finds", l.name, t.value)
				}
			}
		}
	}
	used := make(map[string]bool)
	check := func(e expression) error {
		if e.operator != latestReference {
			return nil
		}
		if !slices.ContainsFunc(r.latest, func(l lookup) bool { return l.name == e.lookup }) {
			return fmt.Errorf("%s names unknown lookup %q", latestReference, e.lookup)
		}
		used[e.lookup] = true
		return nil
	}
	for _, c := range r.compute {
		err := c.value.visit(func(e expression) error {
			if e.operator == eventReference && computed(e.field) {
				return fmt.Errorf("compute: %q depends on computed field %q", c.field, e.field)
			}
			return check(e)
		})
		if err != nil {
			return err
		}
	}
	for _, condition := range r.require {
		if err := condition.visit(check); err != nil {
			return err
		}
	}
	for _, e := range r.emit {
		for _, field := range e.fields {
			if err := field.value.visit(check); err != nil {
				return err
			}
		}
	}
	for _, l := range r.latest {
		if !used[l.name] {
			return fmt.Errorf("latest: %q is never used", l.name)
		}
	}
	return nil
}

func parseLookups(raw string) ([]lookup, error) {
	var lookups []lookup
	err := visitObject(raw, func(name, value string) error {
		if name == "" || strings.Contains(name, ".") {
			return fmt.Errorf("name %q must not be empty or contain a dot", name)
		}
		patterns, err := parsePatterns(value)
		if err != nil {
			return fmt.Errorf("%q: %w", name, err)
		}
		lookups = append(lookups, lookup{name: name, patterns: patterns})
		return nil
	})
	if err == nil && len(lookups) == 0 {
		err = errors.New("must name at least one lookup")
	}
	return lookups, err
}

func parseCompute(raw string) ([]computation, error) {
	var computations []computation
	err := visitObject(raw, func(field, value string) error {
		parsed, err := parseComputation(field, value)
		computations = append(computations, parsed)
		return err
	})
	if err == nil && len(computations) == 0 {
		err = errors.New("must name at least one field")
	}
	return computations, err
}

func parseComputation(field, raw string) (computation, error) {
	if err := validateField(field); err != nil {
		return computation{}, err
	}
	value, err := parseExpression(raw, 0)
	if err == nil && value.isCondition() {
		err = errors.New("must be a value, not a condition")
	}
	if err != nil {
		err = fmt.Errorf("field %q: %w", field, err)
	}
	return computation{field: field, value: value}, err
}

func parseEmit(raw string) ([]emission, error) {
	items, err := parseArray(raw)
	if err != nil {
		return nil, err
	}
	emissions := make([]emission, len(items))
	for i, item := range items {
		e := &emissions[i]
		err := visitObject(string(item), func(field, value string) (err error) {
			// The type is a constant, so that a save's size and the rules that
			// apply to it never depend on data.
			if field == eventTypeKey {
				if e.eventType, err = parseName(value); err == nil && strings.HasPrefix(e.eventType, "$") {
					err = fmt.Errorf("cannot emit %s: types that start with $ belong to Orisun", e.eventType)
				}
				return err
			}
			parsed, err := parseComputation(field, value)
			e.fields = append(e.fields, parsed)
			return err
		})
		if err == nil && e.eventType == "" {
			err = fmt.Errorf("%s is required", eventTypeKey)
		}
		if err != nil {
			return nil, fmt.Errorf("event %d: %w", i+1, err)
		}
	}
	return emissions, nil
}

func parseRequire(raw string) ([]expression, error) {
	items, err := parseArray(raw)
	if err != nil {
		return nil, err
	}
	conditions := make([]expression, len(items))
	for i, item := range items {
		if conditions[i], err = parseExpression(string(item), 0); err == nil && !conditions[i].isCondition() {
			err = errors.New("must be a condition")
		}
		if err != nil {
			return nil, fmt.Errorf("requirement %d: %w", i+1, err)
		}
	}
	return conditions, nil
}

// validateField refuses names that application data cannot hold.
func validateField(field string) error {
	if eventdata.IsReservedKey(field) {
		return fmt.Errorf("field %q is reserved", field)
	}
	return orisun.ValidateTag(field, "", "")
}

func parseArray(raw string) ([]json.RawMessage, error) {
	var items []json.RawMessage
	if !strings.HasPrefix(raw, "[") {
		return nil, errors.New("must be an array")
	}
	if err := json.Unmarshal([]byte(raw), &items); err != nil {
		return nil, err
	}
	if len(items) == 0 {
		return nil, errors.New("must not be empty")
	}
	return items, nil
}

func parsePatterns(raw string) ([]pattern, error) {
	items, err := parseArray(raw)
	if err != nil {
		return nil, err
	}
	var patterns []pattern
	for i, item := range items {
		var terms pattern
		var eventTypes []string
		err := visitObject(string(item), func(key, value string) (err error) {
			if key == eventTypeKey && strings.HasPrefix(value, "[") {
				if eventTypes, err = parseNames(value); err != nil {
					err = fmt.Errorf("field %q: %w", key, err)
				}
				return err
			}
			parsed, err := parseTerm(key, value)
			terms = append(terms, parsed)
			return err
		})
		if err != nil {
			return nil, fmt.Errorf("criterion %d: %w", i, err)
		}
		// A list of types stands for one criterion per type.
		for _, eventType := range eventTypes {
			patterns = append(patterns, append(pattern{{key: eventTypeKey, value: eventType}}, terms...))
		}
		if len(eventTypes) > 0 {
			continue
		}
		if len(terms) == 0 {
			return nil, fmt.Errorf("criterion %d has no fields", i)
		}
		patterns = append(patterns, terms)
	}
	return patterns, nil
}

func parseNames(raw string) ([]string, error) {
	items, err := parseArray(raw)
	if err != nil {
		return nil, err
	}
	names := make([]string, len(items))
	for i, item := range items {
		if names[i], err = parseName(string(item)); err != nil {
			return nil, err
		}
		if slices.Contains(names[:i], names[i]) {
			return nil, fmt.Errorf("%q is repeated", names[i])
		}
	}
	return names, nil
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
