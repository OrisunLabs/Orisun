// Package rules defines the language in which a boundary states its own laws.
//
// A rule is the data of a $RuleDefined event, and judges one type of event:
//
//	on       which event the rule is for
//	each     run once per item of a list in the event, or per group of items
//	find     the earlier events that matter
//	when     whether the rule applies at all
//	require  what must be true
//
// All rules for an event see the log as it was before that event, so their order
// has no meaning. The package owns the language and its evaluation. Storage
// backends look up events.
package rules

import (
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/OrisunLabs/Orisun/internal/eventdata"
	"github.com/OrisunLabs/Orisun/orisun"
	"github.com/goccy/go-json"
)

const (
	// DefinedEventType starts or replaces the rule named in its data.
	DefinedEventType = orisun.RuleDefinedEventType
	// RetiredEventType stops the rule named in its data.
	RetiredEventType = orisun.RuleRetiredEventType

	eventTypeKey   = orisun.EventTypeKey
	dateCreatedKey = "__dateCreated"

	// reference marks a value taken from something the rule has a name for, as
	// in {"$": "account.balance"}.
	reference = "$"
	// requestName is what every rule calls the event being saved, its request.
	requestName = "event"
)

// Rule is a parsed, immutable rule. It is safe for concurrent use.
type Rule struct {
	name string
	on   string
	each *iteration
	// find is ordered so that each lookup follows those it refers to.
	find    []lookup
	when    *expression
	require []requirement
}

// iteration runs a rule for every item of a list in the request, or, if by is
// set, for every group of items with the same value of that field.
type iteration struct {
	name, list, by string
}

// lookup finds the latest event matching any of its patterns.
type lookup struct {
	name     string
	patterns []pattern
}

// requirement is a condition that must hold. Its name explains a refusal.
type requirement struct {
	name      string
	condition expression
}

// pattern is a conjunction of equalities with at most one term per key.
type pattern []term

// term compares key with a literal, or with a field of a named source.
type term struct {
	key    string
	value  string
	source string // if set, value names one of its fields
}

// Name identifies the rule within its boundary.
func (r *Rule) Name() string { return r.name }

// On is the event type that the rule judges.
func (r *Rule) On() string { return r.on }

// Parse reads the data of a $RuleDefined event. It is strict because a rule
// that was misread would silently protect nothing.
func Parse(data string) (*Rule, error) {
	if !json.Valid([]byte(data)) {
		return nil, errors.New("rule is not valid JSON")
	}
	rule := &Rule{}
	err := visitObject(data, func(key, value string) (err error) {
		switch key {
		case "rule":
			rule.name, err = parseName(value)
		case "on":
			rule.on, err = parseName(value)
		case "each":
			rule.each, err = parseEach(value)
		case "find":
			rule.find, err = parseLookups(value)
		case "when":
			var condition expression
			condition, err = parseCondition(value)
			rule.when = &condition
		case "require":
			rule.require, err = parseRequire(value)
		default:
			return fmt.Errorf("unknown field %q", key)
		}
		if err != nil {
			return fmt.Errorf("%s: %w", key, err)
		}
		return nil
	})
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
	case len(r.require) == 0:
		return errors.New("require is required")
	}
	if r.each != nil && slices.ContainsFunc(r.find, func(l lookup) bool { return l.name == r.each.name }) {
		return fmt.Errorf("find: %q already names an item of the list", r.each.name)
	}
	used := make(map[string]bool)
	if err := r.orderLookups(used); err != nil {
		return fmt.Errorf("find: %w", err)
	}
	check := func(e expression) error {
		if e.source == "" {
			return nil
		}
		used[e.source] = true
		return r.checkSource(e.source, e.field, e.operator == opSum)
	}
	if r.when != nil {
		if err := r.when.visit(check); err != nil {
			return fmt.Errorf("when: %w", err)
		}
	}
	for _, requirement := range r.require {
		if err := requirement.condition.visit(check); err != nil {
			return fmt.Errorf("require: %q: %w", requirement.name, err)
		}
	}
	for _, l := range r.find {
		if !used[l.name] {
			return fmt.Errorf("find: %q is never used", l.name)
		}
	}
	return nil
}

// orderLookups puts each lookup after those it refers to, and otherwise keeps
// the written order.
func (r *Rule) orderLookups(used map[string]bool) error {
	remaining := r.find
	ordered := make([]lookup, 0, len(r.find))
	for len(remaining) > 0 {
		next := slices.IndexFunc(remaining, func(l lookup) bool {
			return !l.refersTo(func(source string) bool {
				return slices.ContainsFunc(remaining, func(other lookup) bool { return other.name == source })
			})
		})
		if next < 0 {
			return fmt.Errorf("%q depends on itself", remaining[0].name)
		}
		for _, p := range remaining[next].patterns {
			for _, t := range p {
				if t.source == "" {
					continue
				}
				used[t.source] = true
				if err := r.checkSource(t.source, t.value, false); err != nil {
					return fmt.Errorf("%q: %w", remaining[next].name, err)
				}
			}
		}
		ordered = append(ordered, remaining[next])
		remaining = slices.Concat(remaining[:next], remaining[next+1:])
	}
	r.find = ordered
	return nil
}

func (l lookup) refersTo(any func(source string) bool) bool {
	return slices.ContainsFunc(l.patterns, func(p pattern) bool {
		return slices.ContainsFunc(p, func(t term) bool { return t.source != "" && any(t.source) })
	})
}

// checkSource reports whether the rule can read a field of a named source.
func (r *Rule) checkSource(source, field string, sum bool) error {
	switch {
	case r.each != nil && source == r.each.name:
		switch {
		case sum && r.each.by == "":
			return fmt.Errorf("%s: %q is a single item; add \"by\" to group items", opSum, source)
		case !sum && r.each.by != "" && field != r.each.by:
			return fmt.Errorf("%q is a group, whose items can differ in %q; use %s or its %q field", source, field, opSum, r.each.by)
		case eventdata.IsReservedKey(field):
			return fmt.Errorf("items have no field %q", field)
		}
		return nil
	case sum && source != requestName:
		return fmt.Errorf("%s adds up a list in the event or a group, not %q", opSum, source)
	case source == requestName || slices.ContainsFunc(r.find, func(l lookup) bool { return l.name == source }):
		return nil
	}
	return fmt.Errorf("unknown name %q", source)
}

// validateName checks a name that a rule gives to something it can refer to.
func validateName(name string) error {
	switch {
	case name == "" || strings.ContainsRune(name, '.'):
		return fmt.Errorf("name %q must not be empty or contain a dot", name)
	case name == requestName:
		return fmt.Errorf("%q always names the event being saved", name)
	}
	return nil
}

// splitPath reads "name.field". Fields may contain dots themselves.
func splitPath(raw string) (source, field string, err error) {
	path, err := parseName(raw)
	if err != nil {
		return "", "", err
	}
	source, field, dotted := strings.Cut(path, ".")
	if !dotted || source == "" || field == "" {
		return "", "", fmt.Errorf(`%q must have the form "name.field"`, path)
	}
	return source, field, nil
}

func parseReference(raw string) (source, field string, err error) {
	if source, field, err = splitPath(raw); err != nil {
		return "", "", err
	}
	if field == eventTypeKey || field == dateCreatedKey {
		return source, field, nil
	}
	return source, field, validateField(field)
}

func parseEach(raw string) (*iteration, error) {
	each := &iteration{}
	err := visitObject(raw, func(name, value string) error {
		if each.name != "" {
			return errors.New("must name one list")
		}
		if err := validateName(name); err != nil {
			return err
		}
		each.name = name
		return visitObject(value, func(key, value string) (err error) {
			switch key {
			case "in":
				var source string
				source, each.list, err = splitPath(value)
				// $sum names a list and a field of its items in one path.
				if err == nil && (source != requestName || strings.ContainsRune(each.list, '.')) {
					err = fmt.Errorf("must be a list in the event, such as %q", requestName+".lines")
				}
			case "by":
				if each.by, err = parseName(value); err == nil {
					err = validateField(each.by)
				}
			default:
				return fmt.Errorf("unknown field %q", key)
			}
			if err != nil {
				err = fmt.Errorf("%s: %w", key, err)
			}
			return err
		})
	})
	if err == nil && each.list == "" {
		err = errors.New("in is required")
	}
	return each, err
}

func parseLookups(raw string) ([]lookup, error) {
	var lookups []lookup
	err := visitObject(raw, func(name, value string) error {
		if err := validateName(name); err != nil {
			return err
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

func parseCondition(raw string) (expression, error) {
	condition, err := parseExpression(raw, 0)
	if err == nil && !condition.isCondition() {
		err = errors.New("must be a condition")
	}
	return condition, err
}

func parseRequire(raw string) ([]requirement, error) {
	var requirements []requirement
	err := visitObject(raw, func(name, value string) error {
		if name == "" {
			return errors.New("every condition needs a name")
		}
		condition, err := parseCondition(value)
		if err != nil {
			return fmt.Errorf("%q: %w", name, err)
		}
		requirements = append(requirements, requirement{name: name, condition: condition})
		return nil
	})
	if err == nil && len(requirements) == 0 {
		err = errors.New("must name at least one condition")
	}
	return requirements, err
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
	if key != eventTypeKey && eventdata.IsReservedKey(key) {
		err = errors.New("is reserved")
	} else if strings.HasPrefix(raw, "{") {
		err = visitObject(raw, func(operator, path string) (err error) {
			if operator != reference {
				return fmt.Errorf("unknown operator %q; a lookup compares with a value or {%q: \"name.field\"}", operator, reference)
			}
			parsed.source, parsed.value, err = parseReference(path)
			return err
		})
		if err == nil && parsed.source == "" {
			err = fmt.Errorf("%q is required", reference)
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
		// Most text needs no decoding.
		if text := raw[1 : len(raw)-1]; strings.IndexByte(text, '\\') < 0 && utf8.ValidString(text) && !strings.ContainsRune(text, utf8.RuneError) {
			return text, nil
		}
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
