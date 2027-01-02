// Package rules defines the language in which a boundary states its own laws.
//
// Callers save requests, and rules record facts. A rule is the data of a
// $RuleDefined event, and answers one type of request:
//
//	on       which request the rule is for
//	id       the field that makes a repeated request the same request
//	each     run once per item of a list in the request, or per group of items
//	find     the earlier events that matter
//	let      named steps of a calculation
//	when     whether the rule applies at all
//	require  what must be true
//	record   the facts that follow
//	takes_over  the types of definitions that it records, which ends saving
//	         them directly
//
// A rule can call functions, which a $FunctionDefined event defines. The type of an
// event, which a $TypeDefined event defines, says which fields it has.
//
// Rules never see what other rules record for the same request, so their order
// has no meaning. The package owns the language and its evaluation. Storage
// backends look up events and store the result.
package rules

import (
	"cmp"
	"errors"
	"fmt"
	"maps"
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

	// requestName is what every rule calls the request.
	requestName = "event"
)

// Rule is a parsed, immutable rule. It is safe for concurrent use.
type Rule struct {
	name string
	on   string
	// id is empty if repeated requests are different requests.
	id string
	// identityTerms finds an earlier request with the same id.
	identityTerms pattern
	each          *iteration
	// find is ordered so that each lookup follows those it refers to.
	find    []lookup
	let     map[string]*expression
	when    *expression
	require []requirement
	record  []recording
	// takesOver confirms which definitions the rule records.
	takesOver []string
	// rows is set for a handler of a view, which also knows the row it changes.
	rows []assignment
	// position is where the log defines the rule, once a backend has said so.
	position orisun.Position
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

// recording describes one fact.
type recording struct {
	eventType string
	fields    []assignment
	// whole gives all fields at once. Only a definition can have it, because its
	// fields cannot be known beforehand.
	whole *expression
}

type assignment struct {
	field string
	value expression
}

// pattern is a conjunction of comparisons.
type pattern []term

// term compares a field with a literal, or with what an expression gives.
type term struct {
	key string
	// operator is that of a query tag. Empty means equal.
	operator string
	literal  string
	value    *expression // nil for a literal
	// fromLookup is set if the value depends on what another lookup finds.
	fromLookup bool
}

// Name identifies the rule within its boundary.
func (r *Rule) Name() string { return r.name }

// On is the event type that the rule answers.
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
	err := visitObject(data, func(key, value string) (err error) {
		switch key {
		case "rule":
			rule.name, err = parseName(value)
		case "on":
			rule.on, err = parseEventType(value)
		case "id":
			if rule.id, err = parseName(value); err == nil {
				err = validateField(rule.id)
			}
		case "each":
			rule.each, err = parseEach(value)
		case "find":
			rule.find, err = parseLookups(value)
		case "let":
			rule.let, err = parseSteps(value)
		case "when":
			var condition expression
			condition, err = parseCondition(value)
			rule.when = &condition
		case "require":
			rule.require, err = parseRequire(value)
		case "record":
			rule.record, err = parseRecord(value)
		case "takes_over":
			rule.takesOver, err = parseNames(value)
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
	if rule.id != "" {
		rule.identityTerms = pattern{{key: eventTypeKey, literal: rule.on},
			{key: rule.id, value: &expression{operator: reference, gives: kindSingle, source: requestName, path: []string{rule.id}}}}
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
	case len(r.require) == 0 && len(r.record) == 0 && (r.id == "" || r.when != nil || r.each != nil):
		return errors.New("require or record is required")
	}
	for _, fact := range r.record {
		if fact.eventType == r.on {
			return fmt.Errorf("record: %s is the request itself; callers send it, and rules record other types", r.on)
		}
	}
	if err := r.checkTakesOver(); err != nil {
		return err
	}
	if err := r.checkQuoted(); err != nil {
		return err
	}
	return r.checkNames()
}

// checkTakesOver wants to be told that definitions are taken over, because
// that cannot be undone: callers can never again save a type that a rule was
// defined to record.
func (r *Rule) checkTakesOver() error {
	for _, fact := range r.record {
		if IsDefinition(fact.eventType) && !slices.Contains(r.takesOver, fact.eventType) {
			return fmt.Errorf("record: nobody can save %s directly once a rule records it, and this is permanent; takes_over has to name it", fact.eventType)
		}
	}
	for _, eventType := range r.takesOver {
		if !IsDefinition(eventType) || !r.records(eventType) {
			return fmt.Errorf("takes_over: %s is not a definition that the rule records", eventType)
		}
	}
	return nil
}

// checkQuoted refuses a definition that the rule writes as an ordinary object.
// The rule would work out the conditions in it while it runs, and record their
// results, such as true, in place of them.
func (r *Rule) checkQuoted() error {
	var check func(e *expression, seen []string) error
	check = func(e *expression, seen []string) error {
		results := []*expression{}
		switch e.operator {
		case opObject:
			if !e.quoted {
				return fmt.Errorf("the definition has to be in %s, or the rule would work out its expressions now", opQuote)
			}
		case opIf:
			results = append(results, &e.operands[1], &e.operands[2])
		case opDefault:
			results = append(results, &e.operands[0], &e.operands[1])
		case opLet:
			results = append(results, &e.operands[len(e.names)])
		case "$merge":
			results = append(results, &e.operands[0], &e.operands[1])
		case "$set":
			results = append(results, &e.operands[0])
		case reference:
			if step := r.let[e.source]; step != nil && !e.local && len(e.path) == 0 && !slices.Contains(seen, e.source) {
				seen = append(seen, e.source)
				results = append(results, step)
			}
		}
		for _, result := range results {
			if err := check(result, seen); err != nil {
				return err
			}
		}
		return nil
	}
	for _, fact := range r.record {
		if fact.whole != nil && definesCode(fact.eventType) {
			if err := check(fact.whole, nil); err != nil {
				return fmt.Errorf("record: %s: %w", fact.eventType, err)
			}
		}
	}
	return nil
}

func (r *Rule) records(eventType string) bool {
	return slices.ContainsFunc(r.record, func(fact recording) bool { return fact.eventType == eventType })
}

// visitExpressions visits everything that the rule evaluates. Errors say where.
func (r *Rule) visitExpressions(visit func(*expression) error) error {
	for _, l := range r.find {
		for _, p := range l.patterns {
			for _, t := range p {
				if t.value == nil {
					continue
				}
				if err := t.value.visit(visit); err != nil {
					return fmt.Errorf("find: %q: %w", l.name, err)
				}
			}
		}
	}
	for _, name := range slices.Sorted(maps.Keys(r.let)) {
		if err := r.let[name].visit(visit); err != nil {
			return fmt.Errorf("let: %q: %w", name, err)
		}
	}
	if r.when != nil {
		if err := r.when.visit(visit); err != nil {
			return fmt.Errorf("when: %w", err)
		}
	}
	for i := range r.require {
		if err := r.require[i].condition.visit(visit); err != nil {
			return fmt.Errorf("require: %q: %w", r.require[i].name, err)
		}
	}
	for i := range r.rows {
		if err := r.rows[i].value.visit(visit); err != nil {
			return fmt.Errorf("rows: field %q: %w", r.rows[i].field, err)
		}
	}
	for _, fact := range r.record {
		if fact.whole != nil {
			if err := fact.whole.visit(visit); err != nil {
				return fmt.Errorf("record: %s: %w", fact.eventType, err)
			}
		}
		for i := range fact.fields {
			if err := fact.fields[i].value.visit(visit); err != nil {
				return fmt.Errorf("record: %s: %w", fact.eventType, err)
			}
		}
	}
	return nil
}

// checkNames checks every use of a name, then puts lookups in an order in which
// they can run.
func (r *Rule) checkNames() error {
	names := make([]string, 0, len(r.find)+len(r.let))
	for _, l := range r.find {
		names = append(names, l.name)
	}
	names = append(names, slices.Sorted(maps.Keys(r.let))...)
	taken := map[string]bool{requestName: true, rowName: r.rows != nil}
	if r.each != nil {
		if taken[r.each.name] {
			return fmt.Errorf("%q names two things", r.each.name)
		}
		taken[r.each.name] = true
	}
	for _, name := range names {
		if taken[name] {
			return fmt.Errorf("%q names two things", name)
		}
		taken[name] = true
	}
	used := make(map[string]bool)
	err := r.visitExpressions(func(e *expression) error {
		if e.operator == opLet || e.operator == opFold {
			for _, name := range e.names {
				if taken[name] {
					return fmt.Errorf("%q names two things", name)
				}
			}
		}
		if e.source == "" || e.local {
			return nil
		}
		used[e.source] = true
		return r.checkReference(e)
	})
	if err != nil {
		return err
	}
	for _, name := range names {
		if !used[name] {
			return fmt.Errorf("%q is never used", name)
		}
	}

	uses := make([][]int, len(names))
	newIDs := make([]bool, len(names))
	usesOf := func(e *expression) (used []int, newID bool) {
		_ = e.visit(func(e *expression) error {
			newID = newID || e.operator == opNewID
			if i := slices.Index(names, e.source); i >= 0 && !e.local {
				used = append(used, i)
			}
			return nil
		})
		return used, newID
	}
	for i, l := range r.find {
		for _, p := range l.patterns {
			for _, t := range p {
				if t.value != nil {
					used, _ := usesOf(t.value)
					uses[i] = append(uses[i], used...)
				}
			}
		}
	}
	for i := len(r.find); i < len(names); i++ {
		uses[i], newIDs[i] = usesOf(r.let[names[i]])
	}
	order, err := dependencyOrder(names, uses)
	if err != nil {
		return err
	}
	fromLookup := make([]bool, len(names))
	ordered := make([]lookup, 0, len(r.find))
	for _, i := range order {
		for _, other := range uses[i] {
			newIDs[i] = newIDs[i] || newIDs[other]
			fromLookup[i] = fromLookup[i] || fromLookup[other]
		}
		if i >= len(r.find) {
			continue
		}
		fromLookup[i] = true
		if newIDs[i] {
			return fmt.Errorf("find: %q looks for a new id, which no event can have", names[i])
		}
		for _, p := range r.find[i].patterns {
			for j := range p {
				if p[j].value != nil {
					used, _ := usesOf(p[j].value)
					p[j].fromLookup = slices.ContainsFunc(used, func(other int) bool { return fromLookup[other] })
				}
			}
		}
		ordered = append(ordered, r.find[i])
	}
	r.find = ordered
	return nil
}

// checkReference reports whether the rule can read what an expression names.
func (r *Rule) checkReference(e *expression) error {
	sum := e.operator == opSum
	if r.each != nil && e.source == r.each.name {
		switch {
		case sum && r.each.by == "" && len(e.path) == 1:
			return fmt.Errorf("%s: %q is a single item; add \"by\" to group items", opSum, e.source)
		case !sum && r.each.by != "" && strings.Join(e.path, ".") != r.each.by:
			return fmt.Errorf("%q is a group, whose items can differ; use %s or its %q field", e.source, opSum, r.each.by)
		case len(e.path) > 0 && eventdata.IsReservedKey(e.path[0]):
			return fmt.Errorf("items have no field %q", e.path[0])
		}
		return nil
	}
	if sum && len(e.path) < 2 && r.let[e.source] == nil {
		return fmt.Errorf("%s: %q must name a list and a field of its items", opSum, e.name())
	}
	if r.let[e.source] != nil {
		return nil
	}
	if e.source == requestName || slices.ContainsFunc(r.find, func(l lookup) bool { return l.name == e.source }) {
		if len(e.path) > 0 && e.path[0] != eventTypeKey && e.path[0] != dateCreatedKey {
			return validateRead(e.path[0])
		}
		return nil
	}
	if r.rows != nil && e.source == rowName {
		return nil
	}
	return fmt.Errorf("unknown name %q", e.source)
}

// errSystemName explains a refusal of a name that a later version may need.
var errSystemName = errors.New("names that start with " + orisun.SystemPrefix + " belong to Orisun")

// impliedNames have a meaning that no definition gives them, if only in some
// places. They can be used for nothing else anywhere. This list cannot grow: a
// name that a later version implies has to start with SystemPrefix.
var impliedNames = map[string]string{
	requestName: "the request",
	rowName:     "the row of a view",
	soFar:       "what " + opFold + " has worked out",
}

// validateName checks a name that a definition gives to something it can refer
// to.
func validateName(name string) error {
	if name == "" || strings.ContainsRune(name, '.') {
		return fmt.Errorf("name %q must not be empty or contain a dot", name)
	}
	if strings.HasPrefix(name, orisun.SystemPrefix) {
		return fmt.Errorf("name %q: %w", name, errSystemName)
	}
	if meaning := impliedNames[name]; meaning != "" {
		return fmt.Errorf("%q always names %s", name, meaning)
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

func parseSteps(raw string) (map[string]*expression, error) {
	steps := make(map[string]*expression)
	err := visitObject(raw, func(name, value string) error {
		if err := validateName(name); err != nil {
			return err
		}
		parsed, err := parser{newIDs: true}.parse(value)
		if err != nil {
			return fmt.Errorf("%q: %w", name, err)
		}
		steps[name] = &parsed
		return nil
	})
	if err == nil && len(steps) == 0 {
		err = errors.New("must name at least one step")
	}
	return steps, err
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
				if err == nil && (source != requestName || strings.ContainsRune(each.list, '.')) {
					err = fmt.Errorf("must be a list in the request, such as %q", requestName+".lines")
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

// parseRequire reads a list, because the first condition that does not hold is
// the one reported, and the fields of a JSON object have no order.
func parseRequire(raw string) ([]requirement, error) {
	var items []json.RawMessage
	if err := json.Unmarshal([]byte(raw), &items); err != nil {
		return nil, errors.New(`must be a list, such as [{"name of the condition": condition}]`)
	}
	var requirements []requirement
	for _, item := range items {
		before := len(requirements)
		err := visitObject(string(item), func(name, value string) error {
			if name == "" {
				return errors.New("every condition needs a name")
			}
			if strings.HasPrefix(name, orisun.SystemPrefix) {
				return fmt.Errorf("%q: %w", name, errSystemName)
			}
			if slices.ContainsFunc(requirements, func(r requirement) bool { return r.name == name }) {
				return fmt.Errorf("%q is repeated", name)
			}
			condition, err := parseCondition(value)
			if err != nil {
				return fmt.Errorf("%q: %w", name, err)
			}
			requirements = append(requirements, requirement{name: name, condition: condition})
			return nil
		})
		if err != nil {
			return nil, err
		}
		if len(requirements) != before+1 {
			return nil, errors.New("every item must be an object with one field, the name of the condition")
		}
	}
	if len(requirements) == 0 {
		return nil, errors.New("must name at least one condition")
	}
	return requirements, nil
}

func parseRecord(raw string) ([]recording, error) {
	items, err := parseArray(raw)
	if err != nil {
		return nil, err
	}
	facts := make([]recording, len(items))
	for i, item := range items {
		if facts[i], err = parseFact(string(item)); err != nil {
			return nil, fmt.Errorf("fact %d: %w", i+1, err)
		}
	}
	return facts, nil
}

// wholeKey stands for all fields of a definition that a rule records, which is
// an object that the request carries or that the rule quotes.
const wholeKey = "$fields"

// parseRecording reads an event of an application.
func parseRecording(raw string) (recording, error) {
	event, err := parseFact(raw)
	if err == nil && strings.HasPrefix(event.eventType, "$") {
		err = fmt.Errorf("cannot save %s: types that start with $ belong to Orisun", event.eventType)
	}
	return event, err
}

// parseFact reads what a rule records, which can be a definition.
func parseFact(raw string) (event recording, err error) {
	err = visitObject(raw, func(field, value string) (err error) {
		// The type is a constant, so that callers can be kept from saving it.
		if field == eventTypeKey {
			if event.eventType, err = parseName(value); err == nil && orisun.IsSystemEventType(event.eventType) && !IsDefinition(event.eventType) {
				err = fmt.Errorf("cannot record %s: types that start with $ belong to Orisun", event.eventType)
			}
			return err
		}
		if field == wholeKey {
			whole, err := parser{newIDs: true}.parse(value)
			if err != nil {
				return fmt.Errorf("%s: %w", wholeKey, err)
			}
			event.whole = &whole
			return nil
		}
		if err := validateField(field); err != nil {
			return err
		}
		parsed, err := parser{newIDs: true}.parse(value)
		if err != nil {
			return fmt.Errorf("field %q: %w", field, err)
		}
		event.fields = append(event.fields, assignment{field: field, value: parsed})
		return nil
	})
	switch {
	case err != nil:
	case event.eventType == "":
		err = fmt.Errorf("%s is required", eventTypeKey)
	case event.whole != nil && !IsDefinition(event.eventType):
		err = fmt.Errorf("%s is only for definitions, such as %s; name each field of %s", wholeKey, DefinedEventType, event.eventType)
	case event.whole != nil && len(event.fields) > 0:
		err = fmt.Errorf("%s gives all fields, so there cannot be others", wholeKey)
	case event.whole == nil && definesCode(event.eventType):
		err = fmt.Errorf("%s needs %s, with an object from the request or in %s", event.eventType, wholeKey, opQuote)
	}
	return event, err
}

// validateField refuses names that application data cannot hold, and those that
// could become a part of the format.
func validateField(field string) error {
	if strings.HasPrefix(field, orisun.SystemPrefix) {
		return fmt.Errorf("field %q: %w", field, errSystemName)
	}
	return validateRead(field)
}

// validateRead checks a field that an expression reads. Events may have fields
// that start with SystemPrefix, although definitions cannot name them elsewhere.
func validateRead(field string) error {
	if eventdata.IsReservedKey(field) {
		return fmt.Errorf("field %q is reserved", field)
	}
	return orisun.ValidateTag(field, "", "")
}

func parseArray(raw string) ([]json.RawMessage, error) {
	items, err := parseRawArray(raw)
	if err == nil && len(items) == 0 {
		err = errors.New("must not be empty")
	}
	return items, err
}

func parseRawArray(raw string) (items []json.RawMessage, err error) {
	if !strings.HasPrefix(raw, "[") {
		return nil, errors.New("must be an array")
	}
	return items, json.Unmarshal([]byte(raw), &items)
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
				eventTypes, err = parseNames(value)
				for _, eventType := range eventTypes {
					err = cmp.Or(err, orisun.CheckEventType(eventType))
				}
				if err != nil {
					err = fmt.Errorf("field %q: %w", key, err)
				}
				return err
			}
			parsed, err := parseTerms(key, value)
			terms = append(terms, parsed...)
			return err
		})
		if err != nil {
			return nil, fmt.Errorf("criterion %d: %w", i, err)
		}
		// A list of types stands for one criterion per type.
		for _, eventType := range eventTypes {
			patterns = append(patterns, append(pattern{{key: eventTypeKey, literal: eventType}}, terms...))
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

// comparisons are the operators that a criterion can use besides equality, with
// the operator of a query tag that does the same.
var comparisons = map[string]string{"$at_most": "lte", "$at_least": "gte"}

// parseTerms reads what a criterion says about one field: a value it must equal,
// or its limits.
func parseTerms(key, raw string) ([]term, error) {
	var terms []term
	var err error
	limits, isObject := strings.CutPrefix(raw, "{")
	limited := isObject && isComparison(limits)
	if eventdata.IsReservedKey(key) && (key != eventTypeKey || limited) {
		err = errors.New("is reserved")
	} else if limited {
		err = visitObject(raw, func(operator, value string) error {
			if comparisons[operator] == "" {
				return fmt.Errorf("unknown comparison %q", operator)
			}
			limit, err := parser{}.parse(value)
			if err == nil {
				err = limit.needs(kindNumber | kindDate)
			}
			if err != nil {
				return fmt.Errorf("%s: %w", operator, err)
			}
			terms = append(terms, term{key: key, operator: comparisons[operator], value: &limit})
			return nil
		})
	} else {
		var value expression
		if value, err = (parser{}).parse(raw); err == nil {
			err = value.needs(kindSingle)
		}
		terms = []term{{key: key, value: &value}}
	}
	for i := range terms {
		if t := &terms[i]; err == nil && t.value.operator == "" {
			var values []string
			if values, err = (pattern{*t}).values(&scope{work: &work{}}); err == nil {
				t.literal, t.value = values[0], nil
				err = orisun.ValidateTag(key, t.literal, t.operator)
			}
		}
	}
	if err == nil && key == eventTypeKey && terms[0].value == nil {
		err = orisun.CheckEventType(terms[0].literal)
	}
	if err == nil && key != eventTypeKey {
		err = validateField(key)
	}
	if err != nil {
		return nil, fmt.Errorf("field %q: %w", key, err)
	}
	return terms, nil
}

// isComparison looks at the first member of an object.
func isComparison(members string) bool {
	members = strings.TrimLeft(members, " \t\r\n")
	for operator := range comparisons {
		if strings.HasPrefix(members, `"`+operator+`"`) {
			return true
		}
	}
	return false
}

// parseEventType reads the type of events that a definition is about.
func parseEventType(raw string) (string, error) {
	eventType, err := parseName(raw)
	return eventType, cmp.Or(err, orisun.CheckEventType(eventType))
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

// visitObject visits the members of an object by name, not in the order they
// were written, which PostgreSQL does not keep. A definition therefore behaves
// the same, down to the reason it gives first, wherever it is read from.
func visitObject(raw string, visit func(key, value string) error) error {
	if !strings.HasPrefix(strings.TrimLeft(raw, " \t\r\n"), "{") {
		return errors.New("must be an object")
	}
	members := make(map[string]string)
	var repeated error
	err := eventdata.VisitRootMembers(raw, func(key, value string) bool {
		if _, seen := members[key]; seen {
			repeated = fmt.Errorf("field %q is repeated", key)
			return false
		}
		members[key] = value
		return true
	})
	if err = cmp.Or(err, repeated); err != nil {
		return err
	}
	for _, key := range slices.Sorted(maps.Keys(members)) {
		if err := visit(key, members[key]); err != nil {
			return err
		}
	}
	return nil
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
