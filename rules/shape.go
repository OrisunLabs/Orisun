package rules

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/OrisunLabs/Orisun/internal/statuscode"
	"github.com/goccy/go-json"
)

// This file holds rules against types before they judge anything. It finds
// fields that do not exist and values that cannot fit. What depends on the data
// is still checked when the rule runs, and so are the insides of functions.

// shape is what is known about a value in advance.
type shape struct {
	kinds kind
	forms []*form // it has one of these, or nil if nobody has said
}

var unknownShape = shape{kinds: kindAny}

func (t *Type) shape() shape { return t.is.shape() }

func (f *form) shape() shape { return shape{kinds: f.kinds(), forms: []*form{f}} }

func (f *form) kinds() kind {
	switch f.is {
	case formWhole, formDecimal:
		return kindNumber
	case formBoolean:
		return kindCondition
	case formDate:
		return kindDate
	case formMoment:
		return kindMoment
	case formList:
		return kindList
	case formMap, formObject:
		return kindObject
	case formOneOf:
		kinds := kindText
		for _, option := range f.options {
			kinds |= kindOfConstant(`"`, option)
		}
		return kinds
	}
	return kindText
}

func (s shape) or(other shape) shape {
	either := shape{kinds: s.kinds | other.kinds}
	if s.forms != nil && other.forms != nil {
		either.forms = slices.Concat(s.forms, other.forms)
	}
	return either
}

// all reports whether every form is known and satisfies a condition.
func (s shape) all(holds func(*form) bool) bool {
	return s.forms != nil && !slices.ContainsFunc(s.forms, func(f *form) bool { return !holds(f) })
}

// at follows a path as follow does. It reports false if no value of this shape
// has anything there.
func (s shape) at(path []string) (shape, bool) {
	if s.forms == nil {
		return unknownShape, true
	}
	if len(path) == 0 {
		return s, true
	}
	var found shape
	exists := false
	add := func(next shape) {
		if exists {
			next = found.or(next)
		}
		found, exists = next, true
	}
	for _, f := range s.forms {
		switch f.is {
		case formMap:
			if len(path) == 1 {
				add(f.item.shape())
			} else {
				add(unknownShape) // the name of a field can contain dots
			}
		case formObject:
			taken := len(path)
			for ; taken > 0; taken-- {
				if field := f.fields[joined(path[:taken])]; field != nil {
					if next, ok := field.shape().at(path[taken:]); ok {
						add(next)
					}
					break
				}
			}
			if taken == 0 && f.spells(joined(path)+".") {
				add(shape{kinds: kindObject})
			}
		}
	}
	return found, exists
}

// spells reports whether fields have names that start like this.
func (f *form) spells(prefix string) bool {
	for name := range f.fields {
		if strings.HasPrefix(name, prefix) {
			return true
		}
	}
	return false
}

// items is the shape of what a list holds.
func (s shape) items() shape {
	if !s.all(func(f *form) bool { return f.is == formList }) {
		return unknownShape
	}
	found := s.forms[0].item.shape()
	for _, f := range s.forms[1:] {
		found = found.or(f.item.shape())
	}
	return found
}

// shapes knows what the names of one definition stand for.
type shapes struct {
	types map[string]*Type
	rule  *Rule // nil for a type
	event shape
	item  shape
	found map[string]shape
	steps map[string]shape // of the rule's "let", worked out when first needed
}

// checkShapes holds every rule against the types of the events that it uses.
func (s *Set) checkShapes() error {
	if len(s.types) == 0 {
		return nil
	}
	for _, name := range slices.Sorted(maps.Keys(s.byName)) {
		c := &shapes{types: s.types, rule: s.byName[name], found: make(map[string]shape), steps: make(map[string]shape)}
		if err := c.checkRule(); err != nil {
			return statuscode.Errorf(statuscode.FailedPrecondition, "rule %q does not fit the types it uses: %v", name, err)
		}
	}
	return nil
}

func (c *shapes) shapeOf(eventType string) shape {
	if defined := c.types[eventType]; defined != nil {
		return defined.shape()
	}
	return unknownShape
}

func (c *shapes) checkType(t *Type) error {
	for i := range t.require {
		if err := c.checkKind(&t.require[i].condition, kindCondition); err != nil {
			return fmt.Errorf("require: %q: %w", t.require[i].name, err)
		}
	}
	return nil
}

func (c *shapes) checkRule() error {
	r := c.rule
	c.event = c.shapeOf(r.on)
	c.item = unknownShape
	if r.id != "" {
		if err := c.checkField(c.event, r.on, r.id, kindSingle); err != nil {
			return fmt.Errorf("id: %w", err)
		}
	}
	if r.each != nil {
		if err := c.checkField(c.event, r.on, r.each.list, kindList); err != nil {
			return fmt.Errorf("each: %w", err)
		}
		list, _ := c.event.at([]string{r.each.list})
		c.item = list.items()
		if r.each.by != "" {
			if err := c.checkField(c.item, "the items", r.each.by, kindSingle); err != nil {
				return fmt.Errorf("each: by: %w", err)
			}
		}
	}
	// Lookups are in an order in which each follows those it uses.
	for i := range r.find {
		if err := c.checkLookup(&r.find[i]); err != nil {
			return fmt.Errorf("find: %q: %w", r.find[i].name, err)
		}
	}
	for _, name := range slices.Sorted(maps.Keys(r.let)) {
		if _, err := c.step(name); err != nil {
			return err
		}
	}
	if r.when != nil {
		if err := c.checkKind(r.when, kindCondition); err != nil {
			return fmt.Errorf("when: %w", err)
		}
	}
	for i := range r.require {
		if err := c.checkKind(&r.require[i].condition, kindCondition); err != nil {
			return fmt.Errorf("require: %q: %w", r.require[i].name, err)
		}
	}
	for i := range r.record {
		if err := c.checkFact(&r.record[i]); err != nil {
			return fmt.Errorf("record: %s: %w", r.record[i].eventType, err)
		}
	}
	return nil
}

// checkField checks a field that the definition names outside an expression.
func (c *shapes) checkField(of shape, owner, name string, wanted kind) error {
	field, exists := of.field(name)
	if !exists {
		return fmt.Errorf("%q is not a field of %s", name, owner)
	}
	if field.kinds&wanted == 0 {
		return fmt.Errorf("field %q of %s must be %s, not %s", name, owner, wanted, field.kinds)
	}
	return nil
}

// field looks a name up as it is, because queries do not follow paths.
func (s shape) field(name string) (shape, bool) {
	var found shape
	exists := s.forms == nil
	if exists {
		return unknownShape, true
	}
	for _, f := range s.forms {
		if field := f.fields[name]; field != nil {
			if exists {
				found = found.or(field.shape())
			} else {
				found, exists = field.shape(), true
			}
		}
	}
	return found, exists
}

func (c *shapes) checkLookup(l *lookup) error {
	var found shape
	for i, p := range l.patterns {
		eventType := ""
		for _, t := range p {
			if t.key == eventTypeKey && t.value == nil {
				eventType = t.literal
			}
		}
		of := c.shapeOf(eventType)
		if i == 0 {
			found = of
		} else {
			found = found.or(of)
		}
		for _, t := range p {
			if t.key != eventTypeKey {
				if err := c.checkTerm(of, eventType, t); err != nil {
					return err
				}
			} else if t.value != nil {
				if _, err := c.infer(t.value, nil); err != nil {
					return err
				}
			}
		}
	}
	c.found[l.name] = found
	return nil
}

func (c *shapes) checkTerm(of shape, eventType string, t term) error {
	if err := c.checkField(of, eventType, t.key, kindSingle); err != nil {
		return err
	}
	field, _ := of.field(t.key)
	if t.operator != "" && field.all(func(f *form) bool { return f.is != formWhole && f.is != formDate }) {
		return fmt.Errorf("field %q of %s can have limits only if it is a date or a whole number", t.key, eventType)
	}
	if t.value != nil {
		value, err := c.infer(t.value, nil)
		if err == nil && value.kinds&kindSingle == 0 {
			err = fmt.Errorf("must be %s, not %s", kindSingle, value.kinds)
		}
		if err != nil {
			return fmt.Errorf("field %q: %w", t.key, err)
		}
		return nil
	}
	if field.excludes(t.literal) {
		return fmt.Errorf("field %q of %s is never %q", t.key, eventType, t.literal)
	}
	return nil
}

// excludes reports whether the value is one of several, but not of these.
func (s shape) excludes(text string) bool {
	return s.all(func(f *form) bool { return f.is == formOneOf && !slices.Contains(f.options, text) })
}

// neverEquals is excludes for $equal, which compares a number by its amount.
func (s shape) neverEquals(constant value) bool {
	return s.all(func(f *form) bool {
		return f.is == formOneOf && !slices.ContainsFunc(f.options, func(option string) bool {
			encoded, err := json.Marshal(option)
			if err != nil {
				return false
			}
			same, err := equal(scalar(encoded), constant)
			return err == nil && same
		})
	})
}

func (c *shapes) checkFact(fact *recording) error {
	defined := c.types[fact.eventType]
	given := make(map[string]bool)
	if fact.whole != nil {
		_, err := c.infer(fact.whole, nil)
		return err
	}
	for i := range fact.fields {
		a := &fact.fields[i]
		given[a.field] = true
		var err error
		if defined == nil {
			_, err = c.infer(&a.value, nil)
		} else if field := defined.is.fields[a.field]; field == nil {
			err = errors.New("is not part of the type")
		} else {
			err = c.fits(&a.value, field, nil)
		}
		if err != nil {
			return &fieldError{a.field, err}
		}
	}
	if defined == nil {
		return nil
	}
	return defined.is.checkGiven(given)
}

func (f *form) checkGiven(given map[string]bool) error {
	for _, name := range slices.Sorted(maps.Keys(f.fields)) {
		if !given[name] && !f.fields[name].optional {
			return &fieldError{name, errors.New("is missing")}
		}
	}
	return nil
}

// fits checks an expression whose value is stored in a field of a known form.
func (c *shapes) fits(e *expression, f *form, locals []shape) error {
	switch {
	case e.operator == "":
		return f.check(f.written(e.constant))
	case e.operator == opIf:
		if err := c.checkOperand(e, 0, kindCondition, locals); err != nil {
			return err
		}
		return errors.Join(c.fits(&e.operands[1], f, locals), c.fits(&e.operands[2], f, locals))
	case e.operator == opDefault:
		return errors.Join(c.fits(&e.operands[0], f, locals), c.fits(&e.operands[1], f, locals))
	case e.operator == opObject && f.is == formObject:
		given := make(map[string]bool)
		for i, name := range e.names {
			given[name] = true
			if f.fields[name] == nil {
				return &fieldError{name, errors.New("is not part of the type")}
			}
			if err := c.fits(&e.operands[i], f.fields[name], locals); err != nil {
				return &fieldError{name, err}
			}
		}
		return f.checkGiven(given)
	case e.operator == opObject && f.is == formMap, e.operator == opList && f.is == formList:
		for i := range e.operands {
			if err := c.fits(&e.operands[i], f.item, locals); err != nil {
				return fmt.Errorf("item %d: %w", i+1, err)
			}
		}
		return nil
	}
	got, err := c.infer(e, locals)
	if err != nil {
		return err
	}
	accepted := f.kinds()
	if f.is == formText {
		accepted |= kindOrdered // dates and decimals are text, too
	}
	if got.kinds&accepted == 0 {
		return e.describe(fmt.Errorf("must be %s, not %s", f, got.kinds))
	}
	// A number that is only copied keeps its spelling.
	if f.is == formWhole && got.all(func(g *form) bool { return g.is == formDecimal }) ||
		f.is == formDecimal && got.all(func(g *form) bool { return g.is == formWhole }) {
		return e.describe(fmt.Errorf("must be %s, not %s", f, got.forms[0]))
	}
	return nil
}

func (c *shapes) checkKind(e *expression, wanted kind) error {
	_, err := c.inferKind(e, wanted, nil)
	return err
}

func (c *shapes) inferKind(e *expression, wanted kind, locals []shape) (shape, error) {
	got, err := c.infer(e, locals)
	if err == nil && got.kinds&wanted == 0 {
		err = e.describe(fmt.Errorf("must be %s, not %s", wanted, got.kinds))
	}
	return got, err
}

func (c *shapes) checkOperand(e *expression, i int, wanted kind, locals []shape) error {
	if _, err := c.inferKind(&e.operands[i], wanted, locals); err != nil {
		return fmt.Errorf("%s: %w", e.operator, err)
	}
	return nil
}

func (c *shapes) step(name string) (shape, error) {
	if known, ok := c.steps[name]; ok {
		return known, nil
	}
	known, err := c.infer(c.rule.let[name], nil)
	if err != nil {
		return known, fmt.Errorf("let: %q: %w", name, err)
	}
	c.steps[name] = known
	return known, nil
}

// named returns the shape of the name that an expression starts from, and what
// to call it. Events also have an envelope.
func (c *shapes) named(e *expression, locals []shape) (_ shape, owner string, isEvent bool, err error) {
	if e.local {
		return locals[e.slot], fmt.Sprintf("%q", e.source), false, nil
	}
	if e.source == requestName {
		owner = "the event"
		if c.rule != nil {
			owner = c.rule.on
		}
		return c.event, owner, true, nil
	}
	if c.rule.each != nil && e.source == c.rule.each.name {
		return c.item, "the items", false, nil
	}
	if found, ok := c.found[e.source]; ok {
		return found, fmt.Sprintf("the events that %q finds", e.source), true, nil
	}
	if c.rule.rows != nil && e.source == rowName {
		return unknownShape, "the row", false, nil
	}
	known, err := c.step(e.source)
	return known, fmt.Sprintf("%q", e.source), false, err
}

func (c *shapes) reference(e *expression, locals []shape) (shape, error) {
	source, owner, isEvent, err := c.named(e, locals)
	if err != nil {
		return source, err
	}
	if isEvent && len(e.path) > 0 && (e.path[0] == eventTypeKey || e.path[0] == dateCreatedKey) {
		return shape{kinds: e.gives}, nil
	}
	found, exists := source.at(e.path)
	if !exists {
		return found, fmt.Errorf("%q does not exist: %q is not a field of %s", e.name(), strings.Join(e.path, "."), owner)
	}
	found.kinds &= e.gives
	return found, nil
}

func (c *shapes) sum(e *expression, locals []shape) error {
	source, owner, _, err := c.named(e, locals)
	if err != nil {
		return err
	}
	field := e.path
	if c.rule == nil || c.rule.each == nil || e.local || e.source != c.rule.each.name {
		for steps := 0; ; steps++ {
			if steps == len(e.path) {
				return fmt.Errorf("%q does not lead to a list", e.name())
			}
			list, exists := source.at(e.path[:steps])
			if exists && list.forms == nil {
				return nil
			}
			if exists && list.all(func(f *form) bool { return f.is == formList }) {
				source, field, owner = list.items(), e.path[steps:], "the items"
				break
			}
		}
	}
	found, exists := source.at(field)
	if !exists {
		return fmt.Errorf("%q does not exist: %q is not a field of %s", e.name(), strings.Join(field, "."), owner)
	}
	if found.kinds&kindNumber == 0 {
		return fmt.Errorf("%q must be %s, not %s", e.name(), kindNumber, found.kinds)
	}
	return nil
}

// infer works out the shape of an expression, and refuses one that cannot work.
func (c *shapes) infer(e *expression, locals []shape) (shape, error) {
	known := shape{kinds: e.gives}
	operand := func(i int, wanted kind) (shape, error) {
		got, err := c.inferKind(&e.operands[i], wanted, locals)
		if err != nil {
			err = fmt.Errorf("%s: %w", strings.TrimSpace(e.operator), err)
		}
		return got, err
	}
	switch e.operator {
	case "", opNewID:
		return known, nil
	case reference:
		return c.reference(e, locals)
	case opSum:
		if err := c.sum(e, locals); err != nil {
			return known, fmt.Errorf("%s: %w", opSum, err)
		}
		return known, nil
	case opIf:
		if _, err := operand(0, kindCondition); err != nil {
			return known, err
		}
		a, err := operand(1, kindAny)
		if err != nil {
			return known, err
		}
		b, err := operand(2, kindAny)
		return a.or(b), err
	case opDefault:
		a, err := operand(0, kindAny)
		if err != nil {
			return known, err
		}
		b, err := operand(1, kindAny)
		return a.or(b), err
	case opEqual:
		a, err := operand(0, kindSingle)
		if err != nil {
			return known, err
		}
		b, err := operand(1, kindSingle)
		if err != nil {
			return known, err
		}
		for i, other := range []shape{b, a} {
			if constant := &e.operands[i]; constant.operator == "" {
				if text, err := textOf(constant.constant); err == nil && other.neverEquals(constant.constant) {
					return known, fmt.Errorf("%q is never %q", e.operands[1-i].name(), text)
				}
			}
		}
		return known, nil
	case opGet:
		from, err := operand(0, kindObject)
		if err != nil {
			return known, err
		}
		if _, err := operand(1, kindSingle); err != nil {
			return known, err
		}
		if name := &e.operands[1]; name.operator == "" {
			if text, err := textOf(name.constant); err == nil {
				found, exists := from.at([]string{text})
				if !exists {
					return known, fmt.Errorf("%s: %q is not a field of it", opGet, text)
				}
				return found, nil
			}
		}
		if from.all(func(f *form) bool { return f.is == formMap }) {
			found, _ := from.at([]string{""})
			return found, nil
		}
		return known, nil
	case opLet:
		inner := append(slices.Clip(locals[:e.slot:e.slot]), make([]shape, len(e.names))...)
		for _, i := range e.order {
			step, err := c.infer(&e.operands[i], inner)
			if err != nil {
				return known, fmt.Errorf("%q: %w", e.names[i], err)
			}
			inner[e.slot+i] = step
		}
		return c.infer(&e.operands[len(e.names)], inner)
	case opFold:
		list, err := operand(0, kindList)
		if err != nil {
			return known, err
		}
		if _, err := operand(1, kindAny); err != nil {
			return known, err
		}
		// What a fold carries along can change its shape on the way.
		inner := append(slices.Clip(locals[:e.slot:e.slot]), list.items(), unknownShape)
		_, err = c.infer(&e.operands[2], inner)
		return known, err
	}
	shapes := make([]shape, len(e.operands))
	for i := range e.operands {
		wanted := kindAny
		switch {
		case e.operator == opNot || e.operator == opAny || e.operator == opAll:
			wanted = kindCondition
		case e.strict != nil:
			wanted = e.strict.needs[i]
		}
		var err error
		if shapes[i], err = operand(i, wanted); err != nil {
			return known, err
		}
	}
	if e.strict != nil && e.operator != opRound && e.strict.needs[0] == kindOrdered {
		a, b := shapes[0].kinds&kindOrdered, shapes[1].kinds&kindOrdered
		if a&b == 0 {
			return known, fmt.Errorf("%s: cannot compare %s with %s", e.operator, a, b)
		}
		if known.kinds&^kindOrdered == 0 {
			known.kinds = a & b
		}
	}
	return known, nil
}
