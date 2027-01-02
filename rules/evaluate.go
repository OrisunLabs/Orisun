package rules

import (
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
)

// maxWork bounds the steps that all rules take for one save, because other
// writers wait meanwhile. Evaluation always ends, but functions that double
// their work a few dozen times would not end soon.
const maxWork = 10_000_000

// work is what one save may still use.
type work struct {
	functions map[string]*Function
	types     map[string]*Type
	created   string // the date of the save, as stored
	spent     int
}

func (w *work) spend(steps int) error {
	if w.spent += steps; w.spent > maxWork {
		return fmt.Errorf("rules can take at most %d steps for one save", maxWork)
	}
	return nil
}

// scope is what names stand for while a rule, or a function that it calls, is
// evaluated.
type scope struct {
	work   *work
	locals []value // names introduced by the expression, by slot

	rule    *Rule // nil inside a function
	request *record
	found   map[string]*record // a nil record is a lookup that found nothing
	item    *group             // nil unless the rule has "each"
	steps   map[string]step    // of the rule's "let", worked out when first needed
}

type step struct {
	value value
	err   error
}

// group is the items for which a rule runs once.
type group struct {
	name  string
	items []*record
	by    string
	key   value // the field by, which all items share
}

// absent explains why there is no value.
type absent struct {
	reason string
	cause  absence
}

type absence uint8

const (
	absentField  absence = iota // of the request, or of something calculated
	absentLookup                // an earlier event, or a field of it
	absentResult                // it depends on what the operands were
)

func (a *absent) Error() string { return a.reason }

// read returns what a reference stands for.
func (s *scope) read(e *expression) (value, error) {
	if e.local {
		return follow(s.locals[e.slot], e.path)
	}
	if e.source == requestName {
		return follow(s.request, e.path)
	}
	if s.item != nil && e.source == s.item.name {
		if s.item.by != "" {
			return s.item.key, nil
		}
		return follow(s.item.items[0], e.path)
	}
	if found, isLookup := s.found[e.source]; isLookup {
		return follow(found, e.path)
	}
	worked, ok := s.steps[e.source]
	if !ok {
		definition, exists := s.rule.let[e.source]
		if !exists {
			return nil, fmt.Errorf("unknown name %q", e.source)
		}
		outside := *s
		outside.locals = nil
		worked.value, worked.err = definition.value(&outside)
		s.steps[e.source] = worked
	}
	if worked.err != nil {
		return nil, fmt.Errorf("%q: %w", e.source, worked.err)
	}
	return follow(worked.value, e.path)
}

// value returns nil for a missing value.
func (e *expression) value(s *scope) (value, error) {
	if err := s.work.spend(1); err != nil {
		return nil, err
	}
	switch e.operator {
	case "":
		return e.constant, nil
	case reference:
		return s.read(e)
	case opList:
		items := make([]value, len(e.operands))
		for i := range e.operands {
			var err error
			if items[i], err = e.operands[i].present(s); err != nil {
				return nil, err
			}
		}
		return items, nil
	case opObject:
		fields := make(object, len(e.operands))
		for i := range e.operands {
			field, err := e.operands[i].present(s)
			if err != nil {
				return nil, fmt.Errorf("field %q: %w", e.names[i], err)
			}
			fields[e.names[i]] = field
		}
		return fields, nil
	case opLet:
		inner := *s
		inner.locals = append(s.locals[:e.slot], make([]value, len(e.names))...)
		for _, i := range e.order {
			var err error
			if inner.locals[e.slot+i], err = e.operands[i].value(&inner); err != nil {
				return nil, err
			}
		}
		return e.operands[len(e.names)].value(&inner)
	case opFold:
		return e.fold(s)
	case opIf:
		held, err := e.operands[0].holds(s)
		if err != nil {
			return nil, err
		}
		if held {
			return e.operands[1].value(s)
		}
		return e.operands[2].value(s)
	case opAny, opAll:
		for i := range e.operands {
			if held, err := e.operands[i].holds(s); held == (e.operator == opAny) || err != nil {
				return condition(held), err
			}
		}
		return condition(e.operator == opAll), nil
	case opNot:
		held, err := e.operands[0].holds(s)
		return condition(!held), err
	case opDefault:
		if v, err := e.operands[0].value(s); v != nil || err != nil {
			return v, err
		}
		return e.operands[1].value(s)
	case opEqual:
		return e.equal(s)
	case opSum:
		return e.sum(s)
	case opGet:
		return e.get(s)
	case opCall:
		return e.call(s)
	case opNewID:
		return newID(s.work.created), nil
	}
	operands := make([]any, len(e.operands))
	for i := range e.operands {
		operand := &e.operands[i]
		v, err := operand.present(s)
		if err != nil {
			return nil, err
		}
		if operands[i], err = as(v, e.strict.needs[i]); err != nil {
			return nil, operand.describe(err)
		}
	}
	result, err := e.strict.apply(s.work, operands)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", e.operator, err)
	}
	return result, nil
}

// as converts a value for an operation.
func as(v value, wanted kind) (any, error) {
	switch wanted {
	case kindNumber:
		return numberOf(v)
	case kindDate:
		return dateOf(v)
	case kindMoment:
		at, err := momentOf(v)
		return ordered{kind: kindMoment, at: at}, err
	case kindOrdered:
		return orderedOf(v)
	case kindSingle:
		return textOf(v)
	case kindList:
		return listOf(v)
	case kindObject:
		return objectOf(v)
	}
	return v, nil
}

// present is value for a place where a value must not be missing.
func (e *expression) present(s *scope) (value, error) {
	v, err := e.value(s)
	if v == nil && err == nil {
		err = e.missing(s)
	}
	return v, err
}

func (e *expression) holds(s *scope) (bool, error) {
	v, err := e.present(s)
	if err != nil {
		return false, err
	}
	held, err := conditionOf(v)
	return held, e.describe(err)
}

func (e *expression) equal(s *scope) (value, error) {
	var values [2]value
	for i := range e.operands {
		var err error
		if values[i], err = e.operands[i].value(s); err != nil {
			return nil, err
		}
		if values[i] == nil {
			return no, nil // a missing value equals nothing
		}
		if _, calculated := values[i].(*number); !calculated {
			if _, err := textOf(values[i]); err != nil {
				return nil, e.operands[i].describe(err)
			}
		}
	}
	same, err := equal(values[0], values[1])
	return condition(same), err
}

// sum adds up a field of the items of a list, or of a group.
func (e *expression) sum(s *scope) (value, error) {
	var items []value
	field := e.path
	if s.item != nil && !e.local && e.source == s.item.name {
		for _, item := range s.item.items {
			items = append(items, item)
		}
	} else {
		var err error
		if items, field, err = e.summedList(s); err != nil {
			return nil, fmt.Errorf("%s: %w", opSum, err)
		}
	}
	total := whole(0)
	for i, item := range items {
		if err := s.work.spend(1); err != nil {
			return nil, err
		}
		read, err := follow(item, field)
		if err == nil && read == nil {
			err = fmt.Errorf("field %q is missing", strings.Join(field, "."))
		}
		var n *number
		if err == nil {
			n, err = numberOf(read)
		}
		if err == nil {
			total, err = add(total, n)
		}
		if err != nil {
			return nil, fmt.Errorf("%s %q, item %d: %w", opSum, e.name(), i+1, err)
		}
	}
	return total, nil
}

// summedList finds the list in the path of a sum. The rest of the path is the
// field to add up.
func (e *expression) summedList(s *scope) (items []value, field []string, err error) {
	list := *e
	list.operator = reference
	first := 1
	if e.local || (e.source != requestName && s.rule.let[e.source] != nil) {
		first = 0 // the name itself can be a list
	}
	for steps := first; steps < len(e.path); steps++ {
		list.path = e.path[:steps]
		read, err := s.read(&list)
		if err != nil {
			return nil, nil, err
		}
		switch read.(type) {
		case []value, *array:
			items, err := listOf(read)
			return items, e.path[steps:], err
		}
	}
	list.path = e.path[:len(e.path)-1]
	if _, err := list.present(s); err != nil {
		return nil, nil, err
	}
	return nil, nil, list.describe(errors.New("must be a list"))
}

func (e *expression) fold(s *scope) (value, error) {
	read, err := e.operands[0].present(s)
	if err != nil {
		return nil, err
	}
	items, err := listOf(read)
	if err != nil {
		return nil, e.operands[0].describe(err)
	}
	result, err := e.operands[1].value(s)
	inner := *s
	inner.locals = append(s.locals[:e.slot], nil, nil)
	for i := 0; i < len(items) && err == nil; i++ {
		inner.locals[e.slot], inner.locals[e.slot+1] = items[i], result
		result, err = e.operands[2].value(&inner)
	}
	return result, err
}

// get reads a field whose name is itself a value. Like a reference, it gives
// nothing if there is no such field.
func (e *expression) get(s *scope) (value, error) {
	from, err := e.operands[0].value(s)
	if from == nil || err != nil {
		return nil, err
	}
	name, err := e.operands[1].present(s)
	if err != nil {
		return nil, err
	}
	text, err := textOf(name)
	if err != nil {
		return nil, e.operands[1].describe(err)
	}
	switch from.(type) {
	case object, *record:
		return follow(from, []string{text})
	}
	return nil, e.operands[0].describe(errors.New("must be an object"))
}

func (e *expression) call(s *scope) (value, error) {
	name := e.names[0]
	function := s.work.functions[name]
	if function == nil || len(function.of) != len(e.operands) {
		return nil, fmt.Errorf("function %q is not defined with %d values", name, len(e.operands))
	}
	// Room for the names that most functions introduce.
	locals := make([]value, len(e.operands), len(e.operands)+8)
	for i := range e.operands {
		var err error
		if locals[i], err = e.operands[i].value(s); err != nil {
			return nil, err
		}
	}
	result, err := function.is.value(&scope{work: s.work, locals: locals})
	if err != nil {
		return nil, fmt.Errorf("function %q: %w", name, err)
	}
	return result, nil
}

func (e *expression) name() string {
	return strings.Join(append([]string{e.source}, e.path...), ".")
}

// missing explains why an expression has no value.
func (e *expression) missing(s *scope) error {
	if e.operator != reference {
		return &absent{"there is no value for " + e.operator, absentResult}
	}
	why := &absent{fmt.Sprintf("%q is missing", e.name()), absentField}
	if e.local {
		why.cause = absentResult
	} else if found, isLookup := s.found[e.source]; isLookup {
		why.cause = absentLookup
		if found == nil && s.rule.rows != nil && e.source == rowName {
			why.reason = "there is no row yet"
		} else if found == nil {
			why.reason = fmt.Sprintf("no earlier event matches %q", e.source)
		}
	} else if s.rule.let[e.source] != nil {
		why.cause = absentResult
	}
	return why
}

func (e *expression) describe(err error) error {
	if err != nil && e.operator == reference {
		return fmt.Errorf("%q %w", e.name(), err)
	}
	return err
}

// newID returns a UUIDv7 whose time is that of the save, so that ids follow the
// clock of an application that supplies its own.
func newID(created string) value {
	at, err := time.Parse(time.RFC3339Nano, created)
	if err != nil {
		at = time.Now()
	}
	id := uuid.New()
	millis := at.UnixMilli()
	for i := range 6 {
		id[i] = byte(millis >> (40 - 8*i))
	}
	id[6] = 0x70 | id[6]&0x0f
	return scalar(`"` + id.String() + `"`)
}
