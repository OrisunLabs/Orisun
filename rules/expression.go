package rules

import (
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"

	"github.com/OrisunLabs/Orisun/internal/eventdata"
	"github.com/OrisunLabs/Orisun/orisun"
	"github.com/goccy/go-json"
)

// Expressions work on events that lookups already found. They never search, so
// unlike criteria they are not limited to what an index can answer.
const (
	opAdd      = "$add"
	opSubtract = "$subtract"
	opEqual    = "$equal"
	opLessThan = "$less_than"
	opAtMost   = "$at_most"
	opNot      = "$not"
	opAny      = "$any"

	// maxDepth bounds the work of reading nested expressions.
	maxDepth = 16
)

// expression is a constant (no operator), a reference, or an operator with its
// operands.
type expression struct {
	operator string
	constant string // raw JSON
	lookup   string // set for latestReference
	field    string // set for references
	operands []expression
}

func (e expression) isCondition() bool {
	switch e.operator {
	case opEqual, opLessThan, opAtMost, opNot, opAny:
		return true
	}
	return false
}

// canBeNumber reports whether an operand might yield a number. The type of a
// field is known only when an event is judged.
func (e expression) canBeNumber() bool {
	if e.operator == "" {
		_, err := parseInteger(e.constant)
		return err == nil
	}
	return !e.isCondition()
}

func (e expression) visit(visit func(expression) error) error {
	if err := visit(e); err != nil {
		return err
	}
	for _, operand := range e.operands {
		if err := operand.visit(visit); err != nil {
			return err
		}
	}
	return nil
}

func parseExpression(raw string, depth int) (expression, error) {
	if depth > maxDepth {
		return expression{}, fmt.Errorf("expressions cannot nest deeper than %d levels", maxDepth)
	}
	if !strings.HasPrefix(raw, "{") {
		_, err := scalarText(raw)
		return expression{constant: raw}, err
	}
	var parsed expression
	members := 0
	err := visitObject(raw, func(operator, value string) (err error) {
		if members++; members > 1 {
			return errors.New("an expression has exactly one operator")
		}
		if parsed, err = parseOperation(operator, value, depth); err != nil {
			return fmt.Errorf("%s: %w", operator, err)
		}
		return nil
	})
	if err == nil && members == 0 {
		err = errors.New("an expression has exactly one operator")
	}
	return parsed, err
}

func parseOperation(operator, raw string, depth int) (expression, error) {
	parsed := expression{operator: operator}
	switch operator {
	case eventReference:
		field, err := parseName(raw)
		if err == nil {
			err = validateField(field)
		}
		parsed.field = field
		return parsed, err
	case latestReference:
		path, err := parseName(raw)
		if err != nil {
			return parsed, err
		}
		var dotted bool
		if parsed.lookup, parsed.field, dotted = strings.Cut(path, "."); !dotted || parsed.field == "" {
			return parsed, errors.New(`must be "lookup.field"`)
		}
		if parsed.field == orisun.EventTypeKey {
			return parsed, nil
		}
		return parsed, validateField(parsed.field)
	case opNot:
		operand, err := parseExpression(raw, depth+1)
		if err == nil && !operand.isCondition() {
			err = errors.New("must hold a condition")
		}
		parsed.operands = []expression{operand}
		return parsed, err
	case opAdd, opSubtract, opEqual, opLessThan, opAtMost, opAny:
	default:
		return parsed, errors.New("unknown operator")
	}

	items, err := parseArray(raw)
	if err != nil {
		return parsed, err
	}
	if operator != opAny && len(items) != 2 {
		return parsed, errors.New("must have two operands")
	}
	for i, item := range items {
		operand, err := parseExpression(string(item), depth+1)
		if err != nil {
			return parsed, err
		}
		switch {
		case operator == opAny && !operand.isCondition():
			err = errors.New("must be a condition")
		case operator == opEqual && operand.isCondition():
			err = errors.New("must be a value, not a condition")
		case operator != opAny && operator != opEqual && !operand.canBeNumber():
			err = errors.New("must be a whole number")
		}
		if err != nil {
			return parsed, fmt.Errorf("operand %d: %w", i+1, err)
		}
		parsed.operands = append(parsed.operands, operand)
	}
	return parsed, nil
}

// scope is what an expression can refer to. A nil record is a lookup that found
// nothing.
type scope struct {
	event  *record
	latest map[string]*record
}

// value returns raw JSON, or "" for a missing field. JSON null is missing, as
// it is in queries.
func (e expression) value(s scope) (string, error) {
	switch e.operator {
	case "":
		return e.constant, nil
	case eventReference:
		return s.event.value(e.field)
	case latestReference:
		return s.latest[e.lookup].value(e.field)
	}
	a, b, err := e.numbers(s)
	if err != nil {
		return "", err
	}
	if e.operator == opSubtract {
		// Negating the smallest integer would itself overflow.
		if (b > 0 && a < math.MinInt64+b) || (b < 0 && a > math.MaxInt64+b) {
			return "", fmt.Errorf("%d - %d does not fit a 64-bit integer", a, b)
		}
		return strconv.FormatInt(a-b, 10), nil
	}
	if (b > 0 && a > math.MaxInt64-b) || (b < 0 && a < math.MinInt64-b) {
		return "", fmt.Errorf("%d + %d does not fit a 64-bit integer", a, b)
	}
	return strconv.FormatInt(a+b, 10), nil
}

// holds evaluates a condition.
func (e expression) holds(s scope) (bool, error) {
	switch e.operator {
	case opNot:
		held, err := e.operands[0].holds(s)
		return !held, err
	case opAny:
		for _, operand := range e.operands {
			if held, err := operand.holds(s); held || err != nil {
				return held, err
			}
		}
		return false, nil
	case opEqual:
		var texts [2]string
		for i, operand := range e.operands {
			raw, err := operand.value(s)
			if err != nil || raw == "" {
				return false, err // a missing value equals nothing
			}
			if texts[i], err = scalarText(raw); err != nil {
				return false, operand.describe(err)
			}
		}
		return texts[0] == texts[1], nil
	}
	a, b, err := e.numbers(s)
	if e.operator == opLessThan {
		return a < b, err
	}
	return a <= b, err
}

func (e expression) numbers(s scope) (a, b int64, err error) {
	var numbers [2]int64
	for i, operand := range e.operands {
		raw, err := operand.value(s)
		if err != nil {
			return 0, 0, err
		}
		if raw == "" {
			return 0, 0, operand.missing(s)
		}
		if numbers[i], err = parseInteger(raw); err != nil {
			return 0, 0, operand.describe(err)
		}
	}
	return numbers[0], numbers[1], nil
}

// missing explains why a reference has no value.
func (e expression) missing(s scope) error {
	if e.operator == latestReference && s.latest[e.lookup] == nil {
		return fmt.Errorf("no earlier event matches %q", e.lookup)
	}
	return e.describe(errors.New("is missing"))
}

func (e expression) describe(err error) error {
	switch e.operator {
	case eventReference:
		return fmt.Errorf("field %q: %w", e.field, err)
	case latestReference:
		return fmt.Errorf("field %q of the latest %q event: %w", e.field, e.lookup, err)
	}
	return err
}

// parseInteger accepts only JSON numbers: text that looks like one is not.
func parseInteger(raw string) (int64, error) {
	if raw[0] != '-' && (raw[0] < '0' || raw[0] > '9') {
		return 0, errors.New("must be a whole number")
	}
	if _, err := scalarText(raw); err != nil {
		return 0, err
	}
	return strconv.ParseInt(raw, 10, 64)
}

// record is an event as expressions see it.
type record struct {
	position orisun.Position
	members  map[string]string // raw JSON by field; "" marks a repeated field
}

func newRecord(position orisun.Position, eventType, data string) (*record, error) {
	encoded, err := json.Marshal(eventType)
	if err != nil {
		return nil, err
	}
	r := &record{position: position, members: map[string]string{orisun.EventTypeKey: string(encoded)}}
	return r, eventdata.VisitRootMembers(data, func(key, value string) bool {
		if _, repeated := r.members[key]; repeated {
			value = ""
		}
		r.members[key] = value
		return true
	})
}

func (r *record) value(field string) (string, error) {
	if r == nil {
		return "", nil
	}
	value, ok := r.members[field]
	switch {
	case ok && value == "":
		return "", fmt.Errorf("field %q is repeated", field)
	case value == "null":
		return "", nil
	}
	return value, nil
}
