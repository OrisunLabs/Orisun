package rules

import (
	"errors"
	"fmt"
	"math/big"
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
	opMin      = "$min"
	opSum      = "$sum"
	opEqual    = "$equal"
	opLessThan = "$less_than"
	opAtMost   = "$at_most"
	opNot      = "$not"
	opAny      = "$any"

	// maxDepth bounds the work of reading nested expressions.
	maxDepth = 16
	// maxDigits bounds the arithmetic that one number can cause.
	maxDigits = 1000
)

// expression is a constant (no operator), a reference, or an operator with its
// operands.
type expression struct {
	operator string
	constant string // raw JSON
	source   string // set for references and sums
	field    string // of the source; for a sum over the request, "list.field"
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
		_, _, err := parseNumber(e.constant)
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
	case reference:
		var err error
		parsed.source, parsed.field, err = parseReference(raw)
		return parsed, err
	case opSum:
		var err error
		if parsed.source, parsed.field, err = splitPath(raw); err != nil {
			return parsed, err
		}
		field := parsed.field
		if parsed.source == requestName {
			var list string
			if list, field, _ = strings.Cut(field, "."); list == "" || field == "" {
				return parsed, fmt.Errorf("must name a list in the request and a field of its items, such as %q", requestName+".lines.amount")
			}
		}
		return parsed, validateField(field)
	case opNot:
		operand, err := parseExpression(raw, depth+1)
		if err == nil && !operand.isCondition() {
			err = errors.New("must hold a condition")
		}
		parsed.operands = []expression{operand}
		return parsed, err
	case opAdd, opSubtract, opMin, opEqual, opLessThan, opAtMost, opAny:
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

// scope is what the names in a rule stand for. A nil record is a lookup that
// found nothing.
type scope struct {
	request *record
	found   map[string]*record
	item    *group // nil unless the rule has "each"
}

// group is the items for which a rule runs once.
type group struct {
	name  string
	items []*record
	by    string
	key   string // raw JSON of the field by, which all items share
}

// read returns raw JSON, or "" for a missing field. JSON null is missing, as it
// is in queries.
func (s scope) read(source, field string) (string, error) {
	switch {
	case source == requestName:
		return s.request.value(field)
	case s.item != nil && source == s.item.name:
		if s.item.by != "" {
			return s.item.key, nil
		}
		return s.item.items[0].value(field)
	}
	return s.found[source].value(field)
}

// value returns raw JSON, or "" for a missing value.
func (e expression) value(s scope) (string, error) {
	switch e.operator {
	case "":
		return e.constant, nil
	case reference:
		return s.read(e.source, e.field)
	}
	result, text, err := e.calculate(s)
	if err != nil {
		return "", err
	}
	digits := result.String()
	switch {
	case text && len(digits) <= maxDigits:
		return `"` + digits + `"`, nil
	case text:
		return "", fmt.Errorf("%s: the result has more than %d digits", e.operator, maxDigits)
	case !result.IsInt64():
		return "", fmt.Errorf("%s: %s does not fit a JSON number; store amounts of this size as text", e.operator, digits)
	}
	return digits, nil
}

// calculate returns the exact result. It is text if any input is, because an
// amount that callers write as text may not survive as a JSON number.
func (e expression) calculate(s scope) (result *big.Int, text bool, err error) {
	if e.operator == opSum {
		return e.sum(s)
	}
	a, b, text, err := e.numbers(s)
	if err != nil {
		return nil, false, err
	}
	switch {
	case e.operator == opAdd:
		result = a.Add(a, b)
	case e.operator == opSubtract:
		result = a.Sub(a, b)
	case a.Cmp(b) <= 0: // opMin
		result = a
	default:
		result = b
	}
	return result, text, nil
}

func (e expression) sum(s scope) (*big.Int, bool, error) {
	var items []*record
	field := e.field
	if e.source == requestName {
		var list string
		var err error
		list, field, _ = strings.Cut(field, ".")
		if items, err = s.request.list(list); err != nil {
			return nil, false, err
		}
	} else {
		items = s.item.items
	}
	total, text := new(big.Int), false
	for i, item := range items {
		raw, err := item.value(field)
		if err == nil && raw == "" {
			err = fmt.Errorf("field %q is missing", field)
		}
		var number *big.Int
		var isText bool
		if err == nil {
			number, isText, err = parseNumber(raw)
		}
		if err != nil {
			return nil, false, fmt.Errorf("%s %q, item %d: %w", opSum, e.source+"."+e.field, i+1, err)
		}
		total.Add(total, number)
		text = text || isText
	}
	return total, text, nil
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
	a, b, _, err := e.numbers(s)
	if err != nil {
		return false, err
	}
	if e.operator == opLessThan {
		return a.Cmp(b) < 0, nil
	}
	return a.Cmp(b) <= 0, nil
}

func (e expression) numbers(s scope) (a, b *big.Int, text bool, err error) {
	var numbers [2]*big.Int
	for i, operand := range e.operands {
		raw, err := operand.value(s)
		if err != nil {
			return nil, nil, false, err
		}
		if raw == "" {
			return nil, nil, false, operand.missing(s)
		}
		number, isText, err := parseNumber(raw)
		if err != nil {
			return nil, nil, false, operand.describe(err)
		}
		numbers[i], text = number, text || isText
	}
	return numbers[0], numbers[1], text, nil
}

// missing explains why a reference has no value.
func (e expression) missing(s scope) error {
	if found, ok := s.found[e.source]; ok && found == nil {
		return fmt.Errorf("no earlier event matches %q", e.source)
	}
	return e.describe(errors.New("is missing"))
}

func (e expression) describe(err error) error {
	if e.operator == reference {
		return fmt.Errorf("%q %w", e.source+"."+e.field, err)
	}
	return err
}

// parseNumber reads a whole number, as a JSON number or as text. Text can hold
// any size exactly. Its spelling must be the plain one, so that equal numbers
// are also equal in queries.
func parseNumber(raw string) (number *big.Int, text bool, err error) {
	text = raw[0] == '"'
	if !text && raw[0] != '-' && (raw[0] < '0' || raw[0] > '9') {
		return nil, false, errors.New("must be a whole number")
	}
	digits, err := scalarText(raw)
	if err != nil {
		return nil, false, err
	}
	if len(digits) > maxDigits {
		return nil, false, fmt.Errorf("has more than %d digits", maxDigits)
	}
	number, ok := new(big.Int).SetString(digits, 10)
	if !ok || number.String() != digits {
		return nil, false, errors.New("must be a whole number")
	}
	return number, text, nil
}

// record is an event, or an item of a list, as expressions see it.
type record struct {
	eventType string // empty for an item
	position  orisun.Position
	pending   bool              // part of the save being judged, with no position yet
	members   map[string]string // raw JSON by field; "" marks a repeated field
	lists     map[string][]*record
}

func newRecord(eventType, dateCreated, data string) (*record, error) {
	encoded, err := json.Marshal(eventType)
	if err != nil {
		return nil, err
	}
	r := &record{eventType: eventType, members: map[string]string{eventTypeKey: string(encoded), dateCreatedKey: `"` + dateCreated + `"`}}
	return r, r.addMembers(data)
}

func (r *record) addMembers(data string) error {
	return eventdata.VisitRootMembers(data, func(key, value string) bool {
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

// list returns the items of a list of objects.
func (r *record) list(field string) ([]*record, error) {
	if items, ok := r.lists[field]; ok {
		return items, nil
	}
	raw, err := r.value(field)
	if err != nil {
		return nil, err
	}
	var values []json.RawMessage
	if !strings.HasPrefix(raw, "[") || json.Unmarshal([]byte(raw), &values) != nil {
		return nil, fmt.Errorf("field %q must be a list of objects", field)
	}
	items := make([]*record, len(values))
	for i, raw := range values {
		value := strings.TrimSpace(string(raw))
		if !strings.HasPrefix(value, "{") {
			return nil, fmt.Errorf("field %q must be a list of objects", field)
		}
		items[i] = &record{members: make(map[string]string)}
		if err := items[i].addMembers(value); err != nil {
			return nil, err
		}
	}
	if r.lists == nil {
		r.lists = make(map[string][]*record)
	}
	r.lists[field] = items
	return items, nil
}
