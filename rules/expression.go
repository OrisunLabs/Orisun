package rules

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
)

// Expressions work on values that a rule already has. They never search, so
// unlike criteria they are not limited to what an index can answer.
const (
	// reference marks a value taken from something that has a name, as in
	// {"$": "account.balance"}.
	reference = "$"

	opLet     = "$let" // together with inLet
	inLet     = "in"
	opFold    = "$fold"
	opIf      = "$if"
	opAny     = "$any"
	opAll     = "$all"
	opNot     = "$not"
	opDefault = "$default"
	opEqual   = "$equal"
	opSum     = "$sum"
	opGet     = "$get"
	opCall    = "$call"
	opNewID   = "$new_id"

	// opQuote gives the JSON in it as it is, except for what opUnquote works out.
	opQuote   = "$quote"
	opUnquote = "$unquote"
	// Lists and objects are written as themselves.
	opList   = "[]"
	opObject = "{}"

	// soFar names what a fold has made of the items before the current one.
	soFar = "so_far"

	// maxDepth bounds the work of reading nested expressions.
	maxDepth = 64
)

// kind is a set of the kinds of value that an expression might yield. Kinds that
// are known in advance let a definition be refused before it judges anything.
type kind uint8

const (
	kindCondition kind = 1 << iota
	kindNumber
	kindDate
	kindMoment
	kindText // any other text
	kindList
	kindObject

	kindOrdered = kindNumber | kindDate | kindMoment
	kindSingle  = kindOrdered | kindCondition | kindText
	kindAny     = kindSingle | kindList | kindObject
)

func (k kind) String() string {
	switch k {
	case kindCondition:
		return "a condition"
	case kindNumber:
		return "a number"
	case kindDate:
		return "a date"
	case kindMoment:
		return "a moment"
	case kindText:
		return "text"
	case kindList:
		return "a list"
	case kindObject:
		return "an object"
	case kindOrdered:
		return "a number, a date, or a moment"
	case kindSingle:
		return "a single value"
	}
	return "a value"
}

// expression is a constant (no operator), a reference, or an operator with its
// operands.
type expression struct {
	operator string
	gives    kind
	constant value

	// For references and sums: where the value comes from. If local, source is a
	// name that the expression itself introduced, held at slot.
	source string
	path   []string
	local  bool
	slot   int

	// names of an object's fields, or of what $let and $fold introduce, whose
	// first name is held at slot. For $call, the function; for $round, the way.
	names    []string
	quoted   bool  // an object from a $quote
	order    []int // in which the names of a $let can be worked out
	operands []expression
	strict   *operation
}

func (e *expression) visit(visit func(*expression) error) error {
	if err := visit(e); err != nil {
		return err
	}
	for i := range e.operands {
		if err := e.operands[i].visit(visit); err != nil {
			return err
		}
	}
	return nil
}

// needs refuses an expression that can never yield one of the wanted kinds.
func (e *expression) needs(wanted kind) error {
	if e.gives&wanted == 0 {
		return fmt.Errorf("must be %s, not %s", wanted, e.gives)
	}
	return nil
}

// parser reads an expression. It is copied on the way down, so each level sees
// only the names around it.
type parser struct {
	depth  int
	locals []string // names introduced by the expression, by slot
	// inFunction is set if there is nothing but locals to refer to.
	inFunction bool
	newIDs     bool // whether $new_id has a meaning here
}

func (p parser) parse(raw string) (expression, error) {
	raw = strings.TrimSpace(raw)
	if p.depth++; p.depth > maxDepth {
		return expression{}, fmt.Errorf("expressions cannot nest deeper than %d levels", maxDepth)
	}
	switch raw[0] {
	case '[':
		items, err := parseItems(raw)
		if err != nil {
			return expression{}, err
		}
		list := expression{operator: opList, gives: kindList}
		list.operands, err = p.parseAll(items)
		return list, err
	case '{':
	default:
		text, err := scalarText(raw)
		parsed := expression{constant: scalar(raw), gives: kindOfConstant(raw, text)}
		if err == nil && parsed.gives == kindNumber {
			// Who writes 0 means the amount, however an event spells it.
			parsed.constant, err = parseNumber(raw)
		}
		return parsed, err
	}

	members := make(map[string]string)
	if err := visitObject(raw, func(name, value string) error { members[name] = value; return nil }); err != nil {
		return expression{}, err
	}
	names := slices.Sorted(maps.Keys(members))
	if !slices.ContainsFunc(names, func(name string) bool { return strings.HasPrefix(name, "$") }) {
		fields := expression{operator: opObject, gives: kindObject, names: names, operands: make([]expression, len(names))}
		for i, name := range names {
			var err error
			if fields.operands[i], err = p.parse(members[name]); err != nil {
				return expression{}, fmt.Errorf("field %q: %w", name, err)
			}
		}
		return fields, nil
	}
	operator := names[0]
	body, hasBody := members[inLet]
	if _, named := members[opLet]; named && hasBody && len(names) == 2 {
		operator = opLet
	} else if len(names) > 1 {
		return expression{}, errors.New("an expression has exactly one operator")
	} else if operator == opLet {
		return expression{}, fmt.Errorf("%s: needs %q beside it, which uses the names", opLet, inLet)
	}
	if operator == opQuote {
		// Its body is not an expression, and reading it makes one.
		quoted, err := p.parseQuoted(members[operator], 1)
		if err != nil {
			return expression{}, fmt.Errorf("%s: %w", opQuote, err)
		}
		return quoted, nil
	}
	parsed, err := p.parseOperation(operator, members[operator], body)
	if err != nil {
		return expression{}, fmt.Errorf("%s: %w", operator, err)
	}
	return parsed, nil
}

// parseQuoted reads JSON that stands for itself, whatever it means elsewhere,
// and makes it an expression that gives this JSON. Only an $unquote is worked
// out, and its result takes its place. The level counts the quotes around: as
// in Lisp, an $unquote belongs to the innermost one that it is not yet paired
// with, so quoted code can itself quote.
func (p parser) parseQuoted(raw string, level int) (expression, error) {
	raw = strings.TrimSpace(raw)
	if p.depth++; p.depth > maxDepth {
		return expression{}, fmt.Errorf("expressions cannot nest deeper than %d levels", maxDepth)
	}
	switch raw[0] {
	case '[':
		items, err := parseItems(raw)
		list := expression{operator: opList, gives: kindList, operands: make([]expression, len(items))}
		for i, item := range items {
			if err == nil {
				if list.operands[i], err = p.parseQuoted(item, level); err != nil {
					err = fmt.Errorf("item %d: %w", i+1, err)
				}
			}
		}
		return list, err
	case '{':
	default:
		text, err := scalarText(raw)
		if err != nil {
			return expression{}, err
		}
		return expression{constant: scalar(raw), gives: kindOfConstant(raw, text)}, nil
	}
	object := expression{operator: opObject, gives: kindObject, quoted: true}
	members := make(map[string]string)
	if err := visitObject(raw, func(name, value string) error { members[name] = value; return nil }); err != nil {
		return expression{}, err
	}
	inside := level
	if quote, ok := members[opQuote]; ok && len(members) == 1 && quote != "" {
		inside++
	}
	if unquote, ok := members[opUnquote]; ok {
		if len(members) > 1 {
			return expression{}, fmt.Errorf("%s has to be the only field of its object", opUnquote)
		}
		if inside--; inside == 0 {
			parsed, err := p.parse(unquote)
			if err != nil {
				err = fmt.Errorf("%s: %w", opUnquote, err)
			}
			return parsed, err
		}
	}
	for _, name := range slices.Sorted(maps.Keys(members)) {
		field, err := p.parseQuoted(members[name], inside)
		if err != nil {
			return expression{}, fmt.Errorf("field %q: %w", name, err)
		}
		object.names, object.operands = append(object.names, name), append(object.operands, field)
	}
	return object, nil
}

func kindOfConstant(raw, text string) kind {
	if raw[0] == 't' || raw[0] == 'f' {
		return kindCondition
	}
	if raw[0] != '"' {
		return kindNumber
	}
	if _, plain := decimalPlaces(text); plain {
		return kindNumber | kindText
	}
	if _, err := parseDate(text); err == nil {
		return kindDate | kindText
	}
	if _, err := parseMoment(text); err == nil {
		return kindMoment | kindText
	}
	return kindText
}

func (p parser) parseAll(items []string) ([]expression, error) {
	parsed := make([]expression, len(items))
	for i, item := range items {
		var err error
		if parsed[i], err = p.parse(item); err != nil {
			return nil, fmt.Errorf("item %d: %w", i+1, err)
		}
	}
	return parsed, nil
}

// parseOperands reads an array with one operand for each wanted kind.
func (p parser) parseOperands(raw string, wanted ...kind) ([]expression, error) {
	items, err := parseItems(raw)
	if err != nil {
		return nil, err
	}
	if len(items) != len(wanted) {
		return nil, fmt.Errorf("must have %d operands", len(wanted))
	}
	operands, err := p.parseAll(items)
	if err != nil {
		return nil, err
	}
	for i := range operands {
		if err := operands[i].needs(wanted[i]); err != nil {
			return nil, fmt.Errorf("item %d: %w", i+1, err)
		}
	}
	return operands, nil
}

func (p parser) parseOperation(operator, raw, body string) (parsed expression, err error) {
	parsed.operator = operator
	switch operator {
	case reference:
		return p.parseReference(raw)
	case opSum:
		if parsed, err = p.parseReference(raw); err == nil && len(parsed.path) == 0 {
			err = fmt.Errorf("must name a list and a field of its items, such as %q", requestName+".lines.amount")
		}
		parsed.operator, parsed.gives = opSum, kindNumber
	case opLet:
		return p.parseLet(raw, body)
	case opFold:
		return p.parseFold(raw)
	case opCall:
		return p.parseCall(raw)
	case opUnquote:
		return parsed, fmt.Errorf("has a meaning only inside %s", opQuote)
	case opNewID:
		parsed.gives = kindText
		if form, err := parseName(raw); err != nil || form != "uuid" {
			return parsed, errors.New(`must be "uuid"`)
		}
		if !p.newIDs {
			return parsed, errors.New(`can only be used in "let" and "record" of a rule`)
		}
	case opNot:
		parsed.gives = kindCondition
		var operand expression
		if operand, err = p.parse(raw); err == nil {
			err = operand.needs(kindCondition)
		}
		parsed.operands = []expression{operand}
	case opAny, opAll:
		parsed.gives = kindCondition
		items, err := parseItems(raw)
		if err == nil && len(items) == 0 {
			err = errors.New("must not be empty")
		}
		if err != nil {
			return parsed, err
		}
		parsed.operands, err = p.parseOperands(raw, slices.Repeat([]kind{kindCondition}, len(items))...)
		return parsed, err
	case opIf:
		if parsed.operands, err = p.parseOperands(raw, kindCondition, kindAny, kindAny); err == nil {
			parsed.gives = parsed.operands[1].gives | parsed.operands[2].gives
		}
	case opDefault:
		if parsed.operands, err = p.parseOperands(raw, kindAny, kindAny); err == nil {
			parsed.gives = parsed.operands[0].gives | parsed.operands[1].gives
		}
	case opEqual:
		parsed.gives = kindCondition
		parsed.operands, err = p.parseOperands(raw, kindSingle, kindSingle)
	case opGet:
		parsed.gives = kindAny
		parsed.operands, err = p.parseOperands(raw, kindObject, kindSingle)
	default:
		return p.parseStrict(operator, raw)
	}
	return parsed, err
}

func (p parser) parseReference(raw string) (expression, error) {
	path, err := parseName(raw)
	if err != nil {
		return expression{}, err
	}
	steps := strings.Split(path, ".")
	if slices.Contains(steps, "") {
		return expression{}, fmt.Errorf(`%q must have the form "name.field"`, path)
	}
	parsed := expression{operator: reference, gives: kindAny, source: steps[0], path: steps[1:]}
	// The nearest name wins, which only matters for so_far.
	for slot := len(p.locals) - 1; slot >= 0; slot-- {
		if p.locals[slot] == parsed.source {
			parsed.local, parsed.slot = true, slot
			return parsed, nil
		}
	}
	if p.inFunction {
		return expression{}, fmt.Errorf("unknown name %q", parsed.source)
	}
	switch {
	case parsed.source == requestName && len(parsed.path) == 0:
		parsed.gives = kindObject
	case len(parsed.path) > 0 && parsed.path[0] == eventTypeKey:
		parsed.gives = kindText
	case len(parsed.path) > 0 && parsed.path[0] == dateCreatedKey:
		parsed.gives = kindMoment
	}
	return parsed, nil
}

// introduce adds a name that the expression can refer to.
func (p *parser) introduce(name string) error {
	if err := validateName(name); err != nil {
		return err
	}
	if slices.Contains(p.locals, name) {
		return fmt.Errorf("%q already has a meaning here", name)
	}
	p.locals = append(slices.Clip(p.locals), name)
	return nil
}

// parseLet reads named steps. JSON objects have no order, and databases do not
// keep the written one, so a step can use any other as long as none goes round.
func (p parser) parseLet(raw, body string) (expression, error) {
	parsed := expression{operator: opLet, slot: len(p.locals)}
	steps := make(map[string]string)
	if err := visitObject(raw, func(name, value string) error { steps[name] = value; return nil }); err != nil {
		return parsed, err
	}
	if len(steps) == 0 {
		return parsed, errors.New("must name at least one step")
	}
	parsed.names = slices.Sorted(maps.Keys(steps))
	for _, name := range parsed.names {
		if err := p.introduce(name); err != nil {
			return parsed, err
		}
	}
	uses := make([][]int, len(parsed.names))
	for i, name := range parsed.names {
		step, err := p.parse(steps[name])
		if err != nil {
			return parsed, fmt.Errorf("%q: %w", name, err)
		}
		_ = step.visit(func(e *expression) error {
			if other := e.slot - parsed.slot; e.local && other >= 0 && other < len(parsed.names) {
				uses[i] = append(uses[i], other)
			}
			return nil
		})
		parsed.operands = append(parsed.operands, step)
	}
	var err error
	if parsed.order, err = dependencyOrder(parsed.names, uses); err != nil {
		return parsed, err
	}
	in, err := p.parse(body)
	if err != nil {
		return parsed, fmt.Errorf("%s: %w", inLet, err)
	}
	parsed.operands, parsed.gives = append(parsed.operands, in), in.gives
	return parsed, nil
}

// dependencyOrder lists indexes so that each follows those it uses.
func dependencyOrder(names []string, uses [][]int) ([]int, error) {
	const visiting, done = 1, 2
	state := make([]int, len(names))
	order := make([]int, 0, len(names))
	var visit func(i int) error
	visit = func(i int) error {
		switch state[i] {
		case visiting:
			return fmt.Errorf("%q depends on itself", names[i])
		case done:
			return nil
		}
		state[i] = visiting
		for _, used := range uses[i] {
			if err := visit(used); err != nil {
				return err
			}
		}
		state[i] = done
		order = append(order, i)
		return nil
	}
	for i := range names {
		if err := visit(i); err != nil {
			return nil, err
		}
	}
	return order, nil
}

func (p parser) parseFold(raw string) (expression, error) {
	parsed := expression{operator: opFold, slot: len(p.locals), gives: kindAny}
	parts := make(map[string]string)
	err := visitObject(raw, func(name, value string) error {
		if !slices.Contains([]string{"in", "as", "start", "next"}, name) {
			return fmt.Errorf("unknown field %q", name)
		}
		parts[name] = value
		return nil
	})
	if err != nil {
		return parsed, err
	}
	if len(parts) != 4 {
		return parsed, errors.New("in, as, start, and next are required")
	}
	in, err := p.parse(parts["in"])
	if err == nil {
		err = in.needs(kindList)
	}
	if err != nil {
		return parsed, fmt.Errorf("in: %w", err)
	}
	start, err := p.parse(parts["start"])
	if err != nil {
		return parsed, fmt.Errorf("start: %w", err)
	}
	item, err := parseName(parts["as"])
	if err == nil {
		err = p.introduce(item)
	}
	if err != nil {
		return parsed, fmt.Errorf("as: %w", err)
	}
	p.locals = append(slices.Clip(p.locals), soFar) // folds inside one another each have theirs
	next, err := p.parse(parts["next"])
	if err != nil {
		return parsed, fmt.Errorf("next: %w", err)
	}
	parsed.names = []string{item, soFar}
	parsed.operands = []expression{in, start, next}
	parsed.gives = start.gives | next.gives
	return parsed, nil
}

func (p parser) parseCall(raw string) (expression, error) {
	parsed := expression{operator: opCall, gives: kindAny}
	items, err := parseItems(raw)
	if err != nil {
		return parsed, err
	}
	if len(items) == 0 {
		return parsed, errors.New("must start with the name of a function")
	}
	name, err := parseName(strings.TrimSpace(items[0]))
	if err != nil {
		return parsed, fmt.Errorf("the name of the function: %w", err)
	}
	parsed.names = []string{name}
	parsed.operands, err = p.parseAll(items[1:])
	return parsed, err
}

// operation is an operator that needs all of its operands and only them.
type operation struct {
	needs []kind
	gives kind
	// apply receives each operand as its kind: *number, day, []value, object, or
	// ordered; text for kindSingle, and any value for kindAny.
	apply func(work *work, operands []any) (value, error)
}

func (p parser) parseStrict(operator, raw string) (parsed expression, err error) {
	parsed.operator = operator
	if operator == opRound {
		return p.parseRound(raw)
	}
	strict := operations[operator]
	if strict == nil {
		return parsed, errors.New("unknown operator")
	}
	parsed.strict, parsed.gives = strict, strict.gives
	if len(strict.needs) == 1 {
		operand, err := p.parse(raw)
		parsed.operands = []expression{operand}
		if err == nil {
			err = operand.needs(strict.needs[0])
		}
		return parsed, err
	}
	if parsed.operands, err = p.parseOperands(raw, strict.needs...); err != nil {
		return parsed, err
	}
	if strict.needs[0] == kindOrdered {
		a, b := parsed.operands[0].gives&kindOrdered, parsed.operands[1].gives&kindOrdered
		if a&b == 0 {
			return parsed, fmt.Errorf("cannot compare %s with %s", a, b)
		}
		if parsed.gives == kindOrdered {
			parsed.gives = a & b
		}
	}
	return parsed, nil
}

// parseRound reads a value, a number of decimal places, and the way to round,
// which is fixed so that a definition shows it.
func (p parser) parseRound(raw string) (parsed expression, err error) {
	parsed.operator, parsed.gives = opRound, kindNumber
	items, err := parseItems(raw)
	if err != nil {
		return parsed, err
	}
	if len(items) != 3 {
		return parsed, errors.New("must have 3 operands")
	}
	how, err := parseName(strings.TrimSpace(items[2]))
	if parsed.strict = roundings[how]; err != nil || parsed.strict == nil {
		return parsed, fmt.Errorf("item 3: must be %q, %q, %q, or %q", roundHalfUp, roundHalfEven, roundDown, roundUp)
	}
	if parsed.operands, err = p.parseAll(items[:2]); err != nil {
		return parsed, err
	}
	for i := range parsed.operands {
		if err := parsed.operands[i].needs(parsed.strict.needs[i]); err != nil {
			return parsed, fmt.Errorf("item %d: %w", i+1, err)
		}
	}
	return parsed, nil
}

func parseItems(raw string) ([]string, error) {
	items, err := parseRawArray(raw)
	texts := make([]string, len(items))
	for i, item := range items {
		texts[i] = string(item)
	}
	return texts, err
}

func parseCondition(raw string) (expression, error) {
	condition, err := parser{}.parse(raw)
	if err == nil {
		err = condition.needs(kindCondition)
	}
	return condition, err
}
