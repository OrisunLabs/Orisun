package notation

import (
	"errors"
	"slices"
	"strconv"
	"strings"

	"github.com/OrisunLabs/Orisun/orisun"
	"github.com/OrisunLabs/Orisun/rules"
)

// maxDepth protects the stack. Definitions have a much lower limit of their own.
const maxDepth = 1000

// Read turns text into definitions, in the order written. Each one is checked as
// it would be when saved, except that the functions it calls may be elsewhere.
// Layout has no meaning.
func Read(source string) (definitions []Definition, err error) {
	tokens, err := tokenize(source)
	if err != nil {
		return nil, err
	}
	r := &reader{tokens: tokens}
	defer func() {
		if problem := recover(); problem != nil {
			syntax, ok := problem.(syntaxError)
			if !ok {
				panic(problem)
			}
			definitions, err = nil, syntax.error
		}
	}()
	seen := make(map[string]bool)
	for r.peek().kind != endToken {
		line := r.peek().line
		var definition Definition
		var data node
		var name string
		switch {
		case r.takeWord("rule"):
			definition.EventType = orisun.RuleDefinedEventType
			data = r.rule()
			name = "rule " + data.member("rule").text
		case r.takeWord("function"):
			definition.EventType = orisun.FunctionDefinedEventType
			data = r.function()
			name = "function " + data.member("function").text
		case r.takeWord("type"):
			definition.EventType = orisun.TypeDefinedEventType
			data = r.typed()
			name = "type " + data.member("type").text
		case r.takeWord("view"):
			definition.EventType = orisun.ViewDefinedEventType
			data = r.view()
			name = "view " + data.member("view").text
		case r.takeWord("reaction"):
			definition.EventType = orisun.ReactionDefinedEventType
			data = r.reaction()
			name = "reaction " + data.member("reaction").text
		default:
			r.fail(`expected "rule", "function", "type", "view", or "reaction", not %s`, r.peek())
		}
		if seen[name] {
			return nil, lineError(line, "%s is defined twice", name)
		}
		seen[name] = true
		var out strings.Builder
		data.writeJSON(&out)
		definition.Data = out.String()
		if _, err := rules.ParseNewChange(definition.EventType, definition.Data); err != nil {
			return nil, lineError(line, "%s: %w", name, err)
		}
		definitions = append(definitions, definition)
	}
	return definitions, nil
}

// definitionWords start a definition.
var definitionWords = []string{"rule", "function", "type", "view", "reaction"}

// syntaxError unwinds the reader, which stops at the first mistake.
type syntaxError struct{ error }

type reader struct {
	tokens []token
	at     int
	depth  int
}

func (r *reader) fail(format string, args ...any) {
	panic(syntaxError{lineError(r.peek().line, format, args...)})
}

func (r *reader) peek() token { return r.tokens[r.at] }

func (r *reader) following() token { return r.tokens[min(r.at+1, len(r.tokens)-1)] }

func (r *reader) startsLine() bool { return r.at == 0 || r.tokens[r.at-1].line < r.peek().line }

func (r *reader) take() token {
	t := r.peek()
	if t.kind != endToken {
		r.at++
	}
	return t
}

func (t token) is(symbol string) bool { return t.kind == symbolToken && t.text == symbol }

func (r *reader) takeSymbol(symbol string) bool {
	if r.peek().is(symbol) {
		r.at++
		return true
	}
	return false
}

func (r *reader) expect(symbol string) {
	if !r.takeSymbol(symbol) {
		r.fail("expected %q, not %s", symbol, r.peek())
	}
}

// isWord reports whether a word of the notation comes next. Before "=", ":", or
// "." it is a name that somebody gave.
func (r *reader) isWord(word string) bool {
	t, after := r.peek(), r.following()
	return t.kind == nameToken && !t.quoted && t.text == word && !after.is("=") && !after.is(":") && !after.is(".")
}

func (r *reader) takeWord(word string) bool {
	if r.isWord(word) {
		r.at++
		return true
	}
	return false
}

func (r *reader) expectWord(word string) {
	if !r.takeWord(word) {
		r.fail("expected %q, not %s", word, r.peek())
	}
}

// name reads a name that something is called by within a definition.
func (r *reader) name() string {
	t := r.peek()
	if t.kind != nameToken {
		r.fail("expected a name, not %s", t)
	}
	if t.joined {
		first, second, _ := strings.Cut(t.text, "-")
		r.fail("%s is ambiguous: write %q with spaces to subtract, or put a name in backticks", t, first+" - "+second)
	}
	return r.take().text
}

// title reads the name of a rule, a function, or an event type.
func (r *reader) title() string {
	if t := r.peek(); t.kind != nameToken {
		r.fail("expected a name, not %s", t)
	}
	return r.take().text
}

// path reads names that are joined by dots.
func (r *reader) path() string {
	path := r.name()
	for r.peek().is(".") {
		r.at++
		path += "." + r.name()
	}
	return path
}

func (r *reader) function() (data node) {
	if t := r.peek(); t.kind == nameToken && !t.quoted {
		if _, known := rules.Operands("$" + t.text); known || reserved[t.text] {
			r.fail("%s already has a meaning: choose another name, or put it in backticks here and in every call", t)
		}
	}
	data.set("function", text(r.title()))
	of := list()
	r.expect("(")
	for !r.takeSymbol(")") {
		if len(of.items) > 0 {
			r.expect(",")
		}
		of.items = append(of.items, text(r.name()))
	}
	data.set("of", of)
	r.expect("=")
	data.set("is", r.expression())
	return data
}

// parts are what a definition says, by the name that each has in JSON.
type parts map[string]*node

// once refuses to overwrite a part, and add collects one that repeats.
func (p parts) once(r *reader, part string, value node) {
	if p[part] != nil {
		r.fail("%q is written twice", part)
	}
	p[part] = &value
}

func (p parts) add(r *reader, part, name string, value node) {
	if p[part] == nil {
		p[part] = &node{kind: '{'}
	}
	if p[part].member(name) != nil {
		r.fail("%s %q is written twice", part, name)
	}
	p[part].set(name, value)
}

// appendTo collects values in a list.
func (p parts) appendTo(part string, value node) {
	if p[part] == nil {
		p[part] = &node{kind: '['}
	}
	p[part].items = append(p[part].items, value)
}

// moveTo writes the parts in an order.
func (p parts) moveTo(data *node, order []string) {
	for _, part := range order {
		if p[part] != nil {
			data.set(part, *p[part])
		}
	}
}

// decision reads a part that rules and views share.
func (r *reader) decision(p parts) bool {
	switch {
	case r.takeWord("each"):
		name := r.name()
		r.expectWord("in")
		var from node
		from.set("in", text(r.path()))
		if r.takeWord("by") {
			from.set("by", text(r.path()))
		}
		p.once(r, "each", operation(name, from))
	case r.takeWord("find"):
		name := r.name()
		r.expect("=")
		p.add(r, "find", name, r.lookup())
	case r.takeWord("let"):
		name := r.name()
		r.expect("=")
		p.add(r, "let", name, r.expression())
	case r.takeWord("when"):
		p.once(r, "when", r.expression())
	default:
		return false
	}
	return true
}

// endDefinition is called where no part of a definition follows.
func (r *reader) endDefinition(kind, example string) {
	if t := r.peek(); t.kind != endToken && !slices.ContainsFunc(definitionWords, r.isWord) {
		r.fail("expected a part of the %s, such as %q, not %s", kind, example, t)
	}
}

func (r *reader) rule() (data node) {
	data.set("rule", text(r.title()))
	r.expectWord("on")
	data.set("on", text(r.title()))
	parts := make(parts)
	for {
		switch {
		case r.decision(parts):
		case r.takeWord("id"):
			parts.once(r, "id", text(r.path()))
		case r.takeWord("require"):
			var before []node
			if required := parts["require"]; required != nil {
				before = required.items
			}
			parts.appendTo("require", r.requirement(before))
		case r.takeWord("record"):
			parts.appendTo("record", r.recorded())
		case r.takeWord("takes_over"):
			parts.appendTo("takes_over", text(r.title()))
			for r.takeSymbol(",") {
				parts.appendTo("takes_over", text(r.title()))
			}
		default:
			r.endDefinition("rule", "require")
			parts.moveTo(&data, ruleParts)
			return data
		}
	}
}

// recorded reads a fact. Only a definition can get all its fields at once.
func (r *reader) recorded() (event node) {
	if !r.following().is("=") {
		return r.event()
	}
	event.set(eventTypeKey, text(r.title()))
	r.expect("=")
	event.set(wholeKey, r.expression())
	return event
}

// event reads a type and its fields.
func (r *reader) event() (event node) {
	return r.sent(nil)
}

func (r *reader) braced() node {
	if !r.peek().is("{") {
		r.fail("expected the fields in braces, not %s", r.peek())
	}
	return r.object()
}

// requirement reads a condition that follows others, and keeps their order.
func (r *reader) requirement(before []node) (item node) {
	if r.peek().kind != stringToken {
		r.fail("expected what is required in quotes, not %s", r.peek())
	}
	name := r.take().text
	if slices.ContainsFunc(before, func(other node) bool { return other.member(name) != nil }) {
		r.fail("require %q is written twice", name)
	}
	r.expect(":")
	item.set(name, r.expression())
	return item
}

// ruleParts are in the order in which a rule reads best.
var ruleParts = []string{"id", "each", "find", "let", "when", "require", "record", "takes_over"}

// lookup reads "last A or B where field == value and ...", once or more.
func (r *reader) lookup() node {
	lookup := list()
	r.expectWord("last")
	for {
		criterion := node{kind: '{'}
		another := false
		if !r.takeWord("any") {
			types := list(text(r.title()))
			for !another && r.takeWord("or") {
				if another = r.takeWord("last"); !another {
					types.items = append(types.items, text(r.title()))
				}
			}
			if len(types.items) == 1 {
				types = types.items[0]
			}
			criterion.set(eventTypeKey, types)
		}
		if !another && r.takeWord("where") {
			r.term(&criterion)
			for r.takeWord("and") {
				r.term(&criterion)
			}
		}
		lookup.items = append(lookup.items, criterion)
		if !another && r.takeWord("or") {
			r.expectWord("last")
			another = true
		}
		if !another {
			return lookup
		}
	}
}

func (r *reader) term(criterion *node) {
	key := r.path()
	known := criterion.member(key)
	symbol := r.peek()
	limit := map[string]string{"<=": atMost, ">=": atLeast}[symbol.text]
	if symbol.kind != symbolToken || limit == "" && symbol.text != "==" {
		r.fail("a lookup compares a field with ==, <=, or >=, not %s", symbol)
	}
	r.take()
	value := r.binary(addLevel)
	switch {
	case known != nil && (limit == "" || known.member(atMost) == nil && known.member(atLeast) == nil || known.member(limit) != nil):
		r.fail("%q is already compared; only one <= and one >= can go together", key)
	case limit == "":
		criterion.set(key, value)
	case known != nil:
		known.set(limit, value)
	default:
		criterion.set(key, operation(limit, value))
	}
}

// expression reads anything that gives a value.
func (r *reader) expression() (read node) {
	if r.depth++; r.depth > maxDepth {
		r.fail("expressions are nested too deep")
	}
	defer func() { r.depth-- }()
	switch {
	case r.peek().kind == nameToken && r.following().is("="):
		var steps node
		for r.peek().kind == nameToken && r.following().is("=") {
			name := r.name()
			if steps.member(name) != nil {
				r.fail("%q is written twice", name)
			}
			r.expect("=")
			steps.set(name, r.expression())
		}
		if !r.startsExpression() {
			r.fail("expected a value that uses the steps above, not %s", r.peek())
		}
		read.set("$let", steps)
		read.set("in", r.expression())
		return read
	case r.takeWord("if"):
		condition := r.expression()
		r.expectWord("then")
		yes := r.expression()
		r.expectWord("else")
		return operation("$if", list(condition, yes, r.expression()))
	case r.takeWord("fold"):
		item := r.name()
		var fold node
		r.expectWord("in")
		fold.set("in", r.expression())
		fold.set("as", text(item))
		r.expectWord("from")
		fold.set("start", r.expression())
		r.expectWord("next")
		fold.set("next", r.expression())
		return operation("$fold", fold)
	}
	return r.either(orLevel)
}

// startsExpression only improves a message: names that start a new definition
// also pass, and fail later.
func (r *reader) startsExpression() bool {
	t := r.peek()
	return t.kind != endToken && (t.kind != symbolToken || strings.Contains("([{-", t.text))
}

// either reads conditions joined by "or", or by "and".
func (r *reader) either(level int) node {
	word, operator, operand := "or", "$any", func() node { return r.either(andLevel) }
	if level == andLevel {
		word, operator, operand = "and", "$all", r.negation
	}
	conditions := list(operand())
	for r.takeWord(word) {
		conditions.items = append(conditions.items, operand())
	}
	if len(conditions.items) == 1 {
		return conditions.items[0]
	}
	return operation(operator, conditions)
}

func (r *reader) negation() node {
	negated := false
	for r.takeWord("not") {
		// Two in a row are written only by mistake, and would need a stack.
		if negated {
			r.fail("%q is written twice", "not")
		}
		negated = true
	}
	condition := r.binary(compareLevel)
	if negated {
		return operation("$not", condition)
	}
	return condition
}

// binary reads operators of a level, whose operands are of the next one.
func (r *reader) binary(level int) node {
	if level == tightLevel {
		return r.single()
	}
	left := r.binary(level + 1)
	for {
		symbol := r.peek()
		if symbol.kind != symbolToken {
			return left
		}
		// These three have no operator of their own.
		negated, swapped := symbol.text == "!=", symbol.text == ">" || symbol.text == ">="
		wanted := map[string]string{"!=": "==", ">": "<", ">=": "<="}[symbol.text]
		if wanted == "" {
			wanted = symbol.text
		}
		i := slices.IndexFunc(infixes, func(known infix) bool { return known.symbol == wanted && known.level == level })
		if i < 0 {
			return left
		}
		if after := r.following(); symbol.text == "-" && r.startsLine() && after.kind == numberToken && !after.spaced {
			r.fail("-%s starts a line: put a space after - to subtract, or parentheses around a negative number", after.text)
		}
		r.take()
		right := r.binary(level + 1)
		if swapped {
			left, right = right, left
		}
		left = operation(infixes[i].operator, list(left, right))
		if negated {
			left = operation("$not", left)
		}
		if level == compareLevel {
			if slices.Contains([]string{"<", "<=", "==", "!=", ">", ">="}, r.peek().text) && r.peek().kind == symbolToken {
				r.fail("comparisons cannot be chained: join two of them with %q", "and")
			}
			return left
		}
	}
}

func (r *reader) single() node {
	t := r.peek()
	switch {
	case t.kind == stringToken:
		return text(r.take().text)
	case t.kind == numberToken:
		return r.number("")
	case t.is("-") && r.following().kind == numberToken:
		r.take()
		return r.number("-")
	case r.takeSymbol("("):
		inside := r.expression()
		r.expect(")")
		return inside
	case r.takeSymbol("["):
		return list(r.values("]", r.expression)...)
	case t.is("{"):
		return r.object()
	case t.kind != nameToken:
		r.fail("expected a value, not %s", t)
	case !t.quoted && (t.text == "true" || t.text == "false"):
		return node{text: r.take().text}
	case !t.quoted && t.text == "null":
		r.fail("null equals nothing: use default(value, other) for a value that can be missing")
	case !t.quoted && (t.text == "and" || t.text == "or"):
		r.fail("expected a value, not %s", t)
	case !t.quoted && reserved[t.text]:
		r.fail("put %s and what follows in parentheses here", t)
	}
	if after := r.following(); after.is("(") && !after.spaced {
		return r.call()
	}
	return operation("$", text(r.path()))
}

// quoted reads JSON that stands for itself. Its field names can be anything, and
// unquote(...) is the only thing in it that is worked out.
func (r *reader) quoted() node {
	if r.depth++; r.depth > maxDepth {
		r.fail("expressions are nested too deep")
	}
	defer func() { r.depth-- }()
	t := r.peek()
	switch {
	case t.is("{"):
		return r.fields(r.name, r.quoted)
	case r.takeSymbol("["):
		return list(r.values("]", r.quoted)...)
	case t.kind == nameToken && !t.quoted && t.text == "unquote" && r.following().is("("):
		r.take()
		r.take()
		inside := r.expression()
		r.expect(")")
		return operation(unquote, inside)
	case t.kind == stringToken, t.kind == numberToken, t.is("-") && r.following().kind == numberToken,
		t.kind == nameToken && !t.quoted && (t.text == "true" || t.text == "false"):
		return r.single()
	}
	r.fail("expected quoted JSON or unquote(...), not %s", t)
	return node{}
}

func (r *reader) number(sign string) node {
	digits := sign + r.peek().text
	if n, err := strconv.ParseInt(digits, 10, 64); err != nil || strconv.FormatInt(n, 10) != digits {
		r.fail("%s must be a plain 64-bit integer; put other numbers in quotes", digits)
	}
	r.take()
	return node{text: digits}
}

// values reads what stands between brackets, after the first one.
func (r *reader) values(closing string, value func() node) []node {
	var values []node
	for !r.takeSymbol(closing) {
		if len(values) > 0 {
			r.expect(",")
			if r.takeSymbol(closing) {
				break
			}
		}
		values = append(values, value())
	}
	return values
}

func (r *reader) object() node {
	return r.fields(func() string {
		name := r.name()
		if strings.HasPrefix(name, "$") {
			r.fail("field %q: names that start with $ belong to Orisun", name)
		}
		return name
	}, r.expression)
}

// fields reads names and what they stand for, which need no comma at the end of a
// line.
func (r *reader) fields(field func() string, value func() node) node {
	object := node{kind: '{'}
	if r.depth++; r.depth > maxDepth {
		r.fail("expressions are nested too deep")
	}
	defer func() { r.depth-- }()
	r.expect("{")
	for !r.takeSymbol("}") {
		if len(object.items) > 0 && !r.takeSymbol(",") && !r.startsLine() {
			r.fail("expected a comma or a new line, not %s", r.peek())
		}
		if r.takeSymbol("}") {
			break
		}
		name := field()
		if object.member(name) != nil {
			r.fail("field %q is written twice", name)
		}
		r.expect(":")
		object.set(name, value())
	}
	return object
}

// call reads a name and the values in parentheses after it: an operation of
// Orisun, or else a function of the application.
func (r *reader) call() node {
	name := r.take()
	r.expect("(")
	operator := "$" + name.text
	count, known := rules.Operands(operator)
	switch {
	case name.quoted || !known:
		return operation("$call", list(append([]node{text(name.text)}, r.values(")", r.expression)...)...))
	case operator == quote:
		quoted := r.quoted()
		r.expect(")")
		return operation(operator, quoted)
	case operator == unquote:
		r.fail("%s has a meaning only inside quote", name)
	case operator == "$sum":
		path := text(r.path())
		r.expect(")")
		return operation(operator, path)
	case operator == "$new_id":
		form := text(r.name())
		r.expect(")")
		return operation(operator, form)
	case operator == "$round":
		operands := list(r.expression())
		r.expect(",")
		operands.items = append(operands.items, r.expression())
		r.expect(",")
		operands.items = append(operands.items, text(r.name()))
		r.expect(")")
		return operation(operator, operands)
	case operator == "$any" || operator == "$all":
		return operation(operator, list(r.values(")", r.expression)...))
	case count == 0 || operator == "$if" || operator == "$not" || slices.ContainsFunc(infixes, func(known infix) bool { return known.operator == operator }):
		r.fail("%s cannot be called: it is written in a form of its own", name)
	}
	operands := r.values(")", r.expression)
	if len(operands) != count {
		r.fail("%s takes %d values, not %d", name, count, len(operands))
	}
	if count == 1 {
		return operation(operator, operands[0])
	}
	return operation(operator, list(operands...))
}

var errNotDefinition = errors.New("only $RuleDefined, $FunctionDefined, $TypeDefined, $ViewDefined, and $ReactionDefined can be written as text")
