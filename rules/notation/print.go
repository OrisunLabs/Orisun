package notation

import (
	"fmt"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/OrisunLabs/Orisun/orisun"
	"github.com/OrisunLabs/Orisun/rules"
)

// lineWidth is how long a line gets before it is broken up.
const lineWidth = 96

// Print turns a definition into text that Read turns back into the same one.
// Named steps come after those they use, because a database may have put them in
// another order.
func Print(definition Definition) (string, error) {
	var print func(*strings.Builder, *node)
	switch definition.EventType {
	case orisun.RuleDefinedEventType:
		print = printRule
	case orisun.FunctionDefinedEventType:
		print = printFunction
	case orisun.TypeDefinedEventType:
		print = printType
	case orisun.ViewDefinedEventType:
		print = printView
	case orisun.ReactionDefinedEventType:
		print = printReaction
	default:
		return "", errNotDefinition
	}
	if _, err := rules.ParseChange(definition.EventType, definition.Data); err != nil {
		return "", err
	}
	data, err := readJSON(definition.Data)
	if err != nil {
		return "", err
	}
	data.markQuoted(0)
	var out strings.Builder
	print(&out, &data)
	return out.String(), nil
}

func printFunction(out *strings.Builder, data *node) {
	var of []string
	for _, name := range data.member("of").items {
		of = append(of, quoteName(name.string()))
	}
	head := "function " + quoteFunction(data.member("function").string()) + "(" + strings.Join(of, ", ") + ") ="
	is := data.member("is")
	if body, ok := is.flat(looseLevel); ok && width(head)+1+width(body) <= lineWidth {
		out.WriteString(head + " " + body + "\n")
		return
	}
	out.WriteString(head + is.printBelow(looseLevel, 1) + "\n")
}

// printPart writes a part of a definition that is an expression.
func printPart(out *strings.Builder, indent int, head string, value *node) {
	out.WriteString(newLine(indent) + head)
	out.WriteString(after(value.print(looseLevel, indent+1, 2*indent+width(head)+1)))
}

// printDecision writes a part that rules and views share.
func printDecision(out *strings.Builder, indent int, name string, value *node) {
	switch name {
	case "each":
		from := value.items[0]
		out.WriteString(newLine(indent) + "each " + quoteName(value.names[0]) + " in " + quotePath(from.member("in").string()))
		if by := from.member("by"); by != nil {
			out.WriteString(" by " + quotePath(by.string()))
		}
	case "find":
		for _, i := range value.stepOrder() {
			printLookup(out, indent, "find "+quoteName(value.names[i])+" =", &value.items[i])
		}
	case "let":
		for _, i := range value.stepOrder() {
			printPart(out, indent, "let "+quoteName(value.names[i])+" =", &value.items[i])
		}
	case "when":
		printPart(out, indent, "when", value)
	}
}

func printRule(out *strings.Builder, data *node) {
	out.WriteString("rule " + quoteTitle(data.member("rule").string()) + " on " + quoteTitle(data.member("on").string()))
	for _, name := range ruleParts {
		value := data.member(name)
		if value == nil {
			continue
		}
		switch name {
		case "id":
			out.WriteString(newLine(1) + "id " + quotePath(value.string()))
		case "require":
			printRequire(out, value)
		case "record":
			for _, fact := range value.items {
				if whole := fact.member(wholeKey); whole != nil {
					printPart(out, 1, "record "+quoteTitle(fact.member(eventTypeKey).string())+" =", whole)
				} else {
					printEvent(out, "record", fact)
				}
			}
		case "takes_over":
			var types []string
			for _, eventType := range value.items {
				types = append(types, quoteTitle(eventType.string()))
			}
			out.WriteString(newLine(1) + "takes_over " + strings.Join(types, ", "))
		default:
			printDecision(out, 1, name, value)
		}
	}
	out.WriteByte('\n')
}

func printRequire(out *strings.Builder, required *node) {
	for i := range required.items {
		item := &required.items[i]
		printPart(out, 1, "require "+text(item.names[0]).text+":", &item.items[0])
	}
}

func printEvent(out *strings.Builder, word string, fact node) { printSent(out, word, fact, "") }

func printSent(out *strings.Builder, word string, fact node, to string) {
	fields := node{kind: '{'}
	for i, name := range fact.names {
		if name != eventTypeKey {
			fields.set(name, fact.items[i])
		}
	}
	out.WriteString(newLine(1) + word + " " + quoteTitle(fact.member(eventTypeKey).string()) + to + " ")
	if len(fields.items) == 0 {
		out.WriteString("{}")
		return
	}
	out.WriteString(fields.printFields(2))
}

func printLookup(out *strings.Builder, indent int, head string, lookup *node) {
	var criteria [][]string // each as its event types, then its terms
	for i := range lookup.items {
		criterion := &lookup.items[i]
		types := "any"
		var terms []string
		for j, key := range criterion.names {
			value := &criterion.items[j]
			if key == eventTypeKey && (value.kind == '[' || value.isText()) {
				names := value.items
				if value.kind != '[' {
					names = []node{*value}
				}
				var quoted []string
				for _, name := range names {
					quoted = append(quoted, quoteEventType(name.string()))
				}
				if types = strings.Join(quoted, " or "); 2*(indent+1)+len("or last ")+width(types) > lineWidth {
					types = strings.Join(quoted, newLine(indent+2)+"or ")
				}
				continue
			}
			compare := func(symbol string, with *node) {
				terms = append(terms, quotePath(key)+" "+symbol+" "+with.print(addLevel, indent+3, 2*indent+2+width(key)+4))
			}
			lowest, highest := value.member(atLeast), value.member(atMost)
			if lowest == nil && highest == nil || !isLimits(value) {
				compare("==", value)
				continue
			}
			if lowest != nil {
				compare(">=", lowest)
			}
			if highest != nil {
				compare("<=", highest)
			}
		}
		criteria = append(criteria, append([]string{types}, terms...))
	}
	join := func(between, and string) string {
		var all []string
		for _, criterion := range criteria {
			written := "last " + criterion[0]
			if len(criterion) > 1 {
				written += between + "where " + strings.Join(criterion[1:], and)
			}
			all = append(all, written)
		}
		return strings.Join(all, between+"or ")
	}
	out.WriteString(newLine(indent) + head)
	if line := join(" ", " and "); !strings.Contains(line, "\n") && 2*indent+width(head)+1+width(line) <= lineWidth {
		out.WriteString(" " + line)
	} else if line := join(newLine(indent+1), " and "); width(line) <= lineWidth {
		out.WriteString(newLine(indent+1) + line)
	} else {
		out.WriteString(newLine(indent+1) + join(newLine(indent+1), newLine(indent+2)+"and "))
	}
}

// isLimits tells the limits of a field from a condition that it must equal.
func isLimits(value *node) bool {
	for i, name := range value.names {
		if name != atLeast && name != atMost || value.items[i].kind == '[' {
			return false
		}
	}
	return true
}

func width(s string) int { return utf8.RuneCountInString(s[strings.LastIndexByte(s, '\n')+1:]) }

func newLine(indent int) string { return "\n" + strings.Repeat("  ", indent) }

// after puts a space before a value, unless it starts on a line of its own.
func after(value string) string {
	if strings.HasPrefix(value, "\n") {
		return value
	}
	return " " + value
}

// operator returns what an object does, or nothing if it is only an object.
func (n *node) operator() string {
	if n.quoted {
		return ""
	}
	if n.kind == '{' && n.member("$let") != nil {
		return "$let"
	}
	if n.kind == '{' && len(n.names) == 1 && strings.HasPrefix(n.names[0], "$") {
		return n.names[0]
	}
	return ""
}

// level says how loosely the expression holds together, and its operator.
func (n *node) level() (level int, known *infix) {
	switch operator := n.operator(); operator {
	case "$let", "$if", "$fold":
		return looseLevel, nil
	case "$any", "$all":
		if len(n.items[0].items) == 1 {
			return tightLevel, nil // written as a call
		}
		if operator == "$any" {
			return orLevel, nil
		}
		return andLevel, nil
	case "$not":
		if n.items[0].operator() == "$equal" {
			return compareLevel, &infix{symbol: "!=", level: compareLevel}
		}
		return notLevel, nil
	default:
		for i := range infixes {
			if infixes[i].operator == operator {
				return infixes[i].level, &infixes[i]
			}
		}
	}
	return tightLevel, nil
}

// sides returns the operands of an infix operator and the level each needs.
func (n *node) sides(known *infix) (left, right *node, leftLevel int) {
	pair := &n.items[0]
	if known.symbol == "!=" {
		pair = &pair.items[0]
	}
	leftLevel = known.level
	if known.level == compareLevel {
		leftLevel++ // comparisons cannot be chained
	}
	return &pair.items[0], &pair.items[1], leftLevel
}

// call returns how an operation is called, and its values that are expressions.
// The last return value is a word that follows them.
func (n *node) call() (name string, values []node, word string) {
	operator, operand := n.operator(), n.items[0]
	name = strings.TrimPrefix(operator, "$")
	switch operator {
	case "$call":
		return quoteFunction(operand.items[0].string()), operand.items[1:], ""
	case "$sum":
		return name, nil, quotePath(operand.string())
	case "$new_id":
		return name, nil, quoteName(operand.string())
	case "$round":
		return name, operand.items[:2], quoteName(operand.items[2].string())
	}
	if count, _ := rules.Operands(operator); count == 1 {
		return name, []node{operand}, ""
	}
	return name, operand.items, ""
}

// flat writes an expression on one line, unless it has steps.
func (n *node) flat(around int) (string, bool) {
	level, known := n.level()
	if level < around {
		inside, ok := n.flat(looseLevel)
		return "(" + inside + ")", ok
	}
	ok := true
	write := func(n *node, around int) string {
		written, flat := n.flat(around)
		ok = ok && flat
		return written
	}
	join := func(items []node, names []string, around int, between string) string {
		written := make([]string, len(items))
		for i := range items {
			written[i] = write(&items[i], around)
			if names != nil {
				written[i] = quoteName(names[i]) + ": " + written[i]
			}
		}
		return strings.Join(written, between)
	}
	if known != nil {
		left, right, leftLevel := n.sides(known)
		return write(left, leftLevel) + " " + known.symbol + " " + write(right, known.level+1), ok
	}
	operator := n.operator()
	switch {
	case n.kind == 0:
		return n.text, true
	case n.kind == '[':
		return "[" + join(n.items, nil, looseLevel, ", ") + "]", ok
	case operator == "":
		return "{" + join(n.items, n.names, looseLevel, ", ") + "}", ok
	case operator == "$let":
		return "", false
	case operator == "$":
		return quoteReference(n.items[0].string()), true
	case operator == "$if":
		parts := n.items[0].items
		return "if " + write(&parts[0], orLevel) + " then " + write(&parts[1], looseLevel) + " else " + write(&parts[2], looseLevel), ok
	case operator == "$fold":
		fold := &n.items[0]
		return "fold " + quoteName(fold.member("as").string()) + " in " + write(fold.member("in"), orLevel) +
			" from " + write(fold.member("start"), orLevel) + " next " + write(fold.member("next"), looseLevel), ok
	case level == orLevel:
		return join(n.items[0].items, nil, level+1, " or "), ok
	case level == andLevel:
		return join(n.items[0].items, nil, level+1, " and "), ok
	case level == notLevel:
		return "not " + write(&n.items[0], compareLevel), ok
	}
	name, values, word := n.call()
	inside := join(values, nil, looseLevel, ", ")
	if inside != "" && word != "" {
		inside += ", "
	}
	return name + "(" + inside + word + ")", ok
}

// print writes an expression that starts at a column. If it needs more lines,
// they are indented, and what closes it is indented one level less.
func (n *node) print(around, indent, column int) string {
	if line, ok := n.flat(around); ok && column+width(line) <= lineWidth {
		return line
	}
	level, known := n.level()
	if level < around {
		return "(" + n.printBelow(looseLevel, indent) + newLine(indent-1) + ")"
	}
	// on writes a line that starts with a word or symbol.
	on := func(start string, n *node, around int) string {
		return newLine(indent) + start + after(n.print(around, indent+1, 2*indent+width(start)+1))
	}
	if known != nil {
		left, right, leftLevel := n.sides(known)
		return left.print(leftLevel, indent, column) + on(known.symbol, right, known.level+1)
	}
	chain := func(word string) string {
		items := n.items[0].items
		written := items[0].print(level+1, indent, column)
		for i := 1; i < len(items); i++ {
			written += on(word, &items[i], level+1)
		}
		return written
	}
	values := func(open string, values []node, word, closing string) string {
		written := open
		for i := range values {
			if i > 0 {
				written += ","
			}
			written += values[i].printBelow(looseLevel, indent)
		}
		if word != "" {
			written += "," + newLine(indent) + word
		}
		return written + newLine(indent-1) + closing
	}
	operator := n.operator()
	switch {
	case n.kind == '[':
		return values("[", n.items, "", "]")
	case n.kind == 0 || operator == "$":
		line, _ := n.flat(around)
		return line
	case operator == "":
		return n.printFields(indent)
	case operator == "$let":
		steps, body, around := n.member("$let"), n.member("in"), looseLevel
		if body.operator() == "$let" {
			around = orLevel // or its steps would join those above it
		}
		written := ""
		for _, i := range steps.stepOrder() {
			head := quoteName(steps.names[i]) + " ="
			written += newLine(indent) + head + after(steps.items[i].print(looseLevel, indent+1, 2*indent+width(head)+1))
		}
		last := body.printBelow(around, indent)
		if strings.HasPrefix(strings.TrimLeft(last, "\n "), "-") {
			last = body.printBelow(tightLevel+1, indent) // or it would be subtracted
		}
		return written + last
	case operator == "$if":
		parts := n.items[0].items
		return "if " + parts[0].print(orLevel, indent+1, column+3) + on("then", &parts[1], looseLevel) + on("else", &parts[2], looseLevel)
	case operator == "$fold":
		fold := &n.items[0]
		written := "fold " + quoteName(fold.member("as").string()) + " in "
		written += fold.member("in").print(orLevel, indent+1, column+width(written))
		written += " from "
		written += fold.member("start").print(orLevel, indent+1, column+width(written))
		return written + on("next", fold.member("next"), looseLevel)
	case level == orLevel:
		return chain("or")
	case level == andLevel:
		return chain("and")
	case level == notLevel:
		return "not " + n.items[0].print(compareLevel, indent, column+4)
	}
	name, operands, word := n.call()
	if len(operands) == 0 {
		line, _ := n.flat(around)
		return line
	}
	// A last object can open on the line of the call.
	if last := len(operands) - 1; word == "" && operands[last].kind == '{' && operands[last].operator() == "" {
		first := name + "("
		fits := true
		for i := range last {
			value, ok := operands[i].flat(looseLevel)
			first, fits = first+value+", ", fits && ok
		}
		if fits && column+width(first)+1 <= lineWidth {
			return first + operands[last].printFields(indent) + ")"
		}
	}
	return values(name+"(", operands, word, ")")
}

// printBelow writes an expression on lines of its own.
func (n *node) printBelow(around, indent int) string {
	if around == looseLevel && n.operator() == "$let" {
		return n.print(around, indent, 2*indent)
	}
	return newLine(indent) + n.print(around, indent+1, 2*indent)
}

// printFields writes an object with one field on each line.
func (n *node) printFields(indent int) string {
	written := "{"
	for i := range n.items {
		head := quoteName(n.names[i]) + ":"
		written += newLine(indent) + head + after(n.items[i].print(looseLevel, indent+1, 2*indent+width(head)+1))
	}
	return written + newLine(indent-1) + "}"
}

// stepOrder lists members so that each follows those it names, and otherwise
// keeps their order.
func (n *node) stepOrder() []int {
	order := make([]int, 0, len(n.names))
	visited := make([]bool, len(n.names))
	var visit func(i int)
	visit = func(i int) {
		if visited[i] {
			return
		}
		visited[i] = true
		for _, used := range n.items[i].references(nil) {
			if other := slices.Index(n.names, used); other >= 0 {
				visit(other)
			}
		}
		order = append(order, i)
	}
	for i := range n.names {
		visit(i)
	}
	return order
}

// references lists the names that an expression starts from.
func (n *node) references(found []string) []string {
	if operator := n.operator(); operator == "$" || operator == "$sum" {
		source, _, _ := strings.Cut(n.items[0].string(), ".")
		return append(found, source)
	}
	for i := range n.items {
		found = n.items[i].references(found)
	}
	return found
}

// inBackticks writes any name, with the escapes of JSON.
func inBackticks(name string) string {
	inside := text(name).text
	inside = strings.ReplaceAll(inside[1:len(inside)-1], `\"`, `"`)
	return "`" + strings.ReplaceAll(inside, "`", fmt.Sprintf(`\u%04x`, '`')) + "`"
}

func quoteIf(quote bool, name string) string {
	if quote {
		return inBackticks(name)
	}
	return name
}

func quoteName(name string) string  { return quoteIf(!isPlain(name), name) }
func quoteTitle(name string) string { return quoteIf(!isPlainTitle(name), name) }

func quoteEventType(name string) string {
	return quoteIf(!isPlainTitle(name) || name == "last" || name == "any", name)
}

func quoteFunction(name string) string {
	_, known := rules.Operands("$" + name)
	return quoteIf(!isPlainTitle(name) || known || reserved[name], name)
}

func quotePath(path string) string {
	steps := strings.Split(path, ".")
	if slices.Contains(steps, "") {
		return inBackticks(path)
	}
	for i := range steps {
		steps[i] = quoteName(steps[i])
	}
	return strings.Join(steps, ".")
}

func quoteReference(path string) string {
	source, rest, dotted := strings.Cut(path, ".")
	if !reserved[source] {
		return quotePath(path)
	}
	if dotted {
		return inBackticks(source) + "." + quotePath(rest)
	}
	return inBackticks(source)
}
