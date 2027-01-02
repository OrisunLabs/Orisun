package notation

import (
	"slices"
	"strings"
)

var (
	viewParts    = []string{"key", "indexes", "on", "derive"}
	handlerParts = []string{"each", "find", "let", "when", "rows", "set", "remove"}
)

func (r *reader) view() (data node) {
	data.set("view", text(r.title()))
	r.expectWord("by")
	parts := make(parts)
	parts.once(r, "key", r.rowFields())
	for {
		switch {
		case r.takeWord("index"):
			parts.appendTo("indexes", r.rowFields())
		case r.takeWord("derive"):
			name := r.path()
			r.expect("=")
			parts.add(r, "derive", name, r.expression())
		case r.takeWord("on"):
			types := []string{r.title()}
			for r.takeWord("or") {
				types = append(types, r.title())
			}
			handler := r.handler()
			if parts["on"] == nil {
				parts["on"] = &node{kind: '{'}
			}
			for i, eventType := range types {
				if slices.Contains(types[:i], eventType) {
					r.fail("on %q is written twice", eventType)
				}
				switch known := parts["on"].member(eventType); {
				case known == nil:
					parts["on"].set(eventType, handler)
				case known.kind == '[':
					known.items = append(known.items, handler)
				default:
					*known = list(*known, handler)
				}
			}
		default:
			r.endDefinition("view", "on")
			parts.moveTo(&data, viewParts)
			return data
		}
	}
}

// rowFields reads the names of fields that stand in a list.
func (r *reader) rowFields() node {
	fields := list(text(r.path()))
	for r.takeSymbol(",") {
		fields.items = append(fields.items, text(r.path()))
	}
	return fields
}

// handler reads what one kind of event does to rows.
func (r *reader) handler() (data node) {
	parts := make(parts)
	for {
		switch {
		case r.decision(parts):
		case parts["rows"] == nil && r.takeWord("set"):
			parts["rows"] = r.rows()
			fields := r.braced()
			parts["set"] = &fields
		case parts["rows"] == nil && r.takeWord("remove"):
			parts["rows"] = r.rows()
			parts["remove"] = &node{text: "true"}
		case parts["rows"] == nil:
			r.fail("expected what the event does, %q or %q, not %s", "set where", "remove where", r.peek())
		case r.isWord("set") || r.isWord("remove"):
			r.fail("one %q changes rows in one way: write another for %s", "on", r.peek())
		default:
			parts.moveTo(&data, handlerParts)
			return data
		}
	}
}

func (r *reader) rows() *node {
	r.expectWord("where")
	rows := &node{kind: '{'}
	for {
		name := r.path()
		if rows.member(name) != nil {
			r.fail("%q is already compared", name)
		}
		if !r.takeSymbol("==") {
			r.fail("rows are chosen with ==, not %s", r.peek())
		}
		rows.set(name, r.binary(addLevel))
		if !r.takeWord("and") {
			return rows
		}
	}
}

func printView(out *strings.Builder, data *node) {
	fields := func(of *node) string {
		names := make([]string, len(of.items))
		for i := range of.items {
			names[i] = quotePath(of.items[i].string())
		}
		return strings.Join(names, ", ")
	}
	out.WriteString("view " + quoteTitle(data.member("view").string()) + " by " + fields(data.member("key")))
	if indexes := data.member("indexes"); indexes != nil {
		for i := range indexes.items {
			out.WriteString(newLine(1) + "index " + fields(&indexes.items[i]))
		}
	}
	printHandlers(out, data.member("on"))
	if derive := data.member("derive"); derive != nil {
		for i := range derive.items {
			printPart(out, 1, "derive "+quotePath(derive.names[i])+" =", &derive.items[i])
		}
	}
	out.WriteByte('\n')
}

// printHandlers writes event types together if they do the same.
func printHandlers(out *strings.Builder, on *node) {
	together := make(map[string][]string)
	var order []string
	values := make(map[string]*node)
	for i := range on.items {
		var same strings.Builder
		on.items[i].writeJSON(&same)
		key := same.String()
		if values[key] == nil {
			order, values[key] = append(order, key), &on.items[i]
		}
		together[key] = append(together[key], quoteTitle(on.names[i]))
	}
	for _, key := range order {
		handlers := values[key].items
		if values[key].kind != '[' {
			handlers = []node{*values[key]}
		}
		types := strings.Join(together[key], " or ")
		if 2+len("on ")+width(types) > lineWidth {
			types = strings.Join(together[key], newLine(2)+"or ")
		}
		for i := range handlers {
			out.WriteString(newLine(1) + "on " + types)
			printHandler(out, &handlers[i])
		}
	}
}

func printHandler(out *strings.Builder, handler *node) {
	for _, name := range handlerParts[:4] {
		if value := handler.member(name); value != nil {
			printDecision(out, 2, name, value)
		}
	}
	rows, set := handler.member("rows"), handler.member("set")
	head, end := "remove where ", ""
	if set != nil {
		head, end = "set where ", " {"
	}
	terms := make([]string, len(rows.items))
	for i := range rows.items {
		name := quotePath(rows.names[i]) + " == "
		terms[i] = name + rows.items[i].print(addLevel, 4, 2*3+len("and ")+width(name))
	}
	written := strings.Join(terms, " and ")
	if strings.Contains(written, "\n") || 2*2+width(head)+width(written)+width(end) > lineWidth {
		written = strings.Join(terms, newLine(3)+"and ")
	}
	out.WriteString(newLine(2) + head + written)
	if set == nil {
		return
	}
	if line, ok := set.flat(looseLevel); ok && len(set.items) < 2 && width(out.String())+1+width(line) <= lineWidth {
		out.WriteString(" " + line)
	} else {
		out.WriteString(" " + set.printFields(3))
	}
}
