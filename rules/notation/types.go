package notation

import (
	"strings"
)

// formDetails are what can follow a form, as JSON and as text.
var formDetails = []struct{ key, text string }{
	{"version", "version"},
	{"places", "places"},
	{"trimmed", "trimmed"},
	{"at_least", "at least"},
	{"at_most", "at most"},
}

func (r *reader) typed() (data node) {
	data.set("type", text(r.title()))
	data.set("fields", r.fields(r.path, r.fieldForm))
	required := node{kind: '{'}
	for r.takeWord("require") {
		name, condition := r.requirement()
		if required.member(name) != nil {
			r.fail("require %q is written twice", name)
		}
		required.set(name, condition)
	}
	if len(required.items) > 0 {
		data.set("require", required)
	}
	return data
}

func (r *reader) fieldForm() node {
	optional := r.takeWord("optional")
	form := r.form()
	if optional {
		form.set("optional", node{text: "true"})
	}
	return form
}

// form reads what a value looks like, such as "text at most 100". Details belong
// to the nearest form, unless parentheses say otherwise.
func (r *reader) form() (form node) {
	if r.depth++; r.depth > maxDepth {
		r.fail("fields are nested too deep")
	}
	defer func() { r.depth-- }()
	switch t := r.peek(); {
	case t.is("{"):
		return operation("fields", r.fields(r.path, r.fieldForm))
	case t.kind == stringToken:
		options := list(text(r.take().text))
		for r.takeWord("or") {
			if r.peek().kind != stringToken {
				r.fail("expected another value in quotes, not %s", r.peek())
			}
			options.items = append(options.items, text(r.take().text))
		}
		return operation("one_of", options)
	case r.takeWord("list"), r.takeWord("map"):
		r.expectWord("of")
		if r.takeSymbol("(") {
			form = operation(t.text+"_of", r.form())
			r.expect(")")
		} else {
			form = operation(t.text+"_of", r.form())
		}
	case t.kind != nameToken:
		r.fail("expected a form, such as text, not %s", t)
	default:
		form.set("is", text(r.name()))
	}
	for {
		detail := ""
		for _, known := range formDetails {
			if r.takeWords(known.text) {
				detail = known.key
				break
			}
		}
		if detail == "" {
			if r.takeWord("at") {
				r.fail(`expected "least" or "most", not %s`, r.peek())
			}
			return form
		}
		if form.member(detail) != nil {
			r.fail("%q is written twice", strings.ReplaceAll(detail, "_", " "))
		}
		if detail == "trimmed" {
			form.set(detail, node{text: "true"})
			continue
		}
		if t := r.peek(); t.kind != numberToken && t.kind != stringToken && !t.is("-") {
			r.fail("expected a number, not %s", t)
		}
		form.set(detail, r.single())
	}
}

func (r *reader) takeWords(words string) bool {
	first, second, two := strings.Cut(words, " ")
	if !two {
		return r.takeWord(first)
	}
	if after := r.following(); !r.isWord(first) || after.kind != nameToken || after.text != second {
		return false
	}
	r.at += 2
	return true
}

func printType(out *strings.Builder, data *node) {
	out.WriteString("type " + quoteTitle(data.member("type").string()) + " " + printForms(data.member("fields"), 1))
	if required := data.member("require"); required != nil {
		for i := range required.items {
			printPart(out, 1, "require "+text(required.names[i]).text+":", &required.items[i])
		}
	}
	out.WriteByte('\n')
}

// printForms writes the fields of an object, one on each line.
func printForms(fields *node, indent int) string {
	if len(fields.items) == 0 {
		return "{}"
	}
	written := "{"
	for i := range fields.items {
		head := quotePath(fields.names[i]) + ": "
		if fields.items[i].member("optional") != nil {
			head += "optional "
		}
		written += newLine(indent) + head + fields.items[i].form(indent+1, 2*indent+width(head))
	}
	return written + newLine(indent-1) + "}"
}

// form writes a form that starts at a column.
func (n *node) form(indent, column int) string {
	var written string
	if options := n.member("one_of"); options != nil {
		quoted := make([]string, len(options.items))
		for i := range options.items {
			quoted[i] = options.items[i].text
		}
		if written = strings.Join(quoted, " or "); column+width(written) > lineWidth {
			written = strings.Join(quoted, newLine(indent)+"or ")
		}
		return written
	}
	if fields := n.member("fields"); fields != nil {
		return printForms(fields, indent)
	}
	if is := n.member("is"); is != nil {
		written = quoteName(is.string())
	}
	detailed := func(n *node) bool {
		for _, detail := range formDetails {
			if n.member(detail.key) != nil {
				return true
			}
		}
		return false
	}
	for _, kind := range []string{"list", "map"} {
		if item := n.member(kind + "_of"); item != nil {
			written = kind + " of "
			inside := item.form(indent, column+width(written))
			// Details after the item would otherwise be its own.
			if detailed(n) && item.member("fields") == nil && item.member("one_of") == nil {
				inside = "(" + inside + ")"
			}
			written += inside
		}
	}
	for _, detail := range formDetails {
		if value := n.member(detail.key); value != nil {
			written += " " + detail.text
			if detail.key != "trimmed" {
				written += " " + value.text
			}
		}
	}
	return written
}
