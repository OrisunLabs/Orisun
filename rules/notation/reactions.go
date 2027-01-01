package notation

import "strings"

func (r *reader) reaction() (data node) {
	data.set("reaction", text(r.title()))
	r.expectWord("for")
	data.set("for", text(r.title()))
	if r.takeWord("due") {
		data.set("due", text(r.path()))
		if r.takeWord("in") {
			if r.peek().kind != stringToken {
				r.fail("expected a time zone in quotes, not %s", r.peek())
			}
			data.set("time_zone", text(r.take().text))
		}
	} else if !r.isWord("save") {
		r.fail("expected %q or %q, not %s", "due", "save", r.peek())
	}
	r.expectWord("save")
	data.set("save", r.event())
	return data
}

func printReaction(out *strings.Builder, data *node) {
	out.WriteString("reaction " + quoteTitle(data.member("reaction").string()) + " for " + quoteTitle(data.member("for").string()))
	if due := data.member("due"); due != nil {
		out.WriteString(newLine(1) + "due " + quotePath(due.string()))
		if zone := data.member("time_zone"); zone != nil {
			out.WriteString(" in " + zone.text)
		}
	}
	printEvent(out, "save", *data.member("save"))
	out.WriteByte('\n')
}
