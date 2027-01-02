// Package notation writes rules, functions, types, views, and reactions as short
// text. Read turns text into the events that define them, and Print turns such
// events back into text.
//
// The log holds only the JSON of a definition, which is all that Orisun reads.
// Text is a way for people to write and review it. Nothing but comments and
// layout is lost between the two.
package notation

import (
	"fmt"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/OrisunLabs/Orisun/internal/eventdata"
	"github.com/goccy/go-json"
)

// Definition is an event that defines a rule, a function, a type, a view, or a
// reaction.
type Definition struct {
	EventType string
	Data      string
}

const (
	eventTypeKey = "__eventType"
	wholeKey     = "$fields"
	atMost       = "$at_most"
	atLeast      = "$at_least"
	quote        = "$quote"
	unquote      = "$unquote"
)

// Precedence of what an expression is made of, from loosest to tightest.
const (
	looseLevel = iota // steps, if, and fold, which reach as far as they can
	orLevel
	andLevel
	notLevel
	compareLevel
	addLevel
	multiplyLevel
	tightLevel
)

type infix struct {
	symbol   string
	operator string
	level    int
}

var infixes = []infix{
	{"<", "$less_than", compareLevel},
	{"<=", atMost, compareLevel},
	{"==", "$equal", compareLevel},
	{"+", "$add", addLevel},
	{"-", "$subtract", addLevel},
	{"*", "$multiply", multiplyLevel},
	{"/", "$divide", multiplyLevel},
}

// reserved words cannot start an expression as names, which need backticks there.
// All other words have a meaning only where no name can stand.
var reserved = map[string]bool{
	"if": true, "fold": true, "not": true, "and": true, "or": true, "true": true, "false": true, "null": true,
}

// node is a JSON value whose members keep their order. Both directions go
// through it, so neither has a second idea of what a definition looks like.
type node struct {
	kind  byte     // '{', '[', or 0 for a single value
	text  string   // a single value as JSON
	names []string // of the members of an object
	items []node
	// quoted is set for JSON in a quote, where no name has a meaning.
	quoted bool
}

func text(s string) node {
	// Strings always encode.
	encoded, _ := json.MarshalWithOption(s, json.DisableHTMLEscape())
	return node{text: string(encoded)}
}

func list(items ...node) node { return node{kind: '[', items: items} }

func (n *node) set(name string, value node) {
	n.kind, n.names, n.items = '{', append(n.names, name), append(n.items, value)
}

func (n *node) member(name string) *node {
	for i := range n.names {
		if n.names[i] == name {
			return &n.items[i]
		}
	}
	return nil
}

// operation is an object with one operator.
func operation(operator string, operand node) node {
	var n node
	n.set(operator, operand)
	return n
}

// markQuoted tells quoted JSON from expressions. The level counts the quotes
// around it, as the parser of package rules does.
func (n *node) markQuoted(level int) {
	inside := level
	switch {
	case level == 0 && n.operator() == quote:
		inside = 1
	case level > 0 && len(n.names) == 1 && n.names[0] == quote:
		inside++
	case level > 0 && len(n.names) == 1 && n.names[0] == unquote:
		inside--
	}
	n.quoted = level > 0 && inside > 0
	for i := range n.items {
		n.items[i].markQuoted(inside)
	}
}

func (n *node) isText() bool { return n.kind == 0 && strings.HasPrefix(n.text, `"`) }

// string returns the text of a string, and nothing for other values.
func (n *node) string() (s string) {
	if n.isText() {
		_ = json.Unmarshal([]byte(n.text), &s)
	}
	return s
}

func (n *node) writeJSON(out *strings.Builder) {
	if n.kind == 0 {
		out.WriteString(n.text)
		return
	}
	out.WriteByte(n.kind)
	for i := range n.items {
		if i > 0 {
			out.WriteByte(',')
		}
		if n.kind == '{' {
			name := text(n.names[i])
			out.WriteString(name.text)
			out.WriteByte(':')
		}
		n.items[i].writeJSON(out)
	}
	out.WriteByte(n.kind + 2) // the closing bracket
}

// readJSON expects valid JSON.
func readJSON(raw string) (node, error) {
	raw = strings.TrimSpace(raw)
	n := node{kind: raw[0]}
	switch raw[0] {
	case '{':
		var failed error
		err := eventdata.VisitRootMembers(raw, func(name, value string) bool {
			var item node
			item, failed = readJSON(value)
			n.set(name, item)
			return failed == nil
		})
		if err == nil {
			err = failed
		}
		return n, err
	case '[':
		var items []json.RawMessage
		if err := json.Unmarshal([]byte(raw), &items); err != nil {
			return n, err
		}
		for _, item := range items {
			read, err := readJSON(string(item))
			if err != nil {
				return n, err
			}
			n.items = append(n.items, read)
		}
		return n, nil
	case '"':
		var s string
		err := json.Unmarshal([]byte(raw), &s)
		return text(s), err
	}
	return node{text: raw}, nil
}

func isNameStart(r rune) bool { return r == '_' || unicode.IsLetter(r) }

// isSystemName reports whether text starts with the name of an event type of
// Orisun.
func isSystemName(rest string) bool {
	name, system := strings.CutPrefix(rest, "$")
	r, _ := utf8.DecodeRuneInString(name)
	return system && isNameStart(r)
}

func isNamePart(r rune) bool { return isNameStart(r) || unicode.IsDigit(r) }

// isPlain reports whether a name needs no backticks.
func isPlain(name string) bool {
	for i, r := range name {
		if !isNamePart(r) || i == 0 && !isNameStart(r) {
			return false
		}
	}
	return name != ""
}

// isPlainTitle is isPlain for the names of rules, functions, and event types,
// which can also have hyphens between their parts. Those of Orisun start with $.
func isPlainTitle(name string) bool {
	name = strings.TrimPrefix(name, "$")
	for i, part := range strings.Split(name, "-") {
		if i == 0 && !isPlain(part) || i > 0 && !isPlain("_"+part) || part == "" {
			return false
		}
	}
	return true
}

func lineError(line int, format string, args ...any) error {
	return fmt.Errorf("line %d: %w", line, fmt.Errorf(format, args...))
}
