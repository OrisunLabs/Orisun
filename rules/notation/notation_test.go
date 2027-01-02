package notation

import (
	"bufio"
	"fmt"
	"math/rand"
	"os"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/OrisunLabs/Orisun/internal/storagecontract"
	"github.com/OrisunLabs/Orisun/orisun"
	"github.com/OrisunLabs/Orisun/rules"
	"github.com/stretchr/testify/require"
)

const enroll = `rule enroll on Enroll
  id request
  find course = last CourseOpened or Enrolled where course == event.course
  find enrollment = last Enrolled where course == event.course and student == event.student
  let taken = course.taken + 1
  require "student is not enrolled": enrollment.student != event.student
  require "a seat is free": course.taken < course.capacity
  record Enrolled {
    course: event.course
    student: event.student
    capacity: course.capacity
    taken: taken
  }
`

func TestReadRule(t *testing.T) {
	definitions, err := Read(enroll)
	require.NoError(t, err)
	require.Len(t, definitions, 1)
	require.Equal(t, orisun.RuleDefinedEventType, definitions[0].EventType)
	require.JSONEq(t, `{"rule":"enroll","on":"Enroll","id":"request",
	  "find":{
	    "course":[{"__eventType":["CourseOpened","Enrolled"],"course":{"$":"event.course"}}],
	    "enrollment":[{"__eventType":"Enrolled","course":{"$":"event.course"},"student":{"$":"event.student"}}]},
	  "let":{"taken":{"$add":[{"$":"course.taken"},1]}},
	  "require":[
	    {"student is not enrolled":{"$not":{"$equal":[{"$":"enrollment.student"},{"$":"event.student"}]}}},
	    {"a seat is free":{"$less_than":[{"$":"course.taken"},{"$":"course.capacity"}]}}],
	  "record":[{"__eventType":"Enrolled","course":{"$":"event.course"},"student":{"$":"event.student"},
	    "capacity":{"$":"course.capacity"},"taken":{"$":"taken"}}]}`, definitions[0].Data)

	printed, err := Print(definitions[0])
	require.NoError(t, err)
	require.Equal(t, enroll, printed)
}

func TestReadLookups(t *testing.T) {
	definitions, err := Read(`rule x on X
	  each line in event.lines by account
	  find a = last any where __eventType == event.kind and day >= "2026-01-01" and day <= event.day
	    or last ` + "`last` or `$IndexReady` or loan-paid" + `
	    or last B where scopes.accountId == line.account
	  when a.x == 1
	  record Y {}
	  record Y { a: a.y, b: [new_id(uuid)] }`)
	require.NoError(t, err)
	require.JSONEq(t, `{"rule":"x","on":"X","each":{"line":{"in":"event.lines","by":"account"}},
	  "find":{"a":[
	    {"__eventType":{"$":"event.kind"},"day":{"$at_least":"2026-01-01","$at_most":{"$":"event.day"}}},
	    {"__eventType":["last","$IndexReady","loan-paid"]},
	    {"__eventType":"B","scopes.accountId":{"$":"line.account"}}]},
	  "when":{"$equal":[{"$":"a.x"},1]},
	  "record":[{"__eventType":"Y"},{"__eventType":"Y","a":{"$":"a.y"},"b":[{"$new_id":"uuid"}]}]}`, definitions[0].Data)
	requireRoundTrip(t, definitions[0])
}

// Each case is an expression in text and as JSON. The names a to f are free.
func TestReadExpressions(t *testing.T) {
	for source, want := range map[string]string{
		`a + b * c - d / e`:            `{"$subtract":[{"$add":[A,{"$multiply":[B,C]}]},{"$divide":[D,E]}]}`,
		`a - (b - c) - -1`:             `{"$subtract":[{"$subtract":[A,{"$subtract":[B,C]}]},-1]}`,
		`a -1`:                         `{"$subtract":[A,1]}`,
		`a or b and not c == d or e`:   `{"$any":[A,{"$all":[B,{"$not":{"$equal":[C,D]}}]},E]}`,
		`a or (b or c)`:                `{"$any":[A,{"$any":[B,C]}]}`,
		`any(a) and all(b, c)`:         `{"$all":[{"$any":[A]},{"$all":[B,C]}]}`,
		`a > b`:                        `{"$less_than":[B,A]}`,
		`a >= b`:                       `{"$at_most":[B,A]}`,
		`a != b`:                       `{"$not":{"$equal":[A,B]}}`,
		`if a then b else c + 1`:       `{"$if":[A,B,{"$add":[C,1]}]}`,
		`(if a then b else c) + 1`:     `{"$add":[{"$if":[A,B,C]},1]}`,
		`round(a, 2, half_even)`:       `{"$round":[A,2,"half_even"]}`,
		`sum(a.lines.amount)`:          `{"$sum":"a.lines.amount"}`,
		`day(a)`:                       `{"$day":A}`,
		`default(a.b.c, "x\n\"y\"")`:   `{"$default":[{"$":"a.b.c"},"x\n\"y\""]}`,
		`daily-interest(a, [1, true])`: `{"$call":["daily-interest",A,[1,true]]}`,
		"`min`(a)":                     `{"$call":["min",A]}`,
		"a.`odd name`.not":             `{"$":"a.odd name.not"}`,
		"{x: a, `a.b`: {}, if: [],}":   `{"x":A,"a.b":{},"if":[]}`,
		"{x: a # note\n y: b}":         `{"x":A,"y":B}`,
		`fold i in a from 0 next so_far + i`: `{"$fold":{"in":A,"as":"i","start":0,
			"next":{"$add":[{"$":"so_far"},{"$":"i"}]}}}`,
		// Words of the notation are free wherever a name can stand.
		`fold from in a from b next from`: `{"$fold":{"in":A,"as":"from","start":B,"next":{"$":"from"}}}`,
		"next = a\n and = next\n `and` and next": `{"$let":{"next":A,"and":{"$":"next"}},
			"in":{"$all":[{"$":"and"},{"$":"next"}]}}`,
		// Parentheses after a space do not call anything.
		"x = a\n(x + b)": `{"$let":{"x":A},"in":{"$add":[{"$":"x"},B]}}`,
		"x =\n y = a\n y + b\nz = x\nz": `{"$let":{"x":{"$let":{"y":A},"in":{"$add":[{"$":"y"},B]}},"z":{"$":"x"}},
			"in":{"$":"z"}}`,
	} {
		t.Run(source, func(t *testing.T) {
			all := "[a, b, c, d, e, f, "
			definitions, err := Read("function x(a, b, c, d, e, f) = " + all + source + "]")
			require.NoError(t, err)
			for _, name := range "ABCDEF" {
				want = strings.ReplaceAll(want, string(name), `{"$":"`+strings.ToLower(string(name))+`"}`)
			}
			require.JSONEq(t, `{"function":"x","of":["a","b","c","d","e","f"],
			  "is":[{"$":"a"},{"$":"b"},{"$":"c"},{"$":"d"},{"$":"e"},{"$":"f"},`+want+`]}`, definitions[0].Data)
			requireRoundTrip(t, definitions[0])
		})
	}
}

func TestReadRefuses(t *testing.T) {
	for source, want := range map[string]string{
		"\nhello":                                                      `line 2: expected "rule", "function", "type", "view", or "reaction", not "hello"`,
		`function f(a) = a-1`:                                          `line 1: "a-1" is ambiguous: write "a - 1" with spaces to subtract, or put a name in backticks`,
		`function f(a) = a * 0.5`:                                      `line 1: decimals are text: write them in quotes, such as "0.5"`,
		`function f(a) = a < 1 < 2`:                                    `line 1: comparisons cannot be chained: join two of them with "and"`,
		"function f(a) =\n b = a\n":                                    `line 3: expected a value that uses the steps above, not the end`,
		`function f(a) = 1 + if a`:                                     `line 1: put "if" and what follows in parentheses here`,
		`function f(a) = add(a, 1)`:                                    `line 1: "add" cannot be called: it is written in a form of its own`,
		`function f(a) = min(a)`:                                       `line 1: "min" takes 2 values, not 1`,
		`function min(a) = a`:                                          `line 1: "min" already has a meaning: choose another name, or put it in backticks here and in every call`,
		`function f(a) = a == null`:                                    `line 1: null equals nothing: use default(value, other) for a value that can be missing`,
		`function f(a) = {x: a x: 1}`:                                  `line 1: expected a comma or a new line, not "x"`,
		"function f(a) = {x: a\n x: 1}":                                `line 2: field "x" is written twice`,
		"function f(a) = {`$add`: [a, 1]}":                             `line 1: field "$add": names that start with $ belong to Orisun`,
		`function f(a) = "a`:                                           `line 1: " is never closed on its line`,
		`function f(a) = a ? 1`:                                        `line 1: unexpected '?'`,
		`function f(a) = 007 + a`:                                      `line 1: 007 must be a plain 64-bit integer; put other numbers in quotes`,
		"function f(a) =\n b = a\n -1":                                 `line 3: -1 starts a line: put a space after - to subtract, or parentheses around a negative number`,
		`function f(a) = a b`:                                          `line 1: expected "rule", "function", "type", "view", or "reaction", not "b"`,
		"function f(a) = a\nfunction f(b) = b":                         `line 2: function "f" is defined twice`,
		`rule r on R find a = last A where b < 1`:                      `line 1: a lookup compares a field with ==, <=, or >=, not "<"`,
		`rule r on R find a = last A where b == 1 and b == 2`:          `line 1: "b" is already compared; only one <= and one >= can go together`,
		`rule r on R id a id b`:                                        `line 1: "id" is written twice`,
		`rule r on R requires "x": true`:                               `line 1: expected a part of the rule, such as "require", not "requires"`,
		`type T { a: text at leest 1 }`:                                `line 1: expected "least" or "most", not "leest"`,
		`type T { a: text at least b }`:                                `line 1: expected a number, not "b"`,
		`type T { a: text trimmed trimmed }`:                           `line 1: "trimmed" is written twice`,
		`type T { a: list text }`:                                      `line 1: expected "of", not "text"`,
		`type T { a: [text] }`:                                         `line 1: expected a form, such as text, not "["`,
		`type T { a: "x" or y }`:                                       `line 1: expected another value in quotes, not "y"`,
		`type T { a: string }`:                                         `line 1: type "T": invalid type: fields: field "a": is: unknown form "string"`,
		`type T {} when true`:                                          `line 1: expected "rule", "function", "type", "view", or "reaction", not "when"`,
		"type T { a: " + strings.Repeat("list of ", 5000):              `line 1: fields are nested too deep`,
		`view v on A`:                                                  `line 1: expected "by", not "on"`,
		`view v by a on A or A`:                                        `line 1: expected what the event does, "set where" or "remove where", not the end`,
		`view v by a on A or A remove where a == event.a`:              `line 1: on "A" is written twice`,
		`view v by a on A set a == event.a {}`:                         `line 1: expected "where", not "a"`,
		`view v by a on A set where a <= event.a {}`:                   `line 1: rows are chosen with ==, not "<="`,
		`view v by a on A set where a == event.a and a == 1 {}`:        `line 1: "a" is already compared`,
		`view v by a on A set where a == event.a`:                      `line 1: expected the fields in braces, not the end`,
		`view v by a on A set where a == 1 {} remove where a == 2`:     `line 1: one "on" changes rows in one way: write another for "remove"`,
		`view v by a on A remove where a == event.a require "x": true`: `line 1: expected a part of the view, such as "on", not "require"`,
		"view v by a\n on A set where b == event.b {}":                 `line 1: view "v": invalid view: on: A: rows: an index that starts with "b" is required, unless rows gives the whole key`,
		`reaction r for v`:                                             `line 1: expected "due" or "save", not the end`,
		`reaction r for v save A to b {}`:                              `line 1: expected "then", not the end`,
		`reaction r for v save A {} then B {}`:                         `line 1: expected "rule", "function", "type", "view", or "reaction", not "then"`,
		`reaction r for v due a in b save A {}`:                        `line 1: expected a time zone in quotes, not "b"`,
		`reaction r for v save A {} save B {}`:                         `line 1: expected "rule", "function", "type", "view", or "reaction", not "save"`,
		`reaction r for v save A {x: event.x}`:                         `line 1: reaction "r": invalid reaction: save: field "x": unknown name "event"; only "row" has a meaning here`,
		"rule a\xc3":                                                   "line 1: text must be valid Unicode without U+FFFD",
		// What only the rule language itself knows.
		"# one\n\nfunction f(a) = a + (a == 1)":          `line 3: function "f": invalid function: is: $add: item 2: must be a number, not a condition`,
		`rule r on R require "x": y.z == 1`:              `line 1: rule "r": invalid rule: require: "x": unknown name "y"`,
		"function f(a) = " + strings.Repeat("(", 5000):   `line 1: expressions are nested too deep`,
		"function f(a) = " + strings.Repeat("{a:", 5000): `line 1: expressions are nested too deep`,
	} {
		_, err := Read(source)
		require.EqualError(t, err, want, source)
	}
}

func TestReadType(t *testing.T) {
	const source = `type Posted {
  journal: uuid version 7
  reason: text trimmed at least 1 at most 1000
  kind: "debit" or "credit"
  on: optional date
  scopes.account: optional text
  amount: decimal places 2 at least "0.01"
  tags: optional list of (text at most 20) at most 3
  bands: map of whole at least -1
  lines: list of {
    account: text
    flags: optional map of (true_or_false) at most 2
  } at least 1
  at: moment
}
  require "not on itself": event.journal != event.scopes.account
`
	definitions, err := Read(source)
	require.NoError(t, err)
	require.Equal(t, orisun.TypeDefinedEventType, definitions[0].EventType)
	require.JSONEq(t, `{"type":"Posted","fields":{
	  "journal":{"is":"uuid","version":7},
	  "reason":{"is":"text","trimmed":true,"at_least":1,"at_most":1000},
	  "kind":{"one_of":["debit","credit"]},
	  "on":{"is":"date","optional":true},
	  "scopes.account":{"is":"text","optional":true},
	  "amount":{"is":"decimal","places":2,"at_least":"0.01"},
	  "tags":{"list_of":{"is":"text","at_most":20},"at_most":3,"optional":true},
	  "bands":{"map_of":{"is":"whole","at_least":-1}},
	  "lines":{"list_of":{"fields":{"account":{"is":"text"},"flags":{"map_of":{"is":"true_or_false"},"at_most":2,"optional":true}}},"at_least":1},
	  "at":{"is":"moment"}},
	  "require":[{"not on itself":{"$not":{"$equal":[{"$":"event.journal"},{"$":"event.scopes.account"}]}}}]}`, definitions[0].Data)
	printed, err := Print(definitions[0])
	require.NoError(t, err)
	require.Equal(t, source, printed)
}

func TestReadView(t *testing.T) {
	const source = `view accounts by account
  index customer, opened_on
  index balance
  on AccountOpened
    find customer = last CustomerRegistered or CustomerRenamed where customer == event.customer
    set where account == event.account {
      customer: event.customer
      name: customer.name
      balance: 0
    }
  on CustomerRenamed or CustomerMerged
    set where customer == event.customer {name: event.name}
  on AccountPosted
    each line in event.lines by account
    let change = sum(line.amount)
    when row.account == line.account
    set where account == line.account {balance: row.balance + change}
  on AccountClosed
    remove where account == event.account
  on AccountPosted
    set where customer == event.customer and opened_on == event.day {}
  derive size = if row.balance < 100 then "small" else "large"
`
	definitions, err := Read(source)
	require.NoError(t, err)
	require.Equal(t, orisun.ViewDefinedEventType, definitions[0].EventType)
	require.JSONEq(t, `{"view":"accounts","key":["account"],"indexes":[["customer","opened_on"],["balance"]],"on":{
	  "AccountOpened":{"find":{"customer":[{"__eventType":["CustomerRegistered","CustomerRenamed"],"customer":{"$":"event.customer"}}]},
	    "rows":{"account":{"$":"event.account"}},"set":{"customer":{"$":"event.customer"},"name":{"$":"customer.name"},"balance":0}},
	  "CustomerRenamed":{"rows":{"customer":{"$":"event.customer"}},"set":{"name":{"$":"event.name"}}},
	  "CustomerMerged":{"rows":{"customer":{"$":"event.customer"}},"set":{"name":{"$":"event.name"}}},
	  "AccountPosted":[
	    {"each":{"line":{"in":"event.lines","by":"account"}},"let":{"change":{"$sum":"line.amount"}},
	      "when":{"$equal":[{"$":"row.account"},{"$":"line.account"}]},"rows":{"account":{"$":"line.account"}},
	      "set":{"balance":{"$add":[{"$":"row.balance"},{"$":"change"}]}}},
	    {"rows":{"customer":{"$":"event.customer"},"opened_on":{"$":"event.day"}},"set":{}}],
	  "AccountClosed":{"rows":{"account":{"$":"event.account"}},"remove":true}},
	  "derive":{"size":{"$if":[{"$less_than":[{"$":"row.balance"},100]},"small","large"]}}}`, definitions[0].Data)
	requireRoundTrip(t, definitions[0])
}

func TestReadReaction(t *testing.T) {
	const source = `reaction charge-fees for fees-to-charge
  due due in "Africa/Lagos"
  save ChargeFee {
    charge: row.charge
    period: row.period
  }

reaction now for orders
  save Ship {}

reaction later for orders
  due ship.at
  save Ship {
    order: row.order
  }

reaction post for days
  save Post to ledger {
    id: row.id
  }
  then Sent {
    id: row.id
  }
`
	definitions, err := Read(source)
	require.NoError(t, err)
	require.Equal(t, orisun.ReactionDefinedEventType, definitions[0].EventType)
	require.JSONEq(t, `{"reaction":"charge-fees","for":"fees-to-charge","due":"due","time_zone":"Africa/Lagos",
	  "save":{"__eventType":"ChargeFee","charge":{"$":"row.charge"},"period":{"$":"row.period"}}}`, definitions[0].Data)
	require.JSONEq(t, `{"reaction":"now","for":"orders","save":{"__eventType":"Ship"}}`, definitions[1].Data)
	require.JSONEq(t, `{"reaction":"post","for":"days","save":{"__eventType":"Post","id":{"$":"row.id"}},"to":"ledger","then":{"__eventType":"Sent","id":{"$":"row.id"}}}`, definitions[3].Data)
	var printed []string
	for _, definition := range definitions {
		requireRoundTrip(t, definition)
		text, err := Print(definition)
		require.NoError(t, err)
		printed = append(printed, text)
	}
	require.Equal(t, source, strings.Join(printed, "\n"))
}

func TestPrintRefusesOtherEvents(t *testing.T) {
	_, err := Print(Definition{EventType: orisun.RuleRetiredEventType, Data: `{"rule":"x"}`})
	require.ErrorIs(t, err, errNotDefinition)
	_, err = Print(Definition{EventType: orisun.RuleDefinedEventType, Data: `{"rule":"x"}`})
	require.Error(t, err)
}

// A database may return the members of an object in another order.
func TestPrintPutsStepsInOrder(t *testing.T) {
	printed, err := Print(Definition{EventType: orisun.FunctionDefinedEventType, Data: `{"is":{"in":{"$":"a"},
	  "$let":{"a":{"$add":[{"$":"c"},1]},"b":{"$":"x"},"c":{"$":"b"}}},"of":["x"],"function":"f"}`})
	require.NoError(t, err)
	require.Equal(t, "function f(x) =\n  b = x\n  c = b\n  a = c + 1\n  a\n", printed)
}

func TestPrintBreaksLongLines(t *testing.T) {
	stage := "LoanRepaymentStageThatHasALongName"
	source := "rule submit on Submit\n  find stage =\n    last " + stage + "1\n      or " + stage + "2\n      or " + stage + "3\n" +
		"    where proposal == event.proposal\n  require \"open\": stage.open\n"
	definitions, err := Read(source)
	require.NoError(t, err)
	printed, err := Print(definitions[0])
	require.NoError(t, err)
	require.Equal(t, source, printed)
}

func requireRoundTrip(t *testing.T, definition Definition) {
	t.Helper()
	printed, err := Print(definition)
	require.NoError(t, err, definition.Data)
	read, err := Read(printed)
	require.NoError(t, err, "%s\n%s", definition.Data, printed)
	require.Len(t, read, 1)
	require.Equal(t, definition.EventType, read[0].EventType)
	require.JSONEq(t, definition.Data, read[0].Data, printed)
	again, err := Print(read[0])
	require.NoError(t, err)
	require.Equal(t, printed, again)
}

func TestRoundTripApplications(t *testing.T) {
	for _, definitions := range [][]string{storagecontract.LedgerRules, storagecontract.LoanRules, storagecontract.DebtRules} {
		for _, data := range definitions {
			requireRoundTrip(t, Definition{orisun.RuleDefinedEventType, data})
		}
	}
	for _, data := range storagecontract.DebtTypes {
		requireRoundTrip(t, Definition{orisun.TypeDefinedEventType, data})
	}
	functions := storagecontract.DebtFunctions
	for _, name := range []string{"functions", "repayment_functions"} {
		file, err := os.Open("../testdata/" + name + ".jsonl")
		require.NoError(t, err)
		defer file.Close()
		for lines := bufio.NewScanner(file); lines.Scan(); {
			functions = append(functions, lines.Text())
		}
	}
	require.Greater(t, len(functions), 15)
	for _, data := range functions {
		requireRoundTrip(t, Definition{orisun.FunctionDefinedEventType, data})
	}
}

// generator makes valid definitions with names that are hard to write.
type generator struct {
	*rand.Rand
	names []string
	steps int
}

var hardNames = []string{
	"a", "if", "not", "fold", "true", "null", "and", "or", "then", "else", "in", "from", "next", "last", "any", "where",
	"by", "rule", "function", "record", "find", "let", "min", "sum", "add", "a-b", "a-1", "odd name", "a`b", `a"b`, `a\b`, "1a", "ünï", "<&>", "tab\tx", "😀",
}

func (g *generator) pick(from ...string) string { return from[g.Intn(len(from))] }

func (g *generator) name() string { return g.pick(hardNames...) }

func quoted(s string) string { n := text(s); return n.text }

// with adds a name for what is made inside.
func (g *generator) with(names []string, inside func() string) string {
	before := g.names
	g.names = append(append([]string(nil), before...), names...)
	defer func() { g.names = before }()
	return inside()
}

func (g *generator) fresh() string {
	g.steps++
	return fmt.Sprintf("%s%d", g.name(), g.steps)
}

func (g *generator) reference() string {
	path := g.pick(g.names...)
	for g.Intn(3) == 0 {
		path += "." + g.pick(g.name(), "$x")
	}
	return `{"$":` + quoted(path) + `}`
}

func (g *generator) op(name string, operands ...string) string {
	return `{"` + name + `":[` + strings.Join(operands, ",") + `]}`
}

func (g *generator) some(make func() string) []string {
	items := []string{make()}
	for g.Intn(2) == 0 {
		items = append(items, make())
	}
	return items
}

func (g *generator) number(depth int) string {
	if depth <= 0 || g.Intn(5) == 0 {
		return g.pick(g.reference(), "0", "-7", "9223372036854775807", "-9223372036854775808", `"1.50"`)
	}
	depth--
	switch g.Intn(8) {
	case 0:
		return g.op("$round", g.number(depth), "2", quoted(g.pick("half_up", "half_even", "down", "up")))
	case 1:
		return `{"$sum":` + quoted(g.pick(g.names...)+"."+g.name()+"."+g.name()) + `}`
	case 2:
		return `{"$` + g.pick("year", "month", "day") + `":` + g.op("$add_days", g.reference(), g.number(depth)) + `}`
	case 3:
		return g.loose(depth, g.number)
	}
	return g.op(g.pick("$add", "$subtract", "$multiply", "$divide", "$min", "$max"), g.number(depth), g.number(depth))
}

func (g *generator) condition(depth int) string {
	if depth <= 0 || g.Intn(6) == 0 {
		return g.pick(g.reference(), "true", "false")
	}
	depth--
	switch g.Intn(7) {
	case 0:
		return `{"$not":` + g.condition(depth) + `}`
	case 1, 2:
		return g.op(g.pick("$any", "$all"), g.some(func() string { return g.condition(depth) })...)
	case 3:
		return g.op("$equal", g.number(depth), g.condition(depth))
	case 4:
		return g.loose(depth, g.condition)
	}
	return g.op(g.pick("$less_than", "$at_most"), g.number(depth), g.number(depth))
}

func (g *generator) object(depth int) string {
	var fields []string
	used := map[string]bool{}
	for range g.Intn(4) {
		if name := g.name(); !used[name] && name[0] != '$' {
			used[name] = true
			fields = append(fields, quoted(name)+":"+g.value(depth-1))
		}
	}
	return "{" + strings.Join(fields, ",") + "}"
}

func (g *generator) list(depth int) string {
	return "[" + strings.Join(g.some(func() string { return g.value(depth - 1) }), ",") + "]"
}

func (g *generator) value(depth int) string {
	if depth <= 0 {
		return g.pick(g.reference(), "[]", "{}", quoted("text "+g.name()), g.number(0))
	}
	depth--
	switch g.Intn(11) {
	case 10:
		return `{"$quote":` + g.quoted(depth, 1) + `}`
	case 0:
		return g.op("$call", append([]string{quoted(g.name())}, g.some(func() string { return g.value(depth) })...)...)
	case 1:
		return g.list(depth)
	case 2:
		return g.object(depth)
	case 3:
		return g.op("$default", g.value(depth), g.value(depth))
	case 4:
		return g.op("$merge", g.object(depth), g.object(depth))
	case 5:
		if g.Intn(2) == 0 {
			return g.op("$join", g.list(depth), g.pick(`"/"`, `""`, g.reference()))
		}
		return g.op("$append", g.list(depth), g.value(depth))
	case 6:
		return `{"$entries":` + g.object(depth) + `}`
	case 7:
		return g.condition(depth)
	case 8:
		return g.number(depth)
	}
	return g.loose(depth, g.value)
}

// quoted makes JSON in which operations have no meaning, and now and then an
// expression. The level counts the quotes around it.
func (g *generator) quoted(depth, level int) string {
	if g.Intn(4) == 0 {
		if level == 1 {
			return `{"$unquote":` + g.value(depth-1) + `}`
		}
		return `{"$unquote":` + g.quoted(depth-1, level-1) + `}`
	}
	if depth <= 0 {
		return g.pick("7", "-7", "true", "[]", "{}", quoted(g.name()), `{"$":"`+"other.name"+`"}`, `{"$equal":[1,{"$nothing":"x"}]}`)
	}
	depth--
	switch g.Intn(4) {
	case 0:
		return `{"$quote":` + g.quoted(depth, level+1) + `}`
	case 1:
		return "[" + strings.Join(g.some(func() string { return g.quoted(depth, level) }), ",") + "]"
	case 2:
		return `{"$let":{` + quoted(g.name()) + `:` + g.quoted(depth, level) + `},"in":` + g.quoted(depth, level) + `}`
	}
	return `{` + quoted(g.name()) + `:` + g.quoted(depth, level) + `,"$at_most":` + g.quoted(depth, level) + `}`
}

// loose makes what reaches as far as it can, so parentheses matter most.
func (g *generator) loose(depth int, give func(int) string) string {
	switch g.Intn(3) {
	case 0:
		return g.op("$if", g.condition(depth), give(depth), give(depth))
	case 1:
		in, start, item := g.list(depth), give(depth), g.fresh()
		next := g.with([]string{item, "so_far"}, func() string { return give(depth) })
		return fmt.Sprintf(`{"$fold":{"in":%s,"as":%s,"start":%s,"next":%s}}`, in, quoted(item), start, next)
	}
	var steps, names []string
	for range 1 + g.Intn(3) {
		name := g.fresh()
		steps = append(steps, quoted(name)+":"+g.with(names, func() string { return g.value(depth) }))
		names = append(names, name)
	}
	g.Shuffle(len(steps), func(i, j int) { steps[i], steps[j] = steps[j], steps[i] })
	return `{"$let":{` + strings.Join(steps, ",") + `},"in":` + g.with(names, func() string { return give(depth) }) + `}`
}

func (g *generator) function() Definition {
	of := []string{"a", "if", "not", "and", "or", "else", "x-y", "so odd"}
	var encoded, used []string
	for _, name := range of {
		encoded = append(encoded, quoted(name))
		used = append(used, `{"$":`+quoted(name)+`}`)
	}
	body := g.with(of, func() string { return g.value(1 + g.Intn(6)) })
	return Definition{orisun.FunctionDefinedEventType, fmt.Sprintf(`{"function":%s,"of":[%s],"is":[%s,%s]}`,
		quoted(g.name()), strings.Join(encoded, ","), strings.Join(used, ","), body)}
}

func (g *generator) rule() Definition {
	g.names = []string{"event", "line", "found", "if"}
	depth := 1 + g.Intn(4)
	eventTypes := func() string {
		if g.Intn(3) == 0 {
			return `["A",` + quoted("B"+g.name()) + `,"last","any"]`
		}
		return quoted(g.name())
	}
	criterion := func() string {
		terms := []string{`"k.` + "x y" + `":` + g.number(0), `"limited":{"$at_least":"2026-01-01","$at_most":` + g.reference() + `}`}
		if g.Intn(3) > 0 {
			terms = append(terms, `"__eventType":`+eventTypes(), `"and":`+g.pick(g.reference(), g.op("$add", g.number(depth), "1"), g.condition(depth)))
		}
		return "{" + strings.Join(terms, ",") + "}"
	}
	g.names = []string{"event", "line"} // so that lookups do not go in circles
	find := "[" + strings.Join(g.some(criterion), ",") + "]"
	g.names = append(g.names, "found", "if")
	takes := ""
	if g.Intn(2) == 0 {
		takes = fmt.Sprintf(`,{"__eventType":"$RuleDefined","$fields":%s},{"__eventType":"$TypeRetired","type":%s}],"takes_over":["$RuleDefined","$TypeRetired"]}`,
			g.pick(g.reference(), `{"$quote":{"rule":`+g.quoted(depth, 1)+`}}`), g.value(depth))
	} else {
		takes = "]}"
	}
	use := `{"$equal":[{"$":"found.x"},{"$":"if"}]}`
	data := fmt.Sprintf(`{"rule":%s,"on":%s,"id":"journal","each":{"line":{"in":"event.lines"}},"find":{"found":%s},
	  "let":{"if":{"$new_id":"uuid"}},"when":%s,"require":[{"uses \"all\"":%s},{%s:%s}],
	  "record":[{"__eventType":%s,"id":{"$":"if"}},{"__eventType":"Z"},{"__eventType":"Z","then":%s,"x y":%s}`+strings.ReplaceAll(takes, "%", "%%")+``,
		quoted(g.name()), quoted("On "+g.name()), find, g.condition(depth), use, quoted(g.name()), g.condition(depth),
		quoted("R"+g.name()), g.value(depth), g.value(depth))
	return Definition{orisun.RuleDefinedEventType, data}
}

func (g *generator) form(depth int) string {
	details := func(from ...string) string {
		var out string
		for _, detail := range from {
			if g.Intn(2) == 0 {
				out += "," + detail
			}
		}
		return out
	}
	if depth > 0 {
		switch g.Intn(4) {
		case 0:
			return g.fields(depth - 1)
		case 1:
			return `"` + g.pick("list_of", "map_of") + `":{` + g.form(depth-1) + `}` + details(`"at_least":1`, `"at_most":5`)
		}
	}
	switch g.Intn(6) {
	case 0:
		return `"is":"text"` + details(`"trimmed":true`, `"at_least":0`, `"at_most":9`)
	case 1:
		return `"is":"decimal"` + details(`"places":2`, `"at_least":"-1.50"`, `"at_most":"7"`)
	case 2:
		return `"is":"whole"` + details(`"at_least":-4`, `"at_most":-3`)
	case 3:
		return `"is":"uuid"` + details(`"version":7`)
	case 4:
		options := quoted("x")
		for i := range g.Intn(12) {
			options += "," + quoted(fmt.Sprint(g.name(), " ", i))
		}
		return `"one_of":[` + options + `]`
	}
	return `"is":"` + g.pick("true_or_false", "date", "moment") + `"`
}

func (g *generator) fields(depth int) string {
	var fields []string
	used := map[string]bool{}
	for range g.Intn(5) {
		name := g.pick(append(hardNames, "at", "at.x", "version", "trimmed.y", "or", "or.z", "optional", "places.1", "list", "a..b", "type")...)
		if used[name] {
			continue
		}
		used[name] = true
		optional := ""
		if g.Intn(2) == 0 {
			optional = `,"optional":true`
		}
		fields = append(fields, quoted(name)+":{"+g.form(depth)+optional+"}")
	}
	return `"fields":{` + strings.Join(fields, ",") + "}"
}

func (g *generator) typed() Definition {
	g.names = []string{"event"}
	required := ""
	if g.Intn(2) == 0 {
		required = `,"require":[{"a":` + g.condition(2) + `},{` + quoted(g.name()+"!") + `:{"$equal":[1,1]}}]`
	}
	return Definition{orisun.TypeDefinedEventType, `{"type":` + quoted("T"+g.name()) + `,` + g.fields(3) + required + `}`}
}

func (g *generator) view() Definition {
	find := func() string {
		g.names = []string{"event"} // rows are not known yet
		return `"find":{"found":[{"__eventType":` + quoted(g.name()) + `,"k.x y":` + g.number(1) + `}]}`
	}
	handler := func() string {
		parts := []string{find(), `"let":{"if":` + g.number(1) + `}`}
		single := g.pick("-7", quoted(g.name()), `{"$":"event.`+g.pick("id", "x y")+`"}`, g.op("$add", `{"$":"event.n"}`, "1"))
		rows := g.pick(`{"id":`+single+`,"a.b":"x"}`, `{"or":{"$":"found.x"}}`, `{"or":"y","set z":`+single+`}`)
		g.names = []string{"event", "found", "if", "row"}
		use := `{"$equal":[{"$":"found.x"},{"$":"if"}]}`
		if parts = append(parts, `"when":`+g.pick(use, `{"$all":[`+use+`,`+g.condition(2)+`]}`), `"rows":`+rows); g.Intn(4) == 0 {
			return "{" + strings.Join(append(parts, `"remove":true`), ",") + "}"
		}
		var set []string
		for _, field := range []string{"n", "set", "in.side", "odd`name"}[g.Intn(4):] {
			set = append(set, quoted(field)+":"+g.value(g.Intn(3)))
		}
		return "{" + strings.Join(append(parts, `"set":{`+strings.Join(set, ",")+"}"), ",") + "}"
	}
	var on []string
	used := map[string]bool{}
	for _, shared := range []string{handler(), "[" + handler() + "," + handler() + "]"} {
		for range 1 + g.Intn(3) {
			if name := g.name(); !used[name] {
				used[name] = true
				on = append(on, quoted(name)+":"+shared)
			}
		}
	}
	g.names = []string{"row.n"}
	return Definition{orisun.ViewDefinedEventType, `{"view":` + quoted(g.name()) + `,"key":["id","a.b"],"indexes":[["or","set z"],["index"]],"on":{` +
		strings.Join(on, ",") + `},"derive":{"worked out.1":` + g.value(2) + `,"on":` + g.value(1) + `}}`}
}

func (g *generator) reaction() Definition {
	g.names = []string{"row"}
	due := g.pick(``, `"due":"due",`, `"due":"in.x y","time_zone":"Africa/Lagos",`)
	if g.Intn(2) == 0 {
		due += fmt.Sprintf(`"to":%s,"then":{"__eventType":%s,"x":%s},`, g.pick(`"ledger"`, `"to"`, `"b_2"`), quoted("T"+g.name()), g.value(2))
	}
	return Definition{orisun.ReactionDefinedEventType, fmt.Sprintf(`{"reaction":%s,"for":%s,%s"save":{"__eventType":%s,"id":%s,"save":%s}}`,
		quoted(g.name()), quoted(g.name()), due, quoted("E"+g.name()), g.value(g.Intn(4)), g.value(1))}
}

func TestRoundTripRandomDefinitions(t *testing.T) {
	t.Parallel()
	const shards = 4
	var tried [shards]map[string]int
	t.Run("all", func(t *testing.T) {
		for shard := range shards {
			t.Run(fmt.Sprint(shard), func(t *testing.T) {
				t.Parallel()
				g := &generator{Rand: rand.New(rand.NewSource(int64(shard + 1)))}
				tried[shard] = make(map[string]int)
				for range 20000 / shards {
					for _, make := range []func() Definition{g.function, g.rule, g.typed, g.view, g.reaction} {
						definition := make()
						if _, err := rules.ParseChange(definition.EventType, definition.Data); err != nil {
							continue
						}
						tried[shard][definition.EventType]++
						requireRoundTrip(t, definition)
					}
				}
			})
		}
	})
	total := make(map[string]int)
	for _, counts := range tried {
		for eventType, count := range counts {
			total[eventType] += count
		}
	}
	t.Log(total)
	require.Len(t, total, 5)
	for eventType, count := range total {
		require.Greater(t, count, 4500, eventType)
	}
}

// Whatever Read is given, it returns; and whatever it accepts can be printed.
func TestReadDamagedText(t *testing.T) {
	t.Parallel()
	g := &generator{Rand: rand.New(rand.NewSource(2))}
	var definitions []Definition
	for _, data := range append(storagecontract.DebtFunctions, dataOfRepayments(t)...) {
		definitions = append(definitions, Definition{orisun.FunctionDefinedEventType, data})
	}
	for len(definitions) < 40 {
		view := g.view()
		if _, err := rules.ParseChange(view.EventType, view.Data); err == nil {
			definitions = append(definitions, view)
		}
	}
	var accepted atomic.Int64
	t.Run("all", func(t *testing.T) {
		for i, definition := range definitions {
			t.Run(fmt.Sprint(i), func(t *testing.T) {
				t.Parallel()
				random := rand.New(rand.NewSource(int64(i)))
				source, err := Print(definition)
				require.NoError(t, err)
				for range 1500 {
					at, to := random.Intn(len(source)), random.Intn(len(source))
					length := 1 + random.Intn(min(12, len(source)-at))
					damaged := source[:at] + source[at+length:]
					if random.Intn(2) == 0 {
						to = min(to, len(damaged))
						damaged = damaged[:to] + source[at:at+length] + damaged[to:]
					}
					read, err := Read(damaged)
					if err != nil {
						continue
					}
					accepted.Add(1)
					for _, definition := range read {
						requireRoundTrip(t, definition)
					}
				}
			})
		}
	})
	require.Greater(t, accepted.Load(), int64(100))
}

func dataOfRepayments(t *testing.T) []string {
	content, err := os.ReadFile("../testdata/repayment_functions.jsonl")
	require.NoError(t, err)
	return strings.Split(strings.TrimSpace(string(content)), "\n")
}

func TestQuotedDefinition(t *testing.T) {
	const source = "rule limit on SetLimit\n  record $RuleDefined = quote({\n    rule: unquote(join([\"limit\", event.account], \"/\"))\n    on: \"Pay\"\n    require: [{within: {`$at_most`: [{`$`: \"event.amount\"}, unquote(event.limit)]}}]\n  })\n  takes_over $RuleDefined\n"
	definitions, err := Read(source)
	require.NoError(t, err)
	require.JSONEq(t, `{"rule":"limit","on":"SetLimit","takes_over":["$RuleDefined"],"record":[{"__eventType":"$RuleDefined","$fields":{"$quote":{
	  "rule":{"$unquote":{"$join":[["limit",{"$":"event.account"}],"/"]}},"on":"Pay",
	  "require":[{"within":{"$at_most":[{"$":"event.amount"},{"$unquote":{"$":"event.limit"}}]}}]}}}]}`, definitions[0].Data)
	text, err := Print(definitions[0])
	require.NoError(t, err)
	require.Equal(t, source, text)

	for source, why := range map[string]string{
		`function f(a) = unquote(a)`:                  "only inside quote",
		`function f(a) = quote(a)`:                    `expected quoted JSON or unquote(...), not "a"`,
		`function f(a) = quote(1 + 1)`:                `expected ")"`,
		`function f(a) = quote({x: a})`:               "expected quoted JSON",
		`function quote(a) = a`:                       "already has a meaning",
		`function f(a) = [a, quote({x: unquote(b)})]`: `unknown name "b"`,
	} {
		_, err := Read(source)
		require.ErrorContains(t, err, why, source)
	}
}

func TestReadRuleThatRecordsDefinitions(t *testing.T) {
	const source = "rule approve on Approve\n  find proposal = last Proposed where change == event.change\n  record $RuleDefined = proposal.definition\n  record $RuleRetired {\n    rule: proposal.old\n  }\n  takes_over $RuleDefined, $RuleRetired\n"
	definitions, err := Read(source)
	require.NoError(t, err)
	require.JSONEq(t, `{"rule":"approve","on":"Approve","find":{"proposal":[{"__eventType":"Proposed","change":{"$":"event.change"}}]},
	  "record":[{"__eventType":"$RuleDefined","$fields":{"$":"proposal.definition"}},{"__eventType":"$RuleRetired","rule":{"$":"proposal.old"}}],
	  "takes_over":["$RuleDefined","$RuleRetired"]}`, definitions[0].Data)
	text, err := Print(definitions[0])
	require.NoError(t, err)
	require.Equal(t, source, text)
}
