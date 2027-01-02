package rules

import (
	"errors"
	"fmt"
	"maps"
	"math/rand"
	"slices"
	"strings"
	"testing"

	"github.com/OrisunLabs/Orisun/internal/statuscode"
	"github.com/OrisunLabs/Orisun/orisun"
	"github.com/goccy/go-json"
	"github.com/stretchr/testify/require"
)

const uuid7 = "0190a5d2-7c4e-7000-8000-0123456789ab"

// typed returns a set of types and rules, which must fit together.
func typed(t *testing.T, types []string, definitions ...string) (*Set, error) {
	t.Helper()
	set := setOf(t, definitions...)
	for _, definition := range types {
		change, err := ParseChange(orisun.TypeDefinedEventType, definition)
		require.NoError(t, err, definition)
		set = set.With(change)
	}
	return set, set.check()
}

func typeViolation(t *testing.T, err error) map[string]string {
	t.Helper()
	var coded *statuscode.Error
	require.True(t, errors.As(err, &coded), "%v", err)
	require.Equal(t, statuscode.InvalidArgument, statuscode.CodeOf(err), "%v", err)
	require.Equal(t, statuscode.ReasonTypeViolation, coded.Reason())
	return coded.Metadata()
}

func TestTypeForms(t *testing.T) {
	for _, tc := range []struct {
		form     string
		accepted []string
		refused  map[string]string
	}{
		{`{"is":"text"}`, []string{`""`, `" a "`, `"12"`, `"2026-01-01"`}, map[string]string{
			`1`: "must be text", `true`: "must be text", `{}`: "must be text", `"a\u0000"`: "valid Unicode", `null`: "is missing"}},
		{`{"is":"text","trimmed":true,"at_least":1,"at_most":3}`, []string{`"a b"`, `"日本語"`}, map[string]string{
			`""`: "must have at least 1 characters", `"abcd"`: "must have at most 3 characters", `" a"`: "must not start or end with space", `"a\u00a0"`: "must not start or end with space"}},
		{`{"is":"whole","at_least":-1,"at_most":5}`, []string{`-1`, `0`, `5`}, map[string]string{
			`-2`: "must be at least -1", `6`: "must be at most 5", `"1"`: "whole JSON number", `1.5`: "whole JSON number", `1e0`: "whole JSON number"}},
		{`{"is":"decimal","places":2,"at_least":"0.01"}`, []string{`"0.01"`, `"7"`, `"99999999999999999999.99"`}, map[string]string{
			`"0"`: "must be at least 0.01", `"1.005"`: "at most 2 decimal places", `1`: "a decimal in text", `"1e3"`: "a decimal in text", `"01"`: "a decimal in text", `"-0"`: "a decimal in text"}},
		{`{"is":"true_or_false"}`, []string{`true`, `false`}, map[string]string{`"true"`: "must be true or false", `0`: "must be true or false"}},
		{`{"is":"date"}`, []string{`"2024-02-29"`}, map[string]string{`"2023-02-29"`: "must be a date", `"2026-1-1"`: "must be a date", `20260101`: "must be a date"}},
		{`{"is":"moment"}`, []string{`"2026-12-31T17:30:00Z"`, `"2026-12-31T17:30:00.5Z"`}, map[string]string{
			`"2026-12-31T17:30:00+01:00"`: "in UTC", `"2026-12-31T17:30:00.50Z"`: "in UTC", `"2026-12-31T17:30:00+00:00"`: "in UTC", `"2026-12-31"`: "in UTC"}},
		{`{"is":"uuid"}`, []string{`"` + uuid7 + `"`, `"c0ffee00-1234-4321-8765-0123456789ab"`}, map[string]string{
			`"` + strings.ToUpper(uuid7) + `"`: "in lowercase", `"` + strings.ReplaceAll(uuid7, "-", "") + `"`: "in lowercase", `"00000000-0000-0000-0000-000000000000"`: "must be a uuid", `"x"`: "must be a uuid"}},
		{`{"is":"uuid","version":7}`, []string{`"` + uuid7 + `"`}, map[string]string{`"c0ffee00-1234-4321-8765-0123456789ab"`: "version 7"}},
		{`{"one_of":["a","b"]}`, []string{`"a"`, `"b"`}, map[string]string{`"c"`: `must be "a" or "b"`, `1`: `must be "a" or "b"`}},
		{`{"list_of":{"is":"whole"},"at_least":1,"at_most":2}`, []string{`[1]`, `[1,2]`}, map[string]string{
			`[]`: "at least 1 items", `[1,2,3]`: "at most 2 items", `[1,"2"]`: "item 2: must be a whole", `[null]`: "item 1: is missing", `{}`: "must be a list"}},
		{`{"map_of":{"is":"decimal"},"at_most":1}`, []string{`{}`, `{"any.name":"1"}`}, map[string]string{
			`{"a":1}`: `field "a": must be a decimal`, `{"a":"1","b":"2"}`: "at most 1 fields", `{"a":null}`: `field "a": is missing`, `[]`: "must be an object"}},
		{`{"fields":{"a":{"is":"whole"},"b":{"is":"whole","optional":true}}}`, []string{`{"a":1}`, `{"b":2,"a":1}`, `{"a":1,"b":null}`}, map[string]string{
			`{"b":1}`: `field "a": is missing`, `{"a":1,"c":1}`: `field "c": is not part of the type`, `{"a":1,"a":1}`: `field "a" is repeated`, `{"a":1,"b":"x"}`: `field "b": must be a whole`,
			`{"a":1,"__eventType":"x"}`: "is not part of the type"}},
	} {
		set, err := typed(t, []string{`{"type":"E","fields":{"x":` + tc.form + `}}`})
		require.NoError(t, err)
		l := &log{T: t, rules: set}
		for _, value := range tc.accepted {
			l.accept("E", `{"x":`+value+`}`)
		}
		for value, want := range tc.refused {
			err := l.save(event{"E", `{"x":` + value + `}`})
			metadata := typeViolation(t, err)
			require.ErrorContains(t, err, want, "%s %s", tc.form, value)
			require.Equal(t, map[string]string{"event_type": "E", "field": "x"}, metadata)
		}
	}
}

func TestTypeCoversTheWholeEvent(t *testing.T) {
	set, err := typed(t, []string{`{"type":"Transfer","fields":{"from":{"is":"text"},"to":{"is":"text"},"note":{"is":"text","optional":true}},
		"require":[{"accounts differ":{"$not":{"$equal":[{"$":"event.from"},{"$":"event.to"}]}}}]}`})
	require.NoError(t, err)
	l := &log{T: t, rules: set}
	l.accept("Transfer", `{"from":"a","to":"b"}`)
	l.accept("Other", `{"anything":["goes",null,1e5]}`)
	for data, want := range map[string]map[string]string{
		`{"from":"a"}`:                    {"event_type": "Transfer", "field": "to"},
		`{"from":"a","to":"b","nte":"x"}`: {"event_type": "Transfer", "field": "nte"},
		`{"from":"a","to":"a"}`:           {"event_type": "Transfer", "requirement": "accounts differ"},
	} {
		require.Equal(t, want, typeViolation(t, l.save(event{"Transfer", data})), data)
	}
	// One malformed event refuses the whole save.
	before := len(l.events)
	require.Error(t, l.save(event{"Transfer", `{"from":"a","to":"b"}`}, event{"Transfer", `{}`}))
	require.Len(t, l.events, before)

	require.True(t, set.Applies("Transfer"))
	retired, err := ParseChange(orisun.TypeRetiredEventType, `{"type":"Transfer","reason":"unused"}`)
	require.NoError(t, err)
	l.rules = set.With(retired)
	require.False(t, l.rules.Applies("Transfer"))
	l.accept("Transfer", `{}`)
}

const payTypes = `{"type":"Paid","fields":{"id":{"is":"uuid","version":7},"total":{"is":"decimal"},"count":{"is":"whole"},
	"kind":{"one_of":["cash","card"]},"note":{"is":"text","optional":true},
	"lines":{"list_of":{"fields":{"amount":{"is":"decimal"}}},"optional":true},"by_kind":{"map_of":{"is":"decimal"},"optional":true}},
	"require":[{"total is positive":{"$less_than":[0,{"$":"event.total"}]}}]}`

func TestFactsHaveTheFormOfTheirType(t *testing.T) {
	set, err := typed(t, []string{payTypes}, `{"rule":"pay","on":"Pay","let":{"empty":{"$sum":"event.none.amount"}},
		"record":[{"__eventType":"Paid","id":{"$new_id":"uuid"},"kind":{"$":"event.kind"},"note":{"$":"event.note"},
		"total":{"$add":[{"$":"event.total"},{"$":"empty"}]},"count":{"$add":[{"$":"event.count"},1]},
		"lines":[{"amount":{"$add":[{"$":"event.total"},0]}}],"by_kind":{"cash":{"$add":[1,1]}}}]}`)
	require.NoError(t, err)
	l := &log{T: t, rules: set}
	recorded := func(data string) string {
		t.Helper()
		require.NoError(t, l.save(event{"Pay", data}))
		fields := make(map[string]any)
		last := l.events[len(l.events)-1]
		require.Equal(t, "Paid", last.eventType)
		require.NoError(t, json.Unmarshal([]byte(last.data), &fields))
		delete(fields, "id")
		rest, err := json.Marshal(fields)
		require.NoError(t, err)
		return string(rest)
	}
	// Calculated numbers take the spelling of their form, and an optional field
	// without a value is left out.
	require.JSONEq(t, `{"total":"5","count":3,"kind":"cash","lines":[{"amount":"5"}],"by_kind":{"cash":"2"}}`,
		recorded(`{"total":5,"count":"2","kind":"cash","none":[]}`))
	require.JSONEq(t, `{"total":"5.50","count":3,"kind":"card","note":"x","lines":[{"amount":"5.50"}],"by_kind":{"cash":"2"}}`,
		recorded(`{"total":"5.50","count":2,"kind":"card","note":"x","none":[]}`))

	// The request is at fault, so these refuse it like any broken rule.
	l.refuse("Pay", `{"total":5,"count":2,"kind":"cheque","none":[]}`, `cannot record Paid: field "kind": must be "cash" or "card"`)
	l.refuse("Pay", `{"total":5,"count":"1.5","kind":"cash","none":[]}`, `cannot record Paid: field "count": must be a whole`)
	l.refuse("Pay", `{"total":5,"count":1,"none":[]}`, `cannot record Paid: field "kind": "event.kind" is missing`)
	l.refuse("Pay", `{"total":0,"count":1,"kind":"cash","none":[]}`, `cannot record Paid: "total is positive" does not hold`)
}

func TestRulesAreCheckedAgainstTypes(t *testing.T) {
	types := []string{
		`{"type":"Pay","fields":{"debt":{"is":"text"},"amount":{"is":"decimal"},"on":{"is":"date"},"n":{"is":"whole"},"kind":{"one_of":["cash","card"]},
		  "lines":{"list_of":{"fields":{"amount":{"is":"decimal"},"account":{"is":"text"},"tags":{"list_of":{"is":"text"}}}}},
		  "bands":{"map_of":{"is":"decimal"}},"who":{"fields":{"name":{"is":"text"}}},"scopes.loan":{"is":"text"},"at":{"is":"moment"}}}`,
		`{"type":"Opened","fields":{"debt":{"is":"text"},"owed":{"is":"decimal"},"since":{"is":"date"}}}`,
		`{"type":"Changed","fields":{"debt":{"is":"text"},"owed":{"is":"decimal"},"by":{"is":"text"}}}`,
		`{"type":"Recorded","fields":{"owed":{"is":"decimal"},"day":{"is":"date"},"kind":{"one_of":["a","b"]},"note":{"is":"text","optional":true},
		  "in":{"fields":{"x":{"is":"whole"}},"optional":true},"all":{"list_of":{"fields":{"x":{"is":"whole"}}},"optional":true}}}`,
	}
	rule := func(parts string) string { return `{"rule":"r","on":"Pay",` + parts + `}` }
	holds := func(condition string) string { return rule(`"require":[{"c":` + condition + `}]`) }
	find := func(criterion, condition string) string {
		return rule(`"find":{"f":[` + criterion + `]},"require":[{"c":` + condition + `}]`)
	}
	const opened, changed = `{"__eventType":"Opened","debt":{"$":"event.debt"}}`, `{"__eventType":"Changed","debt":{"$":"event.debt"}}`
	known := func(name string) string { return `{"$equal":[{"$":"` + name + `"},{"$":"` + name + `"}]}` }
	record := func(fields string) string { return rule(`"record":[{"__eventType":"Recorded",` + fields + `}]`) }
	const good = `"owed":"0.00","day":{"$":"event.on"},"kind":"a"`

	for _, definition := range []string{
		holds(known("event.who.name")), holds(known("event.scopes.loan")), holds(`{"$equal":[{"$get":[{"$":"event.scopes"},"loan"]},"x"]}`), holds(known("event.bands.any")), holds(known("event.__dateCreated")), holds(known("event.__eventType")),
		holds(`{"$less_than":[{"$add":[{"$":"event.amount"},{"$":"event.n"}]},10]}`),
		holds(`{"$less_than":[{"$":"event.on"},"2026-01-01"]}`),
		holds(`{"$less_than":[{"$date_in":[{"$":"event.at"},"UTC"]},{"$":"event.on"}]}`),
		holds(`{"$equal":[{"$sum":"event.lines.amount"},{"$":"event.amount"}]}`),
		holds(`{"$equal":[{"$":"event.kind"},"cash"]}`),
		holds(`{"$less_than":[0,{"$get":[{"$":"event.bands"},{"$":"event.debt"}]}]}`),
		holds(`{"$less_than":[0,{"$fold":{"in":{"$":"event.lines"},"as":"l","start":0,"next":{"$add":[{"$":"so_far"},{"$":"l.amount"}]}}}]}`),
		rule(`"let":{"first":{"$":"event.who"}},"require":[{"c":` + known("first.name") + `}]`),
		rule(`"each":{"line":{"in":"event.lines","by":"account"}},"require":[{"c":{"$less_than":[0,{"$sum":"line.amount"}]}},{"d":` + known("line.account") + `}]`),
		rule(`"id":"debt","each":{"line":{"in":"event.lines"}},"require":[{"c":` + known("line.amount") + `}]`),
		// A field of any of the events that a lookup can find.
		find(opened+`,`+changed, known("f.since")), find(opened+`,`+changed, known("f.by")),
		// Nothing is known about an event without a type.
		find(opened+`,{"__eventType":"Else","x":"1"}`, known("f.whatever")), find(`{"debt":{"$":"event.debt"}}`, known("f.whatever")),
		find(`{"__eventType":"Opened","since":{"$at_most":{"$":"event.on"}}}`, known("f.owed")),
		record(`"owed":1,"day":{"$":"event.on"},"kind":"a"`), // written as "1"
		record(good), record(good + `,"note":{"$":"event.on"},"in":{"x":{"$":"event.n"}},"all":[{"x":1}]`),
		record(`"owed":{"$sum":"event.lines.amount"},"day":{"$if":[{"$equal":[{"$":"event.n"},1]},{"$":"event.on"},"2026-01-01"]},"kind":{"$":"event.debt"}`),
	} {
		_, err := typed(t, types, definition)
		require.NoError(t, err, definition)
	}

	for definition, want := range map[string]string{
		holds(known("event.amont")):                                     `"event.amont" does not exist: "amont" is not a field of Pay`,
		holds(known("event.amount.x")):                                  `"amount.x" is not a field of Pay`,
		holds(known("event.who.nme")):                                   `"who.nme" is not a field of Pay`,
		holds(known("event.who")):                                       `"event.who" must be a single value, not an object`,
		holds(`{"$":"event.amount"}`):                                   `must be a condition, not a number`,
		holds(`{"$less_than":[{"$add":[{"$":"event.on"},1]},10]}`):      `$add: "event.on" must be a number, not a date`,
		holds(`{"$less_than":[{"$":"event.on"},{"$":"event.amount"}]}`): `cannot compare a date with a number`,
		holds(`{"$less_than":[{"$":"event.debt"},1]}`):                  `"event.debt" must be a number, a date, or a moment, not text`,
		holds(`{"$equal":[{"$":"event.kind"},"cahs"]}`):                 `"event.kind" is never "cahs"`,
		holds(`{"$equal":[{"$sum":"event.lines.amont"},1]}`):            `"event.lines.amont" does not exist`,
		holds(`{"$equal":[{"$sum":"event.lines.account"},1]}`):          `"event.lines.account" must be a number, not text`,
		holds(`{"$equal":[{"$sum":"event.who.name"},1]}`):               `does not lead to a list`,
		holds(`{"$equal":[{"$get":[{"$":"event.who"},"nme"]},1]}`):      `"nme" is not a field of it`,
		holds(`{"$less_than":[0,{"$fold":{"in":{"$":"event.lines"},"as":"l","start":0,"next":{"$":"l.amont"}}}]}`): `"l.amont" does not exist`,
		holds(`{"$let":{"a":{"$":"event.who"}},"in":` + known("a.nme") + `}`):                                      `"a.nme" does not exist`,
		rule(`"let":{"first":{"$":"event.who"}},"require":[{"c":` + known("first.nme") + `}]`):                     `"first.nme" does not exist`,
		rule(`"id":"dbt"`):   `id: "dbt" is not a field of Pay`,
		rule(`"id":"lines"`): `id: field "lines" of Pay must be a single value, not a list`,
		rule(`"when":` + known("event.x") + `,"require":[{"c":true}]`):                                                         `when: $equal: "event.x" does not exist`,
		rule(`"each":{"line":{"in":"event.line"}},"require":[{"c":` + known("line.x") + `}]`):                                  `each: "line" is not a field of Pay`,
		rule(`"each":{"line":{"in":"event.lines","by":"acount"}},"require":[{"c":true}]`):                                      `each: by: "acount" is not a field of the items`,
		rule(`"each":{"line":{"in":"event.lines"}},"require":[{"c":` + known("line.amont") + `}]`):                             `"line.amont" does not exist`,
		rule(`"each":{"line":{"in":"event.lines","by":"account"}},"require":[{"c":{"$less_than":[0,{"$sum":"line.amont"}]}}]`): `"line.amont" does not exist`,
		find(opened+`,`+changed, known("f.sinc")):                                                                              `"f.sinc" does not exist: "sinc" is not a field of the events that "f" finds`,
		find(`{"__eventType":"Opened","dbt":"1"}`, known("f.owed")):                                                            `find: "f": "dbt" is not a field of Opened`,
		find(`{"__eventType":"Opened","debt":{"$":"event.dbt"}}`, known("f.owed")):                                             `"event.dbt" does not exist`,
		find(`{"__eventType":"Opened","owed":{"$at_most":1}}`, known("f.owed")):                                                `can have limits only if it is a date or a whole number`,
		find(`{"__eventType":"Pay","kind":"cahs"}`, known("f.n")):                                                              `field "kind" of Pay is never "cahs"`,
		record(good + `,"nte":"x"`):                                                                            `record: Recorded: field "nte": is not part of the type`,
		record(`"owed":"1","kind":"a"`):                                                                        `field "day": is missing`,
		record(`"owed":"1","day":{"$":"event.on"},"kind":"a","in":{"x":"1"}`):                                  `field "in": field "x": must be a whole JSON number`,
		record(`"owed":{"$":"event.n"},"day":{"$":"event.on"},"kind":"a"`):                                     `"event.n" must be a decimal in text, such as "12.50", not a whole JSON number`,
		record(`"owed":"1","day":{"$":"event.n"},"kind":"a"`):                                                  `"event.n" must be a date, not a number`,
		record(`"owed":"1","day":{"$if":[{"$equal":[{"$":"event.n"},1]},{"$":"event.on"},"soon"]},"kind":"a"`): `field "day": must be a date`,
		record(`"owed":"1","day":{"$":"event.on"},"kind":{"$default":[{"$":"event.debt"},"c"]}`):               `must be "a" or "b"`,
		record(good + `,"in":{"y":1}`):                                                                         `field "in": field "y": is not part of the type`,
		record(good + `,"in":{}`):                                                                              `field "in": field "x": is missing`,
		record(good + `,"all":[{"x":"1"}]`):                                                                    `field "all": item 1: field "x": must be a whole`,
	} {
		_, err := typed(t, types, definition)
		require.Equal(t, statuscode.FailedPrecondition, statuscode.CodeOf(err), "%s: %v", definition, err)
		require.ErrorContains(t, err, `rule "r" does not fit the types it uses: `, definition)
		require.ErrorContains(t, err, want, definition)
	}
}

// A type and the rules that use it change together or not at all.
func TestTypeChangesAreCheckedWithRules(t *testing.T) {
	request := func(eventType, data string) Request {
		change, err := ParseChange(eventType, data)
		require.NoError(t, err)
		return Request{EventType: eventType, Data: data, Change: &change}
	}
	typeWith := func(field string) Request {
		return request(orisun.TypeDefinedEventType, `{"type":"E","fields":{"`+field+`":{"is":"whole"}}}`)
	}
	ruleWith := func(field string) Request {
		return request(DefinedEventType, `{"rule":"r","on":"E","require":[{"c":{"$less_than":[0,{"$":"event.`+field+`"}]}}]}`)
	}
	var set *Set
	save := func(requests ...Request) error {
		if _, err := set.Answer(requests, now, history{}.find); err != nil {
			return err
		}
		for _, r := range requests {
			set = set.With(*r.Change)
		}
		return nil
	}
	require.NoError(t, save(ruleWith("a")))
	require.ErrorContains(t, save(typeWith("b")), `"a" is not a field of E`)
	require.NoError(t, save(typeWith("b"), ruleWith("b")))
	require.ErrorContains(t, save(ruleWith("a")), `"a" is not a field of E`)
	require.ErrorContains(t, save(typeWith("a")), `"b" is not a field of E`)
	require.NoError(t, save(ruleWith("a"), typeWith("a")))

	calling := `{"type":"F","fields":{"n":{"is":"whole"}},"require":[{"c":{"$call":["ok",{"$":"event.n"}]}}]}`
	require.ErrorContains(t, save(request(orisun.TypeDefinedEventType, calling)), `type "F" calls function "ok", which is not defined`)
	require.NoError(t, save(request(orisun.TypeDefinedEventType, calling), request(orisun.FunctionDefinedEventType, `{"function":"ok","of":["n"],"is":{"$less_than":[0,{"$":"n"}]}}`)))
	require.ErrorContains(t, save(request(orisun.FunctionRetiredEventType, `{"function":"ok"}`)), "not defined")
	l := &log{T: t, rules: set}
	l.accept("F", `{"n":1}`)
	typeViolation(t, l.save(event{"F", `{"n":0}`}))
}

func TestParseRejectsUnreadableTypes(t *testing.T) {
	field := func(form string) string { return `{"type":"T","fields":{"a":` + form + `}}` }
	deep := strings.Repeat(`{"list_of":`, 70) + `{"is":"text"}` + strings.Repeat(`}`, 70)
	for definition, want := range map[string]string{
		`{`: "not valid JSON", `{"type":"T"}`: "type and fields are required", `{"fields":{}}`: "type and fields are required",
		`{"type":"$RuleDefined","fields":{}}`:         "belong to Orisun",
		`{"type":"T","fields":{},"extra":1}`:          `unknown field "extra"`,
		`{"type":"T","fields":{"__x":{"is":"text"}}}`: "reserved",
		field(`{}`):                                        "must say what it is",
		field(`{"is":"string"}`):                           `unknown form "string"`,
		field(`{"is":"list_of"}`):                          `unknown form "list_of"`,
		field(`{"is":"text","one_of":["a"]}`):              "must say one thing",
		field(`{"is":"text","optional":false}`):            "must be true, or left out",
		field(`{"is":"text","places":2}`):                  `unknown detail "places" of text`,
		field(`{"is":"text","at_least":-1}`):               "cannot be negative",
		field(`{"is":"text","at_least":3,"at_most":2}`):    "at_least is more than at_most",
		field(`{"is":"whole","at_least":"1"}`):             "must be a JSON number",
		field(`{"is":"decimal","at_least":1}`):             "must be a decimal in text",
		field(`{"is":"decimal","places":1.5}`):             "must be a whole number",
		field(`{"is":"uuid","version":9}`):                 "from 1 to 8",
		field(`{"one_of":[]}`):                             "must not be empty",
		field(`{"one_of":["a","a"]}`):                      "repeated",
		field(`{"one_of":[1]}`):                            "must be a string",
		field(`{"list_of":{"is":"text","optional":true}}`): "only a field can be optional",
		field(deep): "cannot nest deeper",
		`{"type":"T","fields":{},"require":[{"c":{"$equal":[{"$":"x.y"},1]}}]}`:          `unknown name "x"`,
		`{"type":"T","fields":{},"require":[{"c":{"$equal":[{"$":"event.y"},1]}}]}`:      `"y" is not a field of the event`,
		`{"type":"T","fields":{},"require":[{"c":{"$equal":[{"$new_id":"uuid"},"x"]}}]}`: `can only be used`,
	} {
		_, err := ParseType(definition)
		require.ErrorContains(t, err, want, definition)
	}
}

// What the check in advance refuses must really never work. Random rules run
// against random events that fit the types: if a rule ever accepts an event, the
// check must have accepted the rule. Operations that can skip a part, such as $if,
// are left out: a part that cannot work is refused even if it is never reached.
func TestCheckInAdvanceRefusesOnlyWhatCannotWork(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewSource(1))
	forms := map[string]struct {
		form   string
		values []string
	}{
		"text":  {`{"is":"text"}`, []string{`"a"`, `"b"`}},
		"whole": {`{"is":"whole"}`, []string{`0`, `1`, `-3`}},
		"dec":   {`{"is":"decimal"}`, []string{`"0"`, `"1.50"`, `"1"`}},
		"flag":  {`{"is":"true_or_false"}`, []string{`true`, `false`}},
		"date":  {`{"is":"date"}`, []string{`"2026-01-01"`, `"2026-01-02"`}},
		"at":    {`{"is":"moment"}`, []string{`"2026-01-01T00:00:00Z"`}},
		"one":   {`{"one_of":["a","1","2026-01-01"]}`, []string{`"a"`, `"1"`, `"2026-01-01"`}},
		"list":  {`{"list_of":{"fields":{"n":{"is":"whole"},"d":{"is":"decimal"}}}}`, []string{`[{"n":1,"d":"1"}]`, `[{"n":2,"d":"2"},{"n":0,"d":"0"}]`}},
		"map":   {`{"map_of":{"is":"whole"}}`, []string{`{"a":1,"b.c":2}`}},
		"obj":   {`{"fields":{"n":{"is":"whole"},"t.u":{"is":"text"}}}`, []string{`{"n":1,"t.u":"a"}`}},
	}
	names := slices.Sorted(maps.Keys(forms))
	var fields []string
	for _, name := range names {
		fields = append(fields, `"`+name+`":`+forms[name].form, `"o_`+name+`":`+strings.TrimSuffix(forms[name].form, "}")+`,"optional":true}`)
	}
	typeOf := func(name string) string {
		return `{"type":"` + name + `","fields":{` + strings.Join(fields, ",") + `}}`
	}
	pick := func(from ...string) string { return from[rng.Intn(len(from))] }
	var value func(depth int, locals []string) string
	value = func(depth int, locals []string) string {
		if depth == 0 || rng.Intn(4) == 0 {
			if rng.Intn(4) == 0 {
				return pick(`0`, `"1"`, `"a"`, `true`, `"2026-01-01"`, `"zz"`)
			}
			path := pick(append([]string{"event", "event", "f"}, locals...)...)
			if slices.Contains(locals, path) && rng.Intn(2) == 0 {
				return `{"$":"` + path + `"}`
			}
			path += "." + pick(names...)
			switch rng.Intn(6) {
			case 0:
				path += "." + pick("n", "a", "t.u", "b.c", "zz", "d")
			case 1:
				path = path[:strings.LastIndexByte(path, '.')] + "." + pick("n", "d", "zz", "o_text", "o_whole")
			}
			return `{"$":"` + path + `"}`
		}
		v := func() string { return value(depth-1, locals) }
		switch op := pick("$add", "$min", "$less_than", "$at_most", "$not", "$sum", "$fold", "$let", "$get", "$add_days", "$year", "$append", "$merge", "$date_in", "$join"); op {
		case "$not", "$year":
			return `{"` + op + `":` + v() + `}`
		case "$date_in":
			return `{"$date_in":[` + v() + `,"UTC"]}`
		case "$sum":
			return `{"$sum":"event.` + pick("list.n", "list.d", "list.zz", "obj.n", "map.a.b") + `"}`
		case "$fold":
			return `{"$fold":{"in":` + v() + `,"as":"i` + fmt.Sprint(depth) + `","start":` + v() + `,"next":` + value(depth-1, append(slices.Clip(locals), "i"+fmt.Sprint(depth), "so_far")) + `}}`
		case "$let":
			return `{"$let":{"l` + fmt.Sprint(depth) + `":` + v() + `},"in":` + value(depth-1, append(slices.Clip(locals), "l"+fmt.Sprint(depth))) + `}`
		default:
			return `{"` + op + `":[` + v() + `,` + v() + `]}`
		}
	}
	eventData := func() string {
		var data []string
		for _, name := range names {
			data = append(data, `"`+name+`":`+pick(forms[name].values...))
			if rng.Intn(3) > 0 {
				data = append(data, `"o_`+name+`":`+pick(forms[name].values...))
			}
		}
		return "{" + strings.Join(data, ",") + "}"
	}
	used, refused, worked := 0, 0, 0
	for range 60000 {
		definition := `{"rule":"r","on":"E","find":{"f":[{"__eventType":"F","text":{"$":"event.text"}}]},
			"let":{"use":{"$":"f.__eventType"}},"when":{"$equal":[{"$":"use"},{"$":"use"}]},
			"record":[{"__eventType":"G","` + pick(names...) + `":` + value(3, nil) + `}]}`
		change, err := ParseChange(DefinedEventType, definition)
		if err != nil {
			continue
		}
		used++
		// G has one required field, which the rule records.
		field := change.rule.record[0].fields[0].field
		var set *Set
		for _, definition := range []string{typeOf("E"), typeOf("F"), `{"type":"G","fields":{"` + field + `":` + forms[field].form + `}}`} {
			typed, err := ParseChange(orisun.TypeDefinedEventType, definition)
			require.NoError(t, err)
			set = set.With(typed)
		}
		set = set.With(change)
		inAdvance := set.check()
		if inAdvance != nil {
			if strings.Contains(inAdvance.Error(), "does not exist") {
				continue // refused even where a missing value would do no harm
			}
			refused++
		}
		for range 6 {
			facts, err := set.Answer([]Request{{EventType: "E", Data: eventData()}}, now, history{{"F", eventData()}}.find)
			if err == nil && len(facts[0]) > 0 {
				worked++
				require.NoError(t, inAdvance, "%s recorded %s", definition, facts[0][0].Data)
				break
			}
		}
	}
	t.Logf("%d rules, %d refused in advance, %d recorded a fact", used, refused, worked)
	require.Greater(t, min(refused, worked), 500)
}

func TestDryRunChecksFactsAgainstTypes(t *testing.T) {
	var set *Set
	for _, data := range []string{
		`{"type":"Pay","fields":{"amount":{"is":"decimal"},"note":{"is":"text","optional":true}}}`,
		`{"type":"Paid","fields":{"amount":{"is":"decimal","at_least":"1"},"note":{"is":"text","optional":true}}}`,
	} {
		change, err := ParseChange(orisun.TypeDefinedEventType, data)
		require.NoError(t, err)
		set = set.With(change)
	}
	_, err := NewDryRun(set, `{"rule":"pay","on":"Pay","record":[{"__eventType":"Paid","amount":{"$":"event.amuont"}}]}`, 1)
	require.ErrorContains(t, err, "amuont")

	run, err := NewDryRun(set, `{"rule":"pay","on":"Pay","record":[{"__eventType":"Paid","amount":{"$":"event.amount"},"note":{"$":"event.note"}}]}`, 5)
	require.NoError(t, err)
	// The last event is older than its type, which does not count against the rule.
	for i, data := range []string{`{"amount":"2"}`, `{"amount":"0.50"}`, `{"amount":"3","old":true}`} {
		require.NoError(t, run.Observe(DryRunEvent{Position: orisun.Position{CommitPosition: int64(i + 1), PreparePosition: int64(i)},
			EventType: "Pay", Data: data, DateCreated: "2026-12-31T00:00:00Z", Values: make([]DryRunValue, len(run.Keys()))}))
	}
	require.Equal(t, 3, run.Result().Evaluated)
	require.Equal(t, 1, run.Result().Rejected)
	require.Contains(t, run.Result().Violations[0].Reason, `cannot record Paid: field "amount": must be at least 1`)
}

// An amount equals a number however it is written, so an option with other
// decimal places can match.
func TestOptionsComparedWithANumber(t *testing.T) {
	amounts, err := ParseChange(orisun.TypeDefinedEventType, `{"type":"Pay","fields":{"amount":{"one_of":["0.00","1.50"]}}}`)
	require.NoError(t, err)
	check := func(constant string) error {
		rule, err := ParseChange(DefinedEventType, `{"rule":"r","on":"Pay","require":[{"c":{"$equal":[{"$":"event.amount"},`+constant+`]}}]}`)
		require.NoError(t, err)
		return (*Set)(nil).With(amounts, rule).check()
	}
	require.NoError(t, check(`0`))
	require.NoError(t, check(`"1.50"`))
	require.ErrorContains(t, check(`1`), `"event.amount" is never "1"`)
	require.ErrorContains(t, check(`"0"`), `"event.amount" is never "0"`)
}

// A number in a rule is written like a calculated one.
func TestNumbersInRulesAreWrittenAsTypesAsk(t *testing.T) {
	set, err := typed(t, []string{`{"type":"Paid","fields":{"fee":{"is":"decimal"},"count":{"is":"whole"}}}`},
		`{"rule":"r","on":"Pay","record":[{"__eventType":"Paid","fee":0,"count":1}]}`)
	require.NoError(t, err)
	facts, err := set.Answer([]Request{{EventType: "Pay", Data: `{}`}}, now, history{}.find)
	require.NoError(t, err)
	require.JSONEq(t, `{"fee":"0","count":1}`, facts[0][0].Data)
}
