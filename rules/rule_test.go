package rules

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/OrisunLabs/Orisun/internal/statuscode"
	"github.com/OrisunLabs/Orisun/orisun"
	"github.com/goccy/go-json"
	"github.com/stretchr/testify/require"
)

const usernameRule = `{
  "rule": "username-registered-once",
  "on": "UserRegistered",
  "find": {"username": [{"__eventType": ["UserRegistered", "UserDeregistered"], "username": {"$": "event.username"}}]},
  "require": {"username is free": {"$not": {"$equal": [{"$": "username.__eventType"}, "UserRegistered"]}}}
}`

type event struct{ eventType, data string }

// history is a reference model of latest-event lookup.
type history []event

func (h history) find(criteria []orisun.ReadCriterion) (*FoundEvent, error) {
	if len(criteria) == 0 {
		return nil, errors.New("empty criteria would match every event")
	}
	for i := len(h) - 1; i >= 0; i-- {
		decoder := json.NewDecoder(strings.NewReader(h[i].data))
		decoder.UseNumber()
		var fields map[string]any
		if err := decoder.Decode(&fields); err != nil {
			return nil, err
		}
		fields["__eventType"] = h[i].eventType
		for _, criterion := range criteria {
			matches := true
			for _, tag := range criterion.Tags {
				value, ok := fields[tag.Key]
				matches = matches && ok && orisun.MatchTagValue(value, tag.Value, tag.Operator)
			}
			if matches {
				return &FoundEvent{orisun.Position{CommitPosition: int64(i + 1), PreparePosition: int64(i)}, h[i].eventType, h[i].data, "2026-01-02T03:04:05Z"}, nil
			}
		}
	}
	return nil, nil
}

func setOf(t *testing.T, definitions ...string) *Set {
	t.Helper()
	var set *Set
	for _, definition := range definitions {
		change, err := ParseChange(DefinedEventType, definition)
		require.NoError(t, err, definition)
		set = set.With(change)
	}
	return set
}

func requireViolation(t *testing.T, err error, contains string) {
	t.Helper()
	require.Equal(t, statuscode.FailedPrecondition, statuscode.CodeOf(err), "%v", err)
	require.ErrorContains(t, err, contains)
}

const now = "2026-12-31T00:00:00Z"

// log saves events under rules, as a storage backend does.
type log struct {
	*testing.T
	rules  *Set
	events history
}

func (l *log) save(events ...event) error {
	requests := make([]Request, len(events))
	for i, e := range events {
		requests[i] = Request{EventType: e.eventType, Data: e.data}
	}
	if err := l.rules.Check(requests, now, l.events.find); err != nil {
		return err
	}
	l.events = append(l.events, events...)
	return nil
}

func (l *log) accept(eventType, data string) {
	l.Helper()
	require.NoError(l, l.save(event{eventType, data}))
}

func (l *log) refuse(eventType, data, reason string) {
	l.Helper()
	before := len(l.events)
	requireViolation(l.T, l.save(event{eventType, data}), reason)
	require.Len(l, l.events, before)
}

func TestUsernameRule(t *testing.T) {
	l := &log{T: t, rules: setOf(t, usernameRule)}
	const ada, bob = `{"username":"ada"}`, `{"username":"bob"}`
	l.accept("UserRegistered", ada)
	l.refuse("UserRegistered", ada, `"username is free" does not hold; the latest "username" event is at position (1, 0)`)
	l.accept("UserRegistered", bob)
	l.accept("UserDeregistered", ada)
	l.accept("UserRegistered", ada)
	l.refuse("UserRegistered", ada, "username-registered-once")
	l.refuse("UserRegistered", `{}`, `"event.username" is missing`)

	err := l.save(event{"UserRegistered", ada})
	coded := new(statuscode.Error)
	require.ErrorAs(t, err, &coded)
	require.Equal(t, statuscode.ReasonRuleViolation, coded.Reason())
	require.Equal(t, map[string]string{"rule": "username-registered-once", "event_type": "UserRegistered", "requirement": "username is free"}, coded.Metadata())
}

const findCourse = `"course":[{"__eventType":["CourseOpened","Enrolled","Unenrolled"],"course":{"$":"event.course"}}]`
const findStudent = `"student":[{"__eventType":["Enrolled","Unenrolled"],"course":{"$":"event.course"},"student":{"$":"event.student"}}]`

func TestEnrollment(t *testing.T) {
	// The caller states the running total, and the rules check it.
	counted := func(operator string) string {
		return `"total is right":{"$equal":[{"$":"event.taken"},{"` + operator + `":[{"$":"course.taken"},1]}]},"capacity stays":{"$equal":[{"$":"event.capacity"},{"$":"course.capacity"}]}`
	}
	l := &log{T: t, rules: setOf(t,
		`{"rule":"enroll","on":"Enrolled","find":{`+findCourse+`,`+findStudent+`},
		  "require":{"not enrolled yet":{"$not":{"$equal":[{"$":"student.__eventType"},"Enrolled"]}},"a seat is free":{"$less_than":[{"$":"course.taken"},{"$":"course.capacity"}]},`+counted("$add")+`}}`,
		`{"rule":"unenroll","on":"Unenrolled","find":{`+findCourse+`,`+findStudent+`},
		  "require":{"enrolled":{"$equal":[{"$":"student.__eventType"},"Enrolled"]},`+counted("$subtract")+`}}`,
	)}
	state := func(student string, taken int) string {
		return fmt.Sprintf(` { "course":"go", "student":%q, "capacity":2, "taken":%d } `, student, taken)
	}
	l.refuse("Enrolled", state("a", 1), `"a seat is free" cannot be checked: no earlier event matches "course"`)
	l.accept("CourseOpened", `{"course":"go","capacity":2,"taken":0}`)
	l.refuse("Enrolled", state("a", 2), "total is right")
	l.refuse("Enrolled", `{"course":"go","student":"a","capacity":3,"taken":1}`, "capacity stays")
	l.accept("Enrolled", state("a", 1))
	l.refuse("Enrolled", state("a", 2), "not enrolled yet")
	l.accept("Enrolled", state("b", 2))
	l.refuse("Enrolled", state("c", 3), "a seat is free")
	l.refuse("Unenrolled", state("c", 1), `"enrolled"`)
	l.accept("Unenrolled", state("a", 1))

	// Events of one save see those before them, and stand or fall together.
	require.NoError(t, l.save(event{"Unenrolled", state("b", 0)}, event{"Enrolled", state("b", 1)}))
	before := len(l.events)
	requireViolation(t, l.save(event{"Enrolled", state("c", 2)}, event{"Unenrolled", state("b", 1)}, event{"Enrolled", state("c", 2)}),
		`"not enrolled yet" does not hold; the latest "course" event is earlier in this save; the latest "student" event is earlier in this save`)
	require.Len(t, l.events, before)
}

func TestWhen(t *testing.T) {
	l := &log{T: t, rules: setOf(t, `{"rule":"r","on":"Pay","when":{"$equal":[{"$":"event.kind"},"late"]},
		"require":{"has fee":{"$less_than":[0,{"$":"event.fee"}]}}}`)}
	l.accept("Pay", `{"kind":"early"}`)
	l.accept("Pay", `{}`)
	l.accept("Pay", `{"kind":"late","fee":3}`)
	l.refuse("Pay", `{"kind":"late","fee":0}`, "has fee")
	l.refuse("Pay", `{"kind":"late"}`, `"event.fee" is missing`)
	l.refuse("Pay", `{"kind":{}}`, "cannot decide when it applies")
}

func TestChainedLookups(t *testing.T) {
	// Written in an order that evaluation must not follow.
	definition := `{"rule":"r","on":"E","find":{
		"region":[{"__eventType":"Region","region":{"$":"shop.region"}}],
		"shop":[{"__eventType":"Shop","shop":{"$":"order.shop"}},{"__eventType":"Shop","shop":{"$":"event.fallback"}}],
		"order":[{"__eventType":"Order","order":{"$":"event.order"}}]},
		"require":{"tax":{"$equal":[{"$add":[{"$":"region.tax"},0]},{"$":"event.tax"}]},"at":{"$equal":[{"$":"region.__dateCreated"},"2026-01-02T03:04:05Z"]},
		"now":{"$equal":[{"$":"event.__dateCreated"},"` + now + `"]},"type":{"$equal":[{"$":"region.__eventType"},"Region"]}}}`
	l := &log{T: t, rules: setOf(t, definition), events: history{
		{"Region", `{"region":"r1","tax":5}`}, {"Region", `{"region":"r2","tax":7}`},
		{"Shop", `{"shop":"s1","region":"r1"}`}, {"Shop", `{"shop":"s2","region":"r2"}`}, {"Shop", `{"shop":"s3"}`},
		{"Order", `{"order":"o","shop":"s1"}`},
	}}
	l.accept("E", `{"order":"o","fallback":"none","tax":5}`)
	l.refuse("E", `{"order":"o","fallback":"none","tax":7}`, `"tax" does not hold`)
	// A criterion that depends on a missing event matches nothing. The others remain.
	l.accept("E", `{"order":"gone","fallback":"s2","tax":7}`)
	l.refuse("E", `{"order":"gone","fallback":"s3"}`, `no earlier event matches "region"`)
	l.refuse("E", `{"order":"gone"}`, `"event.fallback" is missing`)
}

func TestEach(t *testing.T) {
	l := &log{T: t, rules: setOf(t,
		`{"rule":"item","on":"E","each":{"x":{"in":"event.items"}},"require":{"positive":{"$less_than":[0,{"$":"x.n"}]},"total":{"$equal":[{"$sum":"event.items.n"},{"$":"event.total"}]}}}`,
		`{"rule":"group","on":"E","each":{"g":{"in":"event.items","by":"a.b"}},"find":{"limit":[{"__eventType":"Limit","key":{"$":"g.a.b"}}]},"require":{"in limit":{"$at_most":[{"$sum":"g.n"},{"$":"limit.n"}]}}}`,
	), events: history{{"Limit", `{"key":"p","n":5}`}, {"Limit", `{"key":"q","n":2}`}}}
	l.accept("E", `{"total":7,"items":[ {"a.b":"p","n":1}, {"a.b":"q","n":2},{"a.b":"\u0070","n":4}]}`)
	l.refuse("E", `{"total":8,"items":[ {"a.b":"p","n":2}, {"a.b":"q","n":2},{"a.b":"\u0070","n":4}]}`, `"in limit" does not hold`)
	l.refuse("E", `{"total":8,"items":[ {"a.b":"p","n":5}, {"a.b":"q","n":2}]}`, `"total" does not hold`)
	l.refuse("E", `{"total":1,"items":[{"a.b":"r","n":1}]}`, `no earlier event matches "limit"`)
	l.accept("E", `{"items":[]}`)
	for data, reason := range map[string]string{
		`{}`:            `field "items" must be a list of objects`,
		`{"items":{}}`:  `must be a list of objects`,
		`{"items":[1]}`: `must be a list of objects`,
		`{"items":[{"a.b":"p","n":1}],"items":[]}`:         `field "items" is repeated`,
		`{"items":[{"a.b":"p","n":0}]}`:                    `"positive" does not hold`,
		`{"items":[{"n":1}]}`:                              `"items" item 1: field "a.b" is missing`,
		`{"items":[{"a.b":"p","n":1},{"a.b":"p"}]}`:        `item 2: field "n" is missing`,
		`{"items":[{"a.b":"1","n":1},{"a.b":1,"n":1}]}`:    `text in some items and not in others`,
		`{"items":[{"a.b":{},"n":1}]}`:                     `must be a string, boolean, or integer`,
		`{"items":[{"a.b":"p","a.b":"q","n":1}]}`:          `field "a.b" is repeated`,
		`{"items":[{"a.b":"p","n":1.5}]}`:                  `plain 64-bit integer`,
		`{"items":[{"a.b":"p","n":"01"}]}`:                 `whole number`,
		`{"items":[{"a.b":"p","n":1},{"a.b":null,"n":1}]}`: `field "a.b" is missing`,
	} {
		l.refuse("E", data, reason)
	}
}

func TestExpressions(t *testing.T) {
	const missing, repeated, whole = "is missing", "is repeated", "whole number"
	big := "1" + strings.Repeat("0", 60)
	found := `{"n":5,"text":"5","t":true,"null":null,"o":{"a":1},"f":1.50,"d":1,"d":2,"max":9223372036854775807,"min":-9223372036854775808,"a.b":7,"word":"x","zero":"007","minus":"-0","plus":"+5","big":"` + big + `","cents":"-250","long":"` + strings.Repeat("9", 1000) + `","longer":"` + strings.Repeat("9", 1001) + `"}`
	h := history{{"L", found}}
	l := func(field string) string { return `{"$":"l.` + field + `"}` }
	e := func(field string) string { return `{"$":"event.` + field + `"}` }
	for expression, want := range map[string]string{ // "" holds, "no" does not, else an error
		`{"$equal":[` + l("n") + `,5]}`:                                      "",
		`{"$equal":[` + l("n") + `,"5"]}`:                                    "", // as in queries
		`{"$equal":[` + l("t") + `,true]}`:                                   "",
		`{"$equal":[` + l("t") + `,"true"]}`:                                 "",
		`{"$equal":["\u0061","a"]}`:                                          "",
		`{"$equal":["a","A"]}`:                                               "no",
		`{"$equal":[` + l("a.b") + `,7]}`:                                    "",
		`{"$equal":[` + l("__eventType") + `,"L"]}`:                          "",
		`{"$equal":[` + e("__eventType") + `,"E"]}`:                          "",
		`{"$equal":[` + l("gone") + `,` + l("gone") + `]}`:                   "no", // missing equals nothing
		`{"$equal":[` + l("null") + `,` + l("null") + `]}`:                   "no",
		`{"$not":{"$equal":[` + l("gone") + `,1]}}`:                          "",
		`{"$equal":[` + l("o") + `,1]}`:                                      "must be a string, boolean, or integer",
		`{"$equal":[` + l("f") + `,1]}`:                                      "plain 64-bit integer",
		`{"$equal":[` + l("d") + `,1]}`:                                      repeated,
		`{"$less_than":[` + l("n") + `,6]}`:                                  "",
		`{"$less_than":[` + l("n") + `,5]}`:                                  "no",
		`{"$at_most":[` + l("n") + `,5]}`:                                    "",
		`{"$at_most":[` + l("n") + `,4]}`:                                    "no",
		`{"$at_most":[-10,` + e("small") + `]}`:                              "",
		`{"$less_than":[` + l("text") + `,6]}`:                               "",
		`{"$less_than":["9","10"]}`:                                          "", // numbers, not spellings
		`{"$less_than":[` + l("cents") + `,-249]}`:                           "",
		`{"$less_than":[` + l("max") + `,` + l("big") + `]}`:                 "",
		`{"$equal":[{"$subtract":[` + l("big") + `,` + l("big") + `]},0]}`:   "",
		`{"$equal":[{"$min":[` + l("big") + `,` + l("n") + `]},5]}`:          "",
		`{"$equal":[{"$min":[` + l("cents") + `,` + l("n") + `]},-250]}`:     "",
		`{"$less_than":[` + l("t") + `,6]}`:                                  whole,
		`{"$less_than":[` + l("word") + `,6]}`:                               whole,
		`{"$less_than":[` + l("zero") + `,6]}`:                               whole,
		`{"$less_than":[` + l("minus") + `,6]}`:                              whole,
		`{"$less_than":[` + l("plus") + `,6]}`:                               whole,
		`{"$less_than":[` + l("longer") + `,6]}`:                             "more than 1000 digits",
		`{"$equal":[{"$add":[` + l("long") + `,1]},6]}`:                      "more than 1000 digits",
		`{"$less_than":[` + l("f") + `,6]}`:                                  "plain 64-bit integer",
		`{"$less_than":[` + l("gone") + `,6]}`:                               missing,
		`{"$not":{"$less_than":[` + e("gone") + `,6]}}`:                      missing,
		`{"$less_than":[{"$":"none.n"},6]}`:                                  `no earlier event matches "none"`,
		`{"$equal":[{"$add":[` + l("n") + `,-6]},-1]}`:                       "",
		`{"$equal":[{"$subtract":[1,` + l("n") + `]},-4]}`:                   "",
		`{"$equal":[{"$add":[` + l("max") + `,0]},` + l("max") + `]}`:        "",
		`{"$equal":[{"$subtract":[` + l("min") + `,0]},` + l("min") + `]}`:   "",
		`{"$equal":[{"$add":[` + l("max") + `,1]},0]}`:                       "does not fit",
		`{"$equal":[{"$add":[` + l("max") + `,"1"]},"9223372036854775808"]}`: "",
		`{"$equal":[{"$subtract":[` + l("min") + `,1]},0]}`:                  "does not fit",
		`{"$equal":[{"$subtract":[-1,` + l("min") + `]},` + l("max") + `]}`:  "",
		`{"$any":[{"$equal":[1,2]},{"$equal":[1,1]}]}`:                       "",
		`{"$any":[{"$equal":[1,2]},{"$equal":[1,3]}]}`:                       "no",
	} {
		definition := `{"rule":"r","on":"E","find":{"l":[{"__eventType":"L"}],"none":[{"__eventType":"None"}]},"require":{"it":` + expression + `,
			"rest":{"$any":[{"$equal":[1,1]},{"$equal":[{"$":"l.x"},{"$":"none.x"}]}]}}}`
		err := setOf(t, definition).Check([]Request{{EventType: "E", Data: `{"small":-10}`}}, now, h.find)
		switch want {
		case "":
			require.NoError(t, err, expression)
		case "no":
			requireViolation(t, err, `"it" does not hold`)
		default:
			requireViolation(t, err, want)
			require.ErrorContains(t, err, "cannot be checked", expression)
		}
	}
}

func TestLookupErrorIsNotAViolation(t *testing.T) {
	failure := errors.New("disk failed")
	err := setOf(t, usernameRule).Check([]Request{{EventType: "UserRegistered", Data: `{"username":"ada"}`}}, now, func([]orisun.ReadCriterion) (*FoundEvent, error) {
		return nil, failure
	})
	require.ErrorIs(t, err, failure)
}

func TestLookupValues(t *testing.T) {
	set := setOf(t, usernameRule)
	for value, want := range map[string]string{
		`"ada"`: "ada", `"\u0061da"`: "ada", `""`: "", `"a \"b\", {c}: d"`: `a "b", {c}: d`,
		`true`: "true", `false`: "false", `0`: "0", `-12`: "-12", `9223372036854775807`: "9223372036854775807",
	} {
		data := `{"before":[{"username":"nested"}], "username" : ` + value + ` , "after":1}`
		err := set.Check([]Request{{EventType: "UserRegistered", Data: data}}, now, func(criteria []orisun.ReadCriterion) (*FoundEvent, error) {
			require.Equal(t, orisun.ReadTag{Key: "username", Value: want}, criteria[0].Tags[1], value)
			return nil, nil
		})
		require.NoError(t, err, value)
	}
	for _, data := range []string{
		`{}`, `{"nested":{"username":"ada"}}`,
		`{"username":null}`, `{"username":{}}`, `{"username":[1]}`,
		`{"username":1.0}`, `{"username":1e2}`, `{"username":-0}`, `{"username":9223372036854775808}`,
		`{"username":"a\u0000"}`, `{"username":"\ud800"}`, "{\"username\":\"\xff\"}",
		`{"username":"ada","username":"bob"}`, `{"username":"ada","usern\u0061me":"bob"}`,
	} {
		err := set.Check([]Request{{EventType: "UserRegistered", Data: data}}, now, history{}.find)
		requireViolation(t, err, "username-registered-once")
	}
}

// Events of the same save are compared in Go, and stored ones by a database.
// Where those could differ, the rule must refuse rather than guess.
func TestLookupsWithinOneSave(t *testing.T) {
	for _, tc := range []struct{ first, second, reason string }{
		{`{"x":1}`, `{"x":1}`, "does not hold"},
		{`{"x":1}`, `{"x":"1"}`, "does not hold"},
		{`{"x":"\u0061"}`, `{"x":"a"}`, "does not hold"},
		{`{"x":true}`, `{"x":"true"}`, "does not hold"},
		{`{"x":1}`, `{"x":2}`, ""},
		{`{"x":null}`, `{"x":"null"}`, ""},
		{`{}`, `{"x":""}`, ""},
		{`{"x":1.0}`, `{"x":"a"}`, ""},
		{`{"x":{"a":1}}`, `{"x":"a"}`, ""},
		{`{"x":1.0}`, `{"x":1}`, "to be compared"},
		{`{"x":{"a":1}}`, `{"x":"{\"a\":1}"}`, "to be compared"},
		{`{"x":1,"x":2}`, `{"x":1}`, "is repeated"},
	} {
		l := &log{T: t, rules: setOf(t, `{"rule":"r","on":"B","find":{"a":[{"__eventType":"A","x":{"$":"event.x"}}]},"require":{"new":{"$not":{"$equal":[{"$":"a.__eventType"},"A"]}}}}`)}
		err := l.save(event{"A", tc.first}, event{"B", tc.second})
		if tc.reason == "" {
			require.NoError(t, err, "%v", tc)
		} else {
			requireViolation(t, err, tc.reason)
		}
	}
}

func TestParseRejectsUnreadableRules(t *testing.T) {
	const names = `"rule":"r","on":"E"`
	const find = `"find":{"l":[{"a":"1"}]}`
	const holds = `"require":{"c":{"$equal":[{"$":"l.b"},"2"]}}`
	requires := func(expression string) string { return `{` + names + `,"require":{"c":` + expression + `}}` }
	finds := func(lookups string) string { return `{` + names + `,"find":` + lookups + `,` + holds + `}` }
	each := func(each, value string) string {
		return `{` + names + `,"each":` + each + `,"require":{"c":{"$equal":[` + value + `,1]}}}`
	}
	const items, groups = `{"x":{"in":"event.l"}}`, `{"x":{"in":"event.l","by":"k"}}`
	for _, definition := range []string{
		`{` + names + `,` + find + `,` + holds + `}`,
		`{` + holds + `,` + find + `,` + names + `}`,
		requires(`{"$less_than":[0,{"$":"event.amount"}]}`),
		requires(`{"$at_most":["1",2]}`),
		each(items, `{"$":"x.a.b"}`), each(groups, `{"$":"x.k"}`), each(groups, `{"$sum":"x.a.b"}`), each(groups, `{"$sum":"event.l.a.b"}`),
	} {
		_, err := Parse(definition)
		require.NoError(t, err, definition)
	}
	for name, definition := range map[string]string{
		"not JSON":              `{`,
		"not an object":         `[]`,
		"no name":               `{"on":"E",` + find + `,` + holds + `}`,
		"empty name":            `{"rule":"","on":"E",` + find + `,` + holds + `}`,
		"name not text":         `{"rule":1,"on":"E",` + find + `,` + holds + `}`,
		"no trigger":            `{"rule":"r",` + find + `,` + holds + `}`,
		"no effect":             `{` + names + `}`,
		"only a lookup":         `{` + names + `,` + find + `}`,
		"no conditions":         `{` + names + `,"when":{"$equal":[1,1]}}`,
		"unknown id":            `{` + names + `,"id":"key",` + find + `,` + holds + `}`,
		"unknown record":        `{` + names + `,"record":[{"__eventType":"F"}],` + find + `,` + holds + `}`,
		"unknown field":         `{` + names + `,` + find + `,` + holds + `,"unless":1}`,
		"wrong case":            `{"Rule":"r","on":"E",` + find + `,` + holds + `}`,
		"repeated field":        `{` + names + `,"on":"F",` + find + `,` + holds + `}`,
		"when is a value":       `{` + names + `,"when":true,"require":{"c":{"$equal":[1,1]}}}`,
		"when unknown name":     `{` + names + `,"when":{"$equal":[{"$":"l.a"},1]},"require":{"c":{"$equal":[1,1]}}}`,
		"empty find":            finds(`{}`),
		"find not an object":    finds(`[{"a":"1"}]`),
		"empty lookup":          finds(`{"l":[]}`),
		"dotted lookup name":    finds(`{"l":[{"a":"1"}],"l.b":[{"a":"1"}]}`),
		"lookup named event":    finds(`{"l":[{"a":"1"}],"event":[{"a":"1"}]}`),
		"unused lookup":         finds(`{"l":[{"a":"1"}],"m":[{"a":"1"}]}`),
		"unknown lookup":        `{` + names + `,` + holds + `}`,
		"lookup of itself":      finds(`{"l":[{"a":{"$":"l.a"}}]}`),
		"lookups in a circle":   finds(`{"l":[{"a":{"$":"m.a"}}],"m":[{"a":{"$":"l.a"}}]}`),
		"lookup by unknown":     finds(`{"l":[{"a":{"$":"m.a"}}]}`),
		"empty criterion":       finds(`{"l":[{}]}`),
		"criterion not object":  finds(`{"l":["a"]}`),
		"repeated key":          finds(`{"l":[{"a":"1","a":"2"}]}`),
		"null in criterion":     finds(`{"l":[{"a":null}]}`),
		"inexact number":        finds(`{"l":[{"a":1.5}]}`),
		"operator in criterion": finds(`{"l":[{"a":[{"operator":"gt","value":"1"}]}]}`),
		"sum in criterion":      finds(`{"l":[{"a":{"$sum":"event.l.a"}}]}`),
		"empty reference":       finds(`{"l":[{"a":{}}]}`),
		"reserved reference":    finds(`{"l":[{"a":{"$":"event.__writeId"}}]}`),
		"reference not a field": finds(`{"l":[{"a":{"$":1}}]}`),
		"no event types":        finds(`{"l":[{"__eventType":[]}]}`),
		"repeated event type":   finds(`{"l":[{"__eventType":["A","A"]}]}`),
		"event type reference":  finds(`{"l":[{"__eventType":["A",{"$":"event.t"}]}]}`),
		"list of values":        finds(`{"l":[{"a":["1","2"]}]}`),
		"each nothing":          each(`{}`, `1`),
		"each two lists":        each(`{"x":{"in":"event.l"},"y":{"in":"event.l"}}`, `1`),
		"each named event":      each(`{"event":{"in":"event.l"}}`, `1`),
		"each without list":     each(`{"x":{"by":"k"}}`, `1`),
		"each nested list":      each(`{"x":{"in":"event.a.b"}}`, `1`),
		"each found list":       `{` + names + `,"each":{"x":{"in":"l.b"}},` + find + `,` + holds + `}`,
		"each unknown part":     each(`{"x":{"in":"event.l","where":1}}`, `1`),
		"each named as lookup":  `{` + names + `,"each":{"l":{"in":"event.l"}},` + find + `,` + holds + `}`,
		"item type":             each(items, `{"$":"x.__eventType"}`),
		"sum of one item":       each(items, `{"$sum":"x.a"}`),
		"field of a group":      each(groups, `{"$":"x.a"}`),
		"sum without field":     each(groups, `{"$sum":"event.l"}`),
		"sum of a lookup":       `{` + names + `,` + find + `,"require":{"c":{"$equal":[{"$sum":"l.b.c"},"2"]}}}`,
		"require nothing":       `{` + names + `,"require":{}}`,
		"require a list":        `{` + names + `,"require":[{"$equal":[1,1]}]}`,
		"require without name":  `{` + names + `,"require":{"":{"$equal":[1,1]}}}`,
		"require name twice":    `{` + names + `,"require":{"c":{"$equal":[1,1]},"c":{"$equal":[1,1]}}}`,
		"require value":         requires(`{"$":"event.a"}`),
		"require constant":      requires(`true`),
		"no operator":           requires(`{}`),
		"two operators":         requires(`{"$equal":[1,1],"$at_most":[1,1]}`),
		"unknown operator":      requires(`{"$greater":[1,1]}`),
		"earlier reference":     requires(`{"$equal":[{"$event":"a"},1]}`),
		"one operand":           requires(`{"$equal":[1]}`),
		"three operands":        requires(`{"$equal":[1,1,1]}`),
		"operands not an array": requires(`{"$equal":1}`),
		"equal conditions":      requires(`{"$equal":[{"$equal":[1,1]},true]}`),
		"order words":           requires(`{"$at_most":["a",2]}`),
		"order true":            requires(`{"$at_most":[true,2]}`),
		"add condition":         requires(`{"$equal":[{"$add":[{"$equal":[1,1]},1]},1]}`),
		"decimal constant":      requires(`{"$less_than":[1.5,2]}`),
		"not a value":           requires(`{"$not":{"$":"event.a"}}`),
		"not an array":          requires(`{"$not":[{"$equal":[1,1]}]}`),
		"any of nothing":        requires(`{"$any":[]}`),
		"any value":             requires(`{"$any":[1]}`),
		"reference no field":    requires(`{"$equal":[{"$":"event"},1]}`),
		"reference empty field": requires(`{"$equal":[{"$":"event."},1]}`),
		"found reserved":        `{` + names + `,` + find + `,"require":{"c":{"$equal":[{"$":"l.__writeId"},1]}}}`,
		"nested too deep":       requires(strings.Repeat(`{"$not":`, 20) + `{"$equal":[1,1]}` + strings.Repeat(`}`, 20)),
	} {
		_, err := Parse(definition)
		require.Error(t, err, name)
	}
}

func TestEventTypeLists(t *testing.T) {
	parse := func(criteria string) *Rule {
		rule, err := Parse(`{"rule":"r","on":"E","find":{"l":[` + criteria + `]},"require":{"c":{"$equal":[{"$":"l.x"},1]}}}`)
		require.NoError(t, err)
		return rule
	}
	require.Equal(t,
		parse(`{"__eventType":"A","x":{"$":"event.x"}},{"__eventType":"B","x":{"$":"event.x"}},{"y":1}`),
		parse(`{"x":{"$":"event.x"},"__eventType":["A","B"]},{"y":1}`))
	require.Equal(t, parse(`{"__eventType":"A"}`), parse(`{"__eventType":["A"]}`))
}

// observe feeds events to a dry run, whose keys must all be __eventType.
func observe(t *testing.T, run *DryRun, events history) DryRunResult {
	t.Helper()
	for i, e := range events {
		values := make([]DryRunValue, len(run.Keys()))
		for j, key := range run.Keys() {
			require.Equal(t, eventTypeKey, key)
			values[j] = DryRunValue{Text: e.eventType, Found: true}
		}
		require.NoError(t, run.Observe(DryRunEvent{Position: orisun.Position{PreparePosition: int64(i)}, EventType: e.eventType, Data: e.data, DateCreated: now, Values: values}))
	}
	return run.Result()
}

func TestDryRunNamesUnseenFields(t *testing.T) {
	run, err := NewDryRun(`{"rule":"r","on":"E","each":{"x":{"in":"event.items"}},"find":{"l":[{"__eventType":"L"}],"never":[{"__eventType":"Never"}]},
		"require":{"a":{"$not":{"$equal":[{"$":"l.typo"},{"$":"event.typo"}]}},"b":{"$not":{"$equal":[{"$":"never.x"},{"$":"x.typo"}]}},
		           "c":{"$not":{"$equal":[{"$":"event.a"},{"$":"l.__eventType"}]}},"d":{"$less_than":[{"$":"x.n"},{"$":"l.n"}]}}}`, 1)
	require.NoError(t, err)
	require.True(t, run.NeedsAllData())
	require.Empty(t, run.Result().UnseenFields, "an empty history says nothing")
	result := observe(t, run, history{{"L", `{"n":2}`}, {"E", `{"a":1,"items":[{"n":1}]}`}})
	require.Zero(t, result.Rejected)
	require.Equal(t, []string{"l.typo", "event.typo", "x.typo"}, result.UnseenFields)
}
