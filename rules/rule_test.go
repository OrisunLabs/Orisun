package rules

import (
	"errors"
	"fmt"
	"math/rand"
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
  "require": [{"username is free": {"$not": {"$equal": [{"$": "username.__eventType"}, "UserRegistered"]}}}]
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

// log saves requests under rules, as a storage backend does.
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
	facts, err := l.rules.Answer(requests, now, l.events.find)
	if err != nil {
		return err
	}
	for i, e := range events {
		l.events = append(l.events, e)
		for _, fact := range facts[i] {
			l.events = append(l.events, event{fact.EventType, fact.Data})
		}
	}
	return nil
}

// accept saves one request and compares the facts that follow it.
func (l *log) accept(eventType, data string, facts ...event) {
	l.Helper()
	before := len(l.events)
	require.NoError(l, l.save(event{eventType, data}))
	require.Equal(l, append(history{{eventType, data}}, facts...), l.events[before:])
}

func (l *log) refuse(eventType, data, reason string) {
	l.Helper()
	before := len(l.events)
	requireViolation(l.T, l.save(event{eventType, data}), reason)
	require.Len(l, l.events, before)
}

// The first condition as written is reported, whatever the names.
func TestConditionsAreJudgedInWrittenOrder(t *testing.T) {
	l := &log{T: t, rules: setOf(t, `{"rule":"r","on":"E","require":[{"z comes first":{"$equal":[{"$":"event.z"},1]}},{"a comes second":{"$equal":[{"$":"event.a"},1]}}]}`)}
	l.refuse("E", `{"z":0,"a":0}`, `"z comes first" does not hold`)
	l.refuse("E", `{"z":1,"a":0}`, `"a comes second" does not hold`)
	l.accept("E", `{"z":1,"a":1}`)
}

func TestAnEventThatNeedsARule(t *testing.T) {
	ask := func(set *Set, eventType, data string) error {
		_, err := set.Answer([]Request{{EventType: eventType, Data: data, NeedsRule: true}}, now, history{}.find)
		return err
	}
	missing := func(err error) {
		t.Helper()
		require.Equal(t, statuscode.FailedPrecondition, statuscode.CodeOf(err))
		var refusal interface{ Reason() string }
		require.ErrorAs(t, err, &refusal)
		require.Equal(t, statuscode.ReasonRuleMissing, refusal.Reason())
	}
	missing(ask(nil, "E", `{}`))
	set := setOf(t,
		`{"rule":"big","on":"E","when":{"$less_than":[10,{"$":"event.n"}]},"record":[{"__eventType":"Big"}]}`,
		`{"rule":"checked","on":"C","require":[{"c":{"$equal":[{"$":"event.n"},1]}}]}`,
		`{"rule":"once","on":"I","id":"key"}`,
		`{"rule":"lines","on":"L","each":{"line":{"in":"event.lines"}},"record":[{"__eventType":"Line"}]}`)
	missing(ask(set, "Other", `{}`))
	missing(ask(set, "E", `{"n":1}`)) // its only rule leaves it out
	require.NoError(t, ask(set, "E", `{"n":11}`))
	require.NoError(t, ask(set, "C", `{"n":1}`)) // judging is enough
	requireViolation(t, ask(set, "C", `{"n":2}`), `"c" does not hold`)
	require.NoError(t, ask(set, "I", `{"key":"a"}`))
	missing(ask(set, "L", `{"lines":[]}`))
	require.NoError(t, ask(set, "L", `{"lines":[{}]}`))
	_, err := set.Answer([]Request{{EventType: "E", Data: `{"n":1}`}}, now, history{}.find)
	require.NoError(t, err)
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
	l := &log{T: t, rules: setOf(t,
		`{"rule":"enroll","on":"Enroll","find":{`+findCourse+`,`+findStudent+`},
		  "require":[{"not enrolled yet":{"$not":{"$equal":[{"$":"student.__eventType"},"Enrolled"]}}},{"a seat is free":{"$less_than":[{"$":"course.taken"},{"$":"course.capacity"}]}}],
		  "record":[{"__eventType":"Enrolled","course":{"$":"event.course"},"student":{"$":"event.student"},"capacity":{"$":"course.capacity"},"taken":{"$add":[{"$":"course.taken"},1]}}]}`,
		`{"rule":"unenroll","on":"Unenroll","find":{`+findCourse+`,`+findStudent+`},
		  "require":[{"enrolled":{"$equal":[{"$":"student.__eventType"},"Enrolled"]}}],
		  "record":[{"__eventType":"Unenrolled","course":{"$":"event.course"},"student":{"$":"event.student"},"capacity":{"$":"course.capacity"},"taken":{"$subtract":[{"$":"course.taken"},1]}}]}`,
	)}
	l.refuse("Enroll", `{"course":"go","student":"a"}`, `"a seat is free" cannot be checked: no earlier event matches "course"`)
	l.accept("CourseOpened", `{"course":"go","capacity":2,"taken":0}`)
	l.accept("Enroll", ` { "course":"go", "student":"a" } `, event{"Enrolled", `{"capacity":2,"course":"go","student":"a","taken":1}`})
	l.refuse("Enroll", `{"course":"go","student":"a"}`, "not enrolled yet")
	l.accept("Enroll", `{"course":"go","student":"b"}`, event{"Enrolled", `{"capacity":2,"course":"go","student":"b","taken":2}`})
	l.refuse("Enroll", `{"course":"go","student":"c"}`, "a seat is free")
	l.refuse("Unenroll", `{"course":"go","student":"c"}`, `"enrolled"`)
	l.accept("Unenroll", `{"course":"go","student":"a"}`, event{"Unenrolled", `{"capacity":2,"course":"go","student":"a","taken":1}`})

	// Requests of one save see each other's facts, and stand or fall together.
	require.NoError(t, l.save(event{"Unenroll", `{"course":"go","student":"b"}`}, event{"Enroll", `{"course":"go","student":"b"}`}))
	require.Contains(t, l.events[len(l.events)-1].data, `"taken":1`)
	requireViolation(t, l.save(event{"Enroll", `{"course":"go","student":"c"}`}, event{"Enroll", `{"course":"go","student":"c"}`}),
		`"not enrolled yet" does not hold; the latest "course" event is earlier in this save; the latest "student" event is earlier in this save`)
	l.refuse("Enrolled", `{"course":"go","student":"z","capacity":9,"taken":0}`, `callers cannot save this type`)
}

func TestWhen(t *testing.T) {
	l := &log{T: t, rules: setOf(t, `{"rule":"r","on":"Pay","when":{"$equal":[{"$":"event.kind"},"late"]},
		"require":[{"has fee":{"$less_than":[0,{"$":"event.fee"}]}}],"record":[{"__eventType":"FeeCharged","fee":{"$":"event.fee"}}]}`)}
	l.accept("Pay", `{"kind":"early"}`)
	l.accept("Pay", `{}`)
	l.accept("Pay", `{"kind":"late","fee":3}`, event{"FeeCharged", `{"fee":3}`})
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
		"record":[{"__eventType":"F","tax":{"$":"region.tax"},"at":{"$":"region.__dateCreated"},"now":{"$":"event.__dateCreated"},"type":{"$":"region.__eventType"}}]}`
	l := &log{T: t, rules: setOf(t, definition), events: history{
		{"Region", `{"region":"r1","tax":5}`}, {"Region", `{"region":"r2","tax":7}`},
		{"Shop", `{"shop":"s1","region":"r1"}`}, {"Shop", `{"shop":"s2","region":"r2"}`}, {"Shop", `{"shop":"s3"}`},
		{"Order", `{"order":"o","shop":"s1"}`},
	}}
	fact := func(tax int) string {
		return fmt.Sprintf(`{"at":"2026-01-02T03:04:05Z","now":%q,"tax":%d,"type":"Region"}`, now, tax)
	}
	l.accept("E", `{"order":"o","fallback":"none"}`, event{"F", fact(5)})
	// A criterion that depends on a missing event matches nothing. The others remain.
	l.accept("E", `{"order":"gone","fallback":"s2"}`, event{"F", fact(7)})
	l.refuse("E", `{"order":"gone","fallback":"s3"}`, `no earlier event matches "region"`)
	l.refuse("E", `{"order":"gone"}`, `"event.fallback" is missing`)
}

func TestEach(t *testing.T) {
	l := &log{T: t, rules: setOf(t,
		`{"rule":"item","on":"E","each":{"x":{"in":"event.items"}},"require":[{"positive":{"$less_than":[0,{"$":"x.n"}]}}],"record":[{"__eventType":"Item","n":{"$":"x.n"},"sum":{"$sum":"event.items.n"}}]}`,
		`{"rule":"group","on":"E","each":{"g":{"in":"event.items","by":"a.b"}},"record":[{"__eventType":"Group","key":{"$":"g.a.b"},"sum":{"$sum":"g.n"}}]}`,
	)}
	l.accept("E", `{"items":[ {"a.b":"p","n":1}, {"a.b":"q","n":2},{"a.b":"\u0070","n":4}]}`,
		event{"Group", `{"key":"p","sum":5}`}, event{"Group", `{"key":"q","sum":2}`},
		event{"Item", `{"n":1,"sum":7}`}, event{"Item", `{"n":2,"sum":7}`}, event{"Item", `{"n":4,"sum":7}`})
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
		`{"items":[{"a.b":"p","n":"01"}]}`:                 `must be a number`,
		`{"items":[{"a.b":"p","n":1},{"a.b":null,"n":1}]}`: `field "a.b" is missing`,
	} {
		l.refuse("E", data, reason)
	}
}

func TestExpressions(t *testing.T) {
	const missing, repeated, order = "is missing", "is repeated", "must be a number"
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
		`{"$equal":[` + l("o.a") + `,1]}`:                                    "",
		`{"$equal":[` + l("o.b") + `,1]}`:                                    "no",
		`{"$equal":[` + l("n.a") + `,1]}`:                                    "no", // a number has no fields
		`{"$equal":[` + l("a.b") + `,7]}`:                                    "",   // the whole name is tried first
		`{"$equal":[{"$get":[{"$":"l"},"a.b"]},7]}`:                          "",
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
		`{"$less_than":[` + l("t") + `,6]}`:                                  order,
		`{"$less_than":[` + l("word") + `,6]}`:                               order,
		`{"$less_than":[` + l("zero") + `,6]}`:                               order,
		`{"$less_than":[` + l("minus") + `,6]}`:                              order,
		`{"$less_than":[` + l("plus") + `,6]}`:                               order,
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
		`{"$equal":[{"$add":[` + l("max") + `,1]},"9223372036854775808"]}`:   "",
		`{"$equal":[{"$add":[` + l("max") + `,"1"]},"9223372036854775808"]}`: "",
		`{"$equal":[{"$subtract":[` + l("min") + `,1]},0]}`:                  "no",
		`{"$equal":[{"$subtract":[-1,` + l("min") + `]},` + l("max") + `]}`:  "",
		`{"$any":[{"$equal":[1,2]},{"$equal":[1,1]}]}`:                       "",
		`{"$any":[{"$equal":[1,2]},{"$equal":[1,3]}]}`:                       "no",
	} {
		definition := `{"rule":"r","on":"E","find":{"l":[{"__eventType":"L"}],"none":[{"__eventType":"None"}]},"require":[{"it":` + expression + `},
			{"rest":{"$any":[{"$equal":[1,1]},{"$equal":[{"$":"l.x"},{"$":"none.x"}]}]}}]}`
		_, err := setOf(t, definition).Answer([]Request{{EventType: "E", Data: `{"small":-10}`}}, now, h.find)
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

// Text stays text, so an amount that arrives as text never becomes a number that
// some JSON readers would round.
func TestArithmeticKeepsTheKindOfNumber(t *testing.T) {
	l := &log{T: t, rules: setOf(t, `{"rule":"r","on":"E","record":[{"__eventType":"F","add":{"$add":[{"$":"event.a"},{"$":"event.b"}]},"min":{"$min":[{"$":"event.a"},{"$":"event.b"}]},"sum":{"$sum":"event.l.n"}}]}`)}
	l.accept("E", `{"a":1,"b":2,"l":[{"n":1},{"n":2}]}`, event{"F", `{"add":3,"min":1,"sum":3}`})
	l.accept("E", `{"a":1,"b":"2","l":[{"n":1},{"n":"2"}]}`, event{"F", `{"add":"3","min":"1","sum":"3"}`})
	l.accept("E", `{"a":"90071992547409930000","b":"1","l":[]}`, event{"F", `{"add":"90071992547409930001","min":"1","sum":0}`})
}

// Copying is not comparing, so any value keeps its exact form.
func TestRecordedValuesAreCopiedExactly(t *testing.T) {
	const definition = `{"rule":"r","on":"E","find":{"l":[{"__eventType":"L"}]},"record":[{"__eventType":"F","a\"b":{"$":"l.v"}}]}`
	for _, value := range []string{`1.50`, `1e2`, `{"x":[1,{"y":"}"}]}`, `[]`, `"\u0061\"}"`, `false`} {
		l := &log{T: t, rules: setOf(t, definition), events: history{{"L", `{"v":` + value + `}`}}}
		l.accept("E", `{}`, event{"F", `{"a\"b":` + value + `}`})
	}
	for _, value := range []string{`{"v":null}`, `{}`} {
		l := &log{T: t, rules: setOf(t, definition), events: history{{"L", value}}}
		l.refuse("E", `{}`, `cannot record F: field "a\"b": "l.v" is missing`)
	}
}

func TestFieldsCanSpellAnObject(t *testing.T) {
	set := setOf(t, `{"rule":"r","on":"E","record":[{"__eventType":"Read","read":{"$default":[{"$":"event.a"},"missing"]},
	  "names":{"$fold":{"in":{"$entries":{"$default":[{"$":"event.a"},{}]}},"as":"e","start":[],"next":{"$append":[{"$":"so_far"},{"$":"e.name"}]}}},
	  "x":{"$default":[{"$":"event.a.k.x"},"missing"]}}]}`,
		`{"rule":"g","on":"G","record":[{"__eventType":"Got","x":{"$get":[{"$get":[{"$":"event.a"},"k"]},"x"]}}]}`)
	for _, c := range []struct{ data, read, names, x string }{
		{`{"a.k.x":1,"a.l":[2],"ab":3}`, `{"k":{"x":1},"l":[2]}`, `["k","l"]`, `1`},
		{`{"a":{"k":{"x":1},"l":[2]}}`, `{"k":{"x":1},"l":[2]}`, `["k","l"]`, `1`},
		{`{"a":{"k.x":1}}`, `{"k.x":1}`, `["k.x"]`, `1`},                       // an object stays as it is stored
		{`{"a":{"l":2},"a.k.x":1}`, `{"l":2}`, `["l"]`, `1`},                   // and comes before one that is spelled
		{`{"a.k":5,"a.k.y":6}`, `{"k":5,"k.y":6}`, `["k","k.y"]`, `"missing"`}, // nothing is lost
		{`{"b.a.k":1,"a":null}`, `"missing"`, `[]`, `"missing"`},
	} {
		facts, err := set.Answer([]Request{{EventType: "E", Data: c.data}}, now, history{}.find)
		require.NoError(t, err, c.data)
		require.JSONEq(t, `{"read":`+c.read+`,"names":`+c.names+`,"x":`+c.x+`}`, facts[0][0].Data, c.data)
	}
	for _, data := range []string{`{"a.k.x":1}`, `{"a":{"k":{"x":1}}}`, `{"a":{"k.x":1}}`, `{"a.k":{"x":1}}`} {
		facts, err := set.Answer([]Request{{EventType: "G", Data: data}}, now, history{}.find)
		require.NoError(t, err, data)
		require.JSONEq(t, `{"x":1}`, facts[0][0].Data, data)
	}
	_, err := set.Answer([]Request{{EventType: "E", Data: `{"a.k":1,"a.k":2}`}}, now, history{}.find)
	requireViolation(t, err, "repeated")
}

func TestLookupErrorIsNotAViolation(t *testing.T) {
	failure := errors.New("disk failed")
	_, err := setOf(t, usernameRule).Answer([]Request{{EventType: "UserRegistered", Data: `{"username":"ada"}`}}, now, func([]orisun.ReadCriterion) (*FoundEvent, error) {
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
		_, err := set.Answer([]Request{{EventType: "UserRegistered", Data: data}}, now, func(criteria []orisun.ReadCriterion) (*FoundEvent, error) {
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
		_, err := set.Answer([]Request{{EventType: "UserRegistered", Data: data}}, now, history{}.find)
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
		l := &log{T: t, rules: setOf(t, `{"rule":"r","on":"B","find":{"a":[{"__eventType":"A","x":{"$":"event.x"}}]},"require":[{"new":{"$not":{"$equal":[{"$":"a.__eventType"},"A"]}}}]}`)}
		err := l.save(event{"A", tc.first}, event{"B", tc.second})
		if tc.reason == "" {
			require.NoError(t, err, "%v", tc)
		} else {
			requireViolation(t, err, tc.reason)
		}
	}
}

// post is the ledger as two rules, which do not see each other's facts.
func post(credit, debit string) []string {
	side := func(name, list, fact, operator string) string {
		return fmt.Sprintf(`{"rule":%q,"on":"Post","each":{"line":{"in":"event.%s"}},"find":{"account":[{"__eventType":["Opened","Credited","Debited"],"account":{"$":"line.account"}}]},
			"record":[{"__eventType":%q,"account":{"$":"line.account"},"balance":{%q:[{"$":"account.balance"},{"$":"line.amount"}]}}]}`, name, list, fact, operator)
	}
	return []string{side(credit, "credits", "Credited", "$add"), side(debit, "debits", "Debited", "$subtract")}
}

func TestConflictingFacts(t *testing.T) {
	for _, names := range [][2]string{{"a", "b"}, {"b", "a"}} {
		l := &log{T: t, rules: setOf(t, post(names[0], names[1])...), events: history{
			{"Opened", `{"account":"x","balance":20}`}, {"Opened", `{"account":"y","balance":20}`},
		}}
		// Each would replace the other's balance.
		l.refuse("Post", `{"credits":[{"account":"x","amount":10}],"debits":[{"account":"x","amount":8}]}`,
			`rules "a" and "b" each record an event that lookup "account" finds, so the result would depend on their order`)
		l.refuse("Post", `{"credits":[{"account":"x","amount":1},{"account":"x","amount":2}],"debits":[]}`,
			`records, for more than one item, an event that lookup "account" finds`)
		require.NoError(t, l.save(event{"Post", `{"credits":[{"account":"x","amount":10}],"debits":[{"account":"y","amount":10}]}`}))
	}
	// Facts that no lookup finds can share a type, and one rule orders its own.
	l := &log{T: t, rules: setOf(t,
		`{"rule":"a","on":"E","record":[{"__eventType":"F"}]}`, `{"rule":"b","on":"E","record":[{"__eventType":"F"}]}`,
		`{"rule":"c","on":"E","find":{"g":[{"__eventType":"G"}]},"require":[{"few":{"$not":{"$equal":[{"$":"g.n"},9]}}}],"record":[{"__eventType":"G","n":1},{"__eventType":"G","n":2}]}`)}
	l.accept("E", `{}`, event{"F", `{}`}, event{"F", `{}`}, event{"G", `{"n":1}`}, event{"G", `{"n":2}`})
}

// Whatever the rules are called, a request has the same outcome and facts.
func TestRuleNamesDoNotMatter(t *testing.T) {
	rng := rand.New(rand.NewSource(20261231))
	outcomes := map[bool]int{}
	for range 200 {
		var logs []*log
		for _, names := range [][2]string{{"a", "b"}, {"b", "a"}} {
			logs = append(logs, &log{T: t, rules: setOf(t, post(names[0], names[1])...), events: history{
				{"Opened", `{"account":"0","balance":0}`}, {"Opened", `{"account":"1","balance":0}`}, {"Opened", `{"account":"2","balance":0}`},
			}})
		}
		lines := func() string {
			var items []string
			for range rng.Intn(3) {
				items = append(items, fmt.Sprintf(`{"account":"%d","amount":%d}`, rng.Intn(3), rng.Intn(9)))
			}
			return "[" + strings.Join(items, ",") + "]"
		}
		for range 10 {
			request := event{"Post", `{"credits":` + lines() + `,"debits":` + lines() + `}`}
			first, second := logs[0].save(request), logs[1].save(request)
			require.Equal(t, first == nil, second == nil, "%v, %v", first, second)
			outcomes[first == nil]++
			require.ElementsMatch(t, logs[0].events, logs[1].events)
		}
	}
	require.Greater(t, min(outcomes[true], outcomes[false]), 200)
}

func TestRequestsAndFactsStayApart(t *testing.T) {
	change := func(eventType, data string) Request {
		parsed, err := ParseChange(eventType, data)
		require.NoError(t, err)
		return Request{EventType: eventType, Data: data, Change: &parsed}
	}
	define := func(on, records string) Request {
		return change(DefinedEventType, fmt.Sprintf(`{"rule":"on-%s","on":%q,"record":[{"__eventType":%q}]}`, on, on, records))
	}
	apply := func(set *Set, requests ...Request) (*Set, error) {
		if _, err := set.Answer(requests, now, history{}.find); err != nil {
			return set, err
		}
		for _, request := range requests {
			set = set.With(*request.Change)
		}
		return set, nil
	}
	set, err := apply(nil, define("A", "B"))
	require.NoError(t, err)
	_, err = apply(set, define("B", "C"))
	requireViolation(t, err, `rule "on-B" cannot answer B, because rule "on-A" records it`)
	_, err = apply(set, define("Z", "A"))
	requireViolation(t, err, `rule "on-A" cannot answer A, because rule "on-Z" records it`)
	_, err = apply(nil, define("A", "B"), define("B", "C"))
	requireViolation(t, err, `"on-B" cannot answer B`)

	// Retiring or replacing a rule does not open the types it recorded.
	for _, end := range []Request{change(RetiredEventType, `{"rule":"on-A"}`), define("A", "Other")} {
		ended, err := apply(set, end)
		require.NoError(t, err)
		_, err = ended.Answer([]Request{{EventType: "B", Data: `{}`}}, now, history{}.find)
		requireViolation(t, err, `rule "on-A" refuses B: callers cannot save this type, because rules record it`)
		_, err = apply(ended, define("B", "C"))
		requireViolation(t, err, `"on-B" cannot answer B`)
	}
}

func TestMetadata(t *testing.T) {
	change, err := ParseChange(DefinedEventType, `{"rule":"r","on":"E","record":[{"__eventType":"F"}]}`)
	require.NoError(t, err)
	set := (*Set)(nil).With(change.At(orisun.Position{CommitPosition: 9, PreparePosition: 8}))
	facts, err := set.Answer([]Request{{EventType: "E", Data: `{}`}}, now, history{}.find)
	require.NoError(t, err)
	require.Len(t, facts[0], 1)
	const by = `"$recorded_by":{"rule":"r","commit_position":9,"prepare_position":8}`
	for original, want := range map[string]string{
		`{}`: `{` + by + `}`, `null`: `{` + by + `}`, `["a"]`: `{` + by + `}`,
		`{"user":"ada","n":{"x":[1]}}`: `{` + by + `,"user":"ada","n":{"x":[1]}}`,
	} {
		require.NoError(t, ValidateMetadata(original))
		got, err := facts[0][0].Metadata(original)
		require.NoError(t, err)
		require.Equal(t, want, got)
		require.Equal(t, statuscode.InvalidArgument, statuscode.CodeOf(ValidateMetadata(" "+got)))
	}
	require.Error(t, ValidateMetadata(`{"a":1,"\u0024recorded_by":null}`))
	require.NoError(t, ValidateMetadata(`{"a":{"$recorded_by":1}}`))
}

func TestOriginal(t *testing.T) {
	set := setOf(t,
		`{"rule":"a","on":"A","id":"id","record":[{"__eventType":"F"}]}`,
		`{"rule":"b","on":"B","id":"key","require":[{"ok":{"$equal":[1,1]}}]}`,
		`{"rule":"c","on":"C","record":[{"__eventType":"F"}]}`)
	const fact = `{"$recorded_by":{"rule":"a"},"user":"ada"}`
	saves := map[int64][]SavedEvent{
		1: {{"A", `{"id": 1, "n":[1,{"x":2.0}]}`, `{"user":"ada"}`}, {"F", `{}`, fact}, {"C", `{}`, `null`}, {"F", `{}`, fact}},
		2: {{"B", `{"key":"k"}`, ``}},
	}
	find := func(criteria []orisun.ReadCriterion) (*FoundEvent, error) {
		require.Len(t, criteria, 1)
		tags := criteria[0].Tags
		switch {
		case tags[0].Value == "A" && tags[1] == orisun.ReadTag{Key: "id", Value: "1"}:
			return &FoundEvent{Position: orisun.Position{CommitPosition: 1}}, nil
		case tags[0].Value == "B" && tags[1] == orisun.ReadTag{Key: "key", Value: "k"}:
			return &FoundEvent{Position: orisun.Position{CommitPosition: 2}}, nil
		}
		return nil, nil
	}
	first := Request{EventType: "A", Data: `{"n":[1.0,{"x":2}],"id":1}`}
	other := Request{EventType: "C", Data: `{}`}
	for name, tc := range map[string]struct {
		requests []Request
		position int64 // 0 for a new save, -1 for a refused one
	}{
		"same":            {[]Request{first, other}, 1},
		"fewer":           {[]Request{first}, -1},
		"more":            {[]Request{first, other, other}, -1},
		"other order":     {[]Request{other, first}, -1},
		"other data":      {[]Request{{EventType: "A", Data: `{"id":1,"n":[1,{"x":3}]}`}, other}, -1},
		"other type":      {[]Request{first, {EventType: "D", Data: `{}`}}, -1},
		"new id":          {[]Request{{EventType: "A", Data: `{"id":2}`}, other}, 0},
		"no id in rules":  {[]Request{other}, 0},
		"one id is new":   {[]Request{{EventType: "A", Data: `{"id":2}`}, {EventType: "B", Data: `{"key":"k"}`}}, -1},
		"id is missing":   {[]Request{{EventType: "A", Data: `{}`}}, -1},
		"id is an object": {[]Request{{EventType: "A", Data: `{"id":{}}`}}, -1},
	} {
		got, err := set.Original(tc.requests, find, func(position orisun.Position) ([]SavedEvent, error) { return saves[position.CommitPosition], nil })
		switch tc.position {
		case -1:
			requireViolation(t, err, "")
		case 0:
			require.NoError(t, err, name)
			require.Nil(t, got, name)
		default:
			require.NoError(t, err, name)
			require.EqualValues(t, tc.position, got.CommitPosition, name)
		}
	}
	_, err := set.Answer([]Request{first, first}, now, history{}.find)
	requireViolation(t, err, `id "1" appears twice in this save`)
}

func TestParseRejectsUnreadableRules(t *testing.T) {
	const names = `"rule":"r","on":"E"`
	const find = `"find":{"l":[{"a":"1"}]}`
	const holds = `"require":[{"c":{"$equal":[{"$":"l.b"},"2"]}}]`
	requires := func(expression string) string { return `{` + names + `,"require":[{"c":` + expression + `}]}` }
	records := func(facts string) string { return `{` + names + `,"record":` + facts + `}` }
	finds := func(lookups string) string { return `{` + names + `,"find":` + lookups + `,` + holds + `}` }
	each := func(each, value string) string {
		return `{` + names + `,"each":` + each + `,"record":[{"__eventType":"F","a":` + value + `}]}`
	}
	const items, groups = `{"x":{"in":"event.l"}}`, `{"x":{"in":"event.l","by":"k"}}`
	for _, definition := range []string{
		`{` + names + `,` + find + `,` + holds + `}`,
		`{` + holds + `,` + find + `,` + names + `}`,
		`{` + names + `,"id":"key"}`,
		records(`[{"__eventType":"F","a":1}]`),
		requires(`{"$less_than":[0,{"$":"event.amount"}]}`),
		requires(`{"$at_most":["1",2]}`),
		requires(`{"$":"event.a"}`), requires(`{"$not":{"$":"event.a"}}`), records(`[{"__eventType":"F","a":{"$equal":[1,1]}}]`),
		finds(`{"l":[{"a":{"$sum":"event.l.a"}}]}`),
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
		"id with only when":     `{` + names + `,"id":"k","when":{"$equal":[1,1]}}`,
		"id with only each":     `{` + names + `,"id":"k","each":` + items + `}`,
		"unknown field":         `{` + names + `,` + find + `,` + holds + `,"unless":1}`,
		"wrong case":            `{"Rule":"r","on":"E",` + find + `,` + holds + `}`,
		"repeated field":        `{` + names + `,"on":"F",` + find + `,` + holds + `}`,
		"id not text":           `{` + names + `,"id":1}`,
		"empty id":              `{` + names + `,"id":""}`,
		"reserved id":           `{` + names + `,"id":"__eventType"}`,
		"when unknown name":     `{` + names + `,"when":{"$equal":[{"$":"l.a"},1]},"require":[{"c":{"$equal":[1,1]}}]}`,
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
		"record nothing":        records(`[]`),
		"record not an array":   records(`{"__eventType":"F"}`),
		"record without type":   records(`[{"a":1}]`),
		"record empty type":     records(`[{"__eventType":""}]`),
		"record computed type":  records(`[{"__eventType":{"$":"event.type"}}]`),
		"record system type":    records(`[{"__eventType":"$RuleRetired","rule":"r"}]`),
		"record the request":    records(`[{"__eventType":"E"}]`),
		"record reserved field": records(`[{"__eventType":"F","__writeId":1}]`),
		"record empty field":    records(`[{"__eventType":"F","":1}]`),
		"record null":           records(`[{"__eventType":"F","a":null}]`),
		"record unknown lookup": records(`[{"__eventType":"F","a":{"$":"l.a"}}]`),
		"record repeated field": records(`[{"__eventType":"F","a":1,"a":2}]`),
		"require nothing":       `{` + names + `,"require":[]}`,
		"require a list":        `{` + names + `,"require":[{"$equal":[1,1]}]}`,
		"require without name":  `{` + names + `,"require":[{"":{"$equal":[1,1]}}]}`,
		"require name twice":    `{` + names + `,"require":[{"c":{"$equal":[1,1]}},{"c":{"$equal":[1,1]}}]}`,
		"an object":             requires(`{}`),
		"text":                  requires(`"yes"`),
		"when is a number":      `{` + names + `,"when":1,"require":[{"c":{"$equal":[1,1]}}]}`,
		"two operators":         requires(`{"$equal":[1,1],"$at_most":[1,1]}`),
		"unknown operator":      requires(`{"$greater":[1,1]}`),
		"earlier reference":     requires(`{"$equal":[{"$event":"a"},1]}`),
		"one operand":           requires(`{"$equal":[1]}`),
		"three operands":        requires(`{"$equal":[1,1,1]}`),
		"operands not an array": requires(`{"$equal":1}`),
		"order words":           requires(`{"$at_most":["a",2]}`),
		"order true":            requires(`{"$at_most":[true,2]}`),
		"add condition":         requires(`{"$equal":[{"$add":[{"$equal":[1,1]},1]},1]}`),
		"decimal constant":      requires(`{"$less_than":[1.5,2]}`),
		"not an array":          requires(`{"$not":[{"$equal":[1,1]}]}`),
		"any of nothing":        requires(`{"$any":[]}`),
		"any value":             requires(`{"$any":[1]}`),
		"reference no field":    requires(`{"$equal":[{"$":"event"},1]}`),
		"reference empty field": requires(`{"$equal":[{"$":"event."},1]}`),
		"found reserved":        `{` + names + `,` + find + `,"require":[{"c":{"$equal":[{"$":"l.__writeId"},1]}}]}`,
		"nested too deep":       requires(strings.Repeat(`{"$not":`, 70) + `{"$equal":[1,1]}` + strings.Repeat(`}`, 70)),
	} {
		_, err := Parse(definition)
		require.Error(t, err, name)
	}
}

func TestEventTypeLists(t *testing.T) {
	parse := func(criteria string) *Rule {
		rule, err := Parse(`{"rule":"r","on":"E","find":{"l":[` + criteria + `]},"require":[{"c":{"$equal":[{"$":"l.x"},1]}}]}`)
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
			require.Equal(t, DryRunKey{Field: eventTypeKey}, key)
			values[j] = DryRunValue{Text: e.eventType, Found: true}
		}
		require.NoError(t, run.Observe(DryRunEvent{Position: orisun.Position{PreparePosition: int64(i)}, EventType: e.eventType, Data: e.data, DateCreated: now, Values: values}))
	}
	return run.Result()
}

func TestDryRunNamesUnseenFields(t *testing.T) {
	run, err := NewDryRun(nil, `{"rule":"r","on":"E","each":{"x":{"in":"event.items"}},"find":{"l":[{"__eventType":"L"}],"never":[{"__eventType":"Never"}]},
		"require":[{"a":{"$not":{"$equal":[{"$":"l.typo"},{"$":"event.typo"}]}}},{"b":{"$not":{"$equal":[{"$":"never.x"},{"$":"x.typo"}]}}},
		           {"c":{"$not":{"$equal":[{"$":"event.a"},{"$":"l.__eventType"}]}}},{"d":{"$less_than":[{"$":"x.n"},{"$":"l.n"}]}}]}`, 1)
	require.NoError(t, err)
	require.True(t, run.NeedsAllData())
	require.Empty(t, run.Result().UnseenFields, "an empty history says nothing")
	result := observe(t, run, history{{"L", `{"n":2}`}, {"E", `{"a":1,"items":[{"n":1}]}`}})
	require.Zero(t, result.Rejected)
	require.Equal(t, []string{"l.typo", "event.typo", "x.typo"}, result.UnseenFields)
}

func TestDryRunFindsRepeatedIDs(t *testing.T) {
	run, err := NewDryRun(nil, `{"rule":"r","on":"E","id":"id"}`, 5)
	require.NoError(t, err)
	result := observe(t, run, history{{"E", `{"id":"a"}`}, {"E", `{"id":1}`}, {"E", `{"id":"1"}`}, {"E", `{}`}, {"E", `{"id":"b"}`}})
	require.Equal(t, 5, result.Evaluated)
	require.Equal(t, 2, result.Rejected)
	require.Contains(t, result.Violations[0].Reason, `id "1" is already used at position (0, 1)`)
	require.Contains(t, result.Violations[1].Reason, "is missing")
}
