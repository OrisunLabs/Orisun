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
  "latest": {"username": [
    {"__eventType": "UserRegistered", "username": {"$event": "username"}},
    {"__eventType": "UserDeregistered", "username": {"$event": "username"}}
  ]},
  "require": [{"$not": {"$equal": [{"$latest": "username.__eventType"}, "UserRegistered"]}}]
}`

type event struct{ eventType, data string }

// history is a reference model of latest-event lookup.
type history []event

func (h history) find(criteria []orisun.ReadCriterion) (*FoundEvent, error) {
	if len(criteria) == 0 {
		return nil, errors.New("empty criteria would match every event")
	}
	for i := len(h) - 1; i >= 0; i-- {
		var fields map[string]any
		if err := json.Unmarshal([]byte(h[i].data), &fields); err != nil {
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
				return &FoundEvent{orisun.Position{CommitPosition: int64(i + 1), PreparePosition: int64(i)}, h[i].eventType, h[i].data}, nil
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

// log saves events under rules, as a storage backend does.
type log struct {
	*testing.T
	rules  *Set
	events history
}

func (l *log) save(eventType, data string) error {
	judged, err := l.rules.Judge(eventType, data, l.events.find)
	if err != nil {
		return err
	}
	before := l.events
	l.events = append(l.events[:len(l.events):len(l.events)], event{eventType, judged.Data})
	for _, emitted := range judged.Emitted {
		stored, err := l.rules.JudgeEmitted(emitted, l.events.find)
		if err != nil {
			l.events = before
			return err
		}
		l.events = append(l.events, event{emitted.EventType, stored})
	}
	return nil
}

func (l *log) accept(eventType, data, stored string) {
	l.Helper()
	require.NoError(l, l.save(eventType, data))
	require.Equal(l, stored, l.events[len(l.events)-1].data)
}

func (l *log) reject(eventType, data, reason string) {
	l.Helper()
	requireViolation(l.T, l.save(eventType, data), reason)
}

func TestUsernameRule(t *testing.T) {
	l := &log{T: t, rules: setOf(t, usernameRule)}
	const ada, bob = `{"username":"ada"}`, `{"username":"bob"}`
	l.accept("UserRegistered", ada, ada)
	l.reject("UserRegistered", ada, `requirement 1 does not hold; the latest "username" event is at position (1, 0)`)
	l.accept("UserRegistered", bob, bob)
	l.accept("UserDeregistered", ada, ada)
	l.accept("UserRegistered", ada, ada)
	l.reject("UserRegistered", ada, "username-registered-once")
	l.reject("UserRegistered", `{}`, `field "username": is missing`)
}

const courseLatest = `"course":[{"__eventType":"CourseOpened","course":{"$event":"course"}},
  {"__eventType":"Enrolled","course":{"$event":"course"}},{"__eventType":"Unenrolled","course":{"$event":"course"}}]`
const studentLatest = `"student":[{"__eventType":"Enrolled","course":{"$event":"course"},"student":{"$event":"student"}},
  {"__eventType":"Unenrolled","course":{"$event":"course"},"student":{"$event":"student"}}]`

func TestEnrollment(t *testing.T) {
	l := &log{T: t, rules: setOf(t,
		`{"rule":"open-course","on":"CourseOpened","latest":{`+courseLatest+`},"compute":{"taken":0},
		  "require":[{"$not":{"$equal":[{"$latest":"course.__eventType"},"CourseOpened"]}}]}`,
		`{"rule":"enroll","on":"Enrolled","latest":{`+courseLatest+`,`+studentLatest+`},
		  "compute":{"capacity":{"$latest":"course.capacity"},"taken":{"$add":[{"$latest":"course.taken"},1]}},
		  "require":[{"$not":{"$equal":[{"$latest":"student.__eventType"},"Enrolled"]}},{"$at_most":[{"$event":"taken"},{"$event":"capacity"}]}]}`,
		`{"rule":"unenroll","on":"Unenrolled","latest":{`+courseLatest+`,`+studentLatest+`},
		  "compute":{"capacity":{"$latest":"course.capacity"},"taken":{"$subtract":[{"$latest":"course.taken"},1]}},
		  "require":[{"$equal":[{"$latest":"student.__eventType"},"Enrolled"]}]}`,
	)}
	l.reject("Enrolled", `{"course":"go","student":"a"}`, `cannot compute "capacity": no earlier event matches "course"`)
	l.accept("CourseOpened", `{"course":"go","capacity":2}`, `{"course":"go","capacity":2,"taken":0}`)
	l.reject("CourseOpened", `{"course":"go","capacity":9}`, "open-course")
	l.accept("Enrolled", ` { "course":"go", "student":"a" } `, ` { "course":"go", "student":"a","capacity":2,"taken":1}`)
	l.reject("Enrolled", `{"course":"go","student":"a"}`, "requirement 1")
	l.reject("Enrolled", `{"course":"go","student":"b","capacity":99}`, `field "capacity" must be 2`)
	l.reject("Enrolled", `{"course":"go","student":"b","taken":"2"}`, `field "taken" must be 2`)
	l.accept("Enrolled", `{"course":"go","student":"b","taken":2}`, `{"course":"go","student":"b","taken":2,"capacity":2}`)
	l.reject("Enrolled", `{"course":"go","student":"c"}`, "requirement 2")
	l.reject("Unenrolled", `{"course":"go","student":"c"}`, "requirement 1")
	l.accept("Unenrolled", `{"course":"go","student":"a"}`, `{"course":"go","student":"a","capacity":2,"taken":1}`)
	l.accept("Enrolled", `{"course":"go","student":"c"}`, `{"course":"go","student":"c","capacity":2,"taken":2}`)
}

func TestEmit(t *testing.T) {
	const account = `"latest":{"account":[{"__eventType":"Opened","account":{"$event":"account"}},
		{"__eventType":"Debited","account":{"$event":"account"}},{"__eventType":"Credited","account":{"$event":"account"}}]}`
	definitions := []string{
		`{"rule":"transfer","on":"Transferred","compute":{"kind":"wire"},"require":[{"$less_than":[0,{"$event":"amount"}]}],"emit":[
			{"__eventType":"Debited","account":{"$event":"from"},"amount":{"$event":"amount"},"kind":{"$event":"kind"}},
			{"__eventType":"Credited","account":{"$event":"to"},"amount":{"$event":"amount"}}]}`,
		`{"rule":"debit","on":"Debited",` + account + `,"compute":{"balance":{"$subtract":[{"$latest":"account.balance"},{"$event":"amount"}]}},"require":[{"$at_most":[0,{"$event":"balance"}]}]}`,
		`{"rule":"credit","on":"Credited",` + account + `,"compute":{"balance":{"$add":[{"$latest":"account.balance"},{"$event":"amount"}]}}}`,
	}
	l := &log{T: t, rules: setOf(t, definitions...)}
	require.Equal(t, 2, l.rules.EmitCount("Transferred"))
	require.Zero(t, l.rules.EmitCount("Debited"))
	l.events = history{{"Opened", `{"account":"a","balance":100}`}, {"Opened", `{"account":"b","balance":0}`}}
	require.NoError(t, l.save("Transferred", `{"from":"a","to":"b","amount":30}`))
	require.Equal(t, history{
		{"Transferred", `{"from":"a","to":"b","amount":30,"kind":"wire"}`},
		{"Debited", `{"account":"a","amount":30,"kind":"wire","balance":70}`},
		{"Credited", `{"account":"b","amount":30,"balance":30}`},
	}, l.events[2:])
	l.reject("Transferred", `{"from":"a","to":"b","amount":71}`, `rule "debit" rejected Debited: requirement 1`)
	l.reject("Transferred", `{"from":"a","to":"b","amount":-1}`, `rule "transfer"`)
	l.reject("Transferred", `{"from":"a","to":"z","amount":1}`, `rule "credit" rejected Credited: cannot compute "balance"`)
	l.reject("Transferred", `{"from":"a","amount":1}`, `cannot emit Credited: field "account": field "to": is missing`)
	require.Len(t, l.events, 5, "a rejected save stores nothing")
	// The credit sees the debit before it.
	require.NoError(t, l.save("Transferred", `{"from":"a","to":"a","amount":5}`))
	require.Contains(t, l.events[len(l.events)-1].data, `"balance":70`)

	l.rules = setOf(t, append(definitions, `{"rule":"notify","on":"Credited","emit":[{"__eventType":"Notified"}]}`)...)
	l.reject("Transferred", `{"from":"a","to":"b","amount":1}`, `it emits Credited, for which rule "notify" would emit more events`)
}

func TestOnlyEmittedBy(t *testing.T) {
	l := &log{T: t, rules: setOf(t,
		`{"rule":"a","on":"A","emit":[{"__eventType":"C"}]}`,
		`{"rule":"b","on":"B","emit":[{"__eventType":"C"}]}`,
		`{"rule":"c","on":"C","only_emitted_by":"a"}`,
	)}
	require.NoError(t, l.save("A", `{}`))
	require.Len(t, l.events, 2)
	l.reject("C", `{}`, `rule "c" rejected C: only rule "a" may emit it`)
	l.reject("B", `{}`, `rule "c" rejected C: only rule "a" may emit it`)

	run, err := NewDryRun(`{"rule":"c","on":"C","only_emitted_by":"a"}`, 3)
	require.NoError(t, err)
	for i, source := range []string{"a", "b", ""} {
		require.NoError(t, run.Observe(DryRunEvent{Position: orisun.Position{PreparePosition: int64(i)}, EventType: "C", Data: `{}`, EmittedBy: source}))
	}
	require.Equal(t, 2, run.Result().Rejected)
}

func TestEventTypeLists(t *testing.T) {
	const definition = `{"rule":"r","on":"E","latest":{"l":[%s]},"require":[{"$equal":[{"$latest":"l.x"},1]}]}`
	parse := func(criteria string) *Rule {
		rule, err := Parse(fmt.Sprintf(definition, criteria))
		require.NoError(t, err)
		return rule
	}
	require.Equal(t,
		parse(`{"__eventType":"A","x":{"$event":"x"}},{"__eventType":"B","x":{"$event":"x"}},{"y":1}`),
		parse(`{"x":{"$event":"x"},"__eventType":["A","B"]},{"y":1}`))
	require.Equal(t, parse(`{"__eventType":"A"}`), parse(`{"__eventType":["A"]}`))
}

func TestEmittedMetadata(t *testing.T) {
	change, err := ParseChange(DefinedEventType, `{"rule":"r","on":"E","emit":[{"__eventType":"F"}]}`)
	require.NoError(t, err)
	set := (*Set)(nil).With(change.At(orisun.Position{CommitPosition: 9, PreparePosition: 8}))
	judged, err := set.Judge("E", `{}`, history{}.find)
	require.NoError(t, err)
	require.Len(t, judged.Emitted, 1)
	require.Equal(t, `{}`, judged.Emitted[0].Data)
	const by = `"$emitted_by":{"rule":"r","commit_position":9,"prepare_position":8}`
	for original, want := range map[string]string{
		`{}`: `{` + by + `}`, `null`: `{` + by + `}`, `["a"]`: `{` + by + `}`,
		`{"user":"ada","n":{"x":[1]}}`:               `{` + by + `,"user":"ada","n":{"x":[1]}}`,
		`{"$emitted_by":{"rule":"forged"},"a\"b":1}`: `{` + by + `,"a\"b":1}`,
	} {
		got, err := judged.Emitted[0].Metadata(original)
		require.NoError(t, err)
		require.Equal(t, want, got)
	}
}

// Rules compute from what was sent, then check the completed event together.
func TestRulesOnOneEventType(t *testing.T) {
	const next = `{"rule":%q,"on":"E","latest":{"l":[{"__eventType":"E"}]},"compute":{"n":{"$add":[{"$latest":"l.n"},%d]}}}`
	h := history{{"E", `{"n":1}`}}
	judge := func(definitions ...string) (Judgement, error) {
		return setOf(t, definitions...).Judge("E", `{}`, h.find)
	}

	stored, err := judge(fmt.Sprintf(next, "a", 1), fmt.Sprintf(next, "b", 1))
	require.NoError(t, err)
	require.Equal(t, `{"n":2}`, stored.Data, "rules may agree")
	_, err = judge(fmt.Sprintf(next, "a", 1), fmt.Sprintf(next, "b", 2))
	requireViolation(t, err, `rule "b" rejected E: field "n" must be 3`)

	stored, err = judge(`{"rule":"a","on":"E","require":[{"$equal":[{"$event":"n"},2]}]}`, fmt.Sprintf(next, "b", 1))
	require.NoError(t, err, "a requirement sees what a later rule computed")
	require.Equal(t, `{"n":2}`, stored.Data)
	for _, name := range []string{"a", "z"} {
		_, err = judge(fmt.Sprintf(`{"rule":%q,"on":"E","compute":{"m":{"$event":"n"}}}`, name), fmt.Sprintf(next, "b", 1))
		requireViolation(t, err, `cannot compute "m": field "n": is missing`)
	}
}

func TestExpressions(t *testing.T) {
	const missing, repeated, whole = "is missing", "is repeated", "whole number"
	const found = `{"n":5,"text":"5","t":true,"null":null,"o":{"a":1},"f":1.50,"d":1,"d":2,"max":9223372036854775807,"min":-9223372036854775808,"a.b":7}`
	h := history{{"L", found}}
	l := func(field string) string { return `{"$latest":"l.` + field + `"}` }
	e := func(field string) string { return `{"$event":"` + field + `"}` }
	for expression, want := range map[string]string{ // "" holds, "no" does not, else an error
		`{"$equal":[` + l("n") + `,5]}`:                                     "",
		`{"$equal":[` + l("n") + `,"5"]}`:                                   "", // as in queries
		`{"$equal":[` + l("t") + `,true]}`:                                  "",
		`{"$equal":[` + l("t") + `,"true"]}`:                                "",
		`{"$equal":["\u0061","a"]}`:                                         "",
		`{"$equal":["a","A"]}`:                                              "no",
		`{"$equal":[` + l("a.b") + `,7]}`:                                   "",
		`{"$equal":[` + l("__eventType") + `,"L"]}`:                         "",
		`{"$equal":[` + l("gone") + `,` + l("gone") + `]}`:                  "no", // missing equals nothing
		`{"$equal":[` + l("null") + `,` + l("null") + `]}`:                  "no",
		`{"$not":{"$equal":[` + l("gone") + `,1]}}`:                         "",
		`{"$equal":[` + l("o") + `,1]}`:                                     "must be a string, boolean, or integer",
		`{"$equal":[` + l("f") + `,1]}`:                                     "plain 64-bit integer",
		`{"$equal":[` + l("d") + `,1]}`:                                     repeated,
		`{"$less_than":[` + l("n") + `,6]}`:                                 "",
		`{"$less_than":[` + l("n") + `,5]}`:                                 "no",
		`{"$at_most":[` + l("n") + `,5]}`:                                   "",
		`{"$at_most":[` + l("n") + `,4]}`:                                   "no",
		`{"$at_most":[-10,` + e("small") + `]}`:                             "",
		`{"$less_than":[` + l("text") + `,6]}`:                              whole,
		`{"$less_than":[` + l("t") + `,6]}`:                                 whole,
		`{"$less_than":[` + l("f") + `,6]}`:                                 "plain 64-bit integer",
		`{"$less_than":[` + l("gone") + `,6]}`:                              missing,
		`{"$not":{"$less_than":[` + e("gone") + `,6]}}`:                     missing,
		`{"$less_than":[{"$latest":"none.n"},6]}`:                           `no earlier event matches "none"`,
		`{"$equal":[{"$add":[` + l("n") + `,-6]},-1]}`:                      "",
		`{"$equal":[{"$subtract":[1,` + l("n") + `]},-4]}`:                  "",
		`{"$equal":[{"$add":[` + l("max") + `,0]},` + l("max") + `]}`:       "",
		`{"$equal":[{"$subtract":[` + l("min") + `,0]},` + l("min") + `]}`:  "",
		`{"$equal":[{"$add":[` + l("max") + `,1]},0]}`:                      "does not fit",
		`{"$equal":[{"$add":[` + l("min") + `,-1]},0]}`:                     "does not fit",
		`{"$equal":[{"$subtract":[` + l("min") + `,1]},0]}`:                 "does not fit",
		`{"$equal":[{"$subtract":[0,` + l("min") + `]},0]}`:                 "does not fit",
		`{"$equal":[{"$subtract":[-1,` + l("min") + `]},` + l("max") + `]}`: "",
		`{"$any":[{"$equal":[1,2]},{"$equal":[1,1]}]}`:                      "",
		`{"$any":[{"$equal":[1,2]},{"$equal":[1,3]}]}`:                      "no",
	} {
		definition := `{"rule":"r","on":"E","latest":{"l":[{"__eventType":"L"}],"none":[{"__eventType":"None"}]},"require":[` + expression + `,
			{"$any":[{"$equal":[1,1]},{"$equal":[{"$latest":"l.x"},{"$latest":"none.x"}]}]}]}`
		_, err := setOf(t, definition).Judge("E", `{"small":-10}`, h.find)
		switch want {
		case "":
			require.NoError(t, err, expression)
		case "no":
			requireViolation(t, err, "requirement 1 does not hold")
		default:
			requireViolation(t, err, want)
			require.ErrorContains(t, err, "cannot be checked", expression)
		}
	}
}

// Copying is not comparing, so any value keeps its exact form.
func TestComputedValuesAreCopiedExactly(t *testing.T) {
	const definition = `{"rule":"r","on":"E","latest":{"l":[{"__eventType":"L"}]},"compute":{"a\"b":{"$latest":"l.v"}}}`
	for _, value := range []string{`1.50`, `1e2`, `{"x":[1,{"y":"}"}]}`, `[]`, `"\u0061\"}"`, `false`} {
		stored, err := setOf(t, definition).Judge("E", `{"z":"{"}`, history{{"L", `{"v":` + value + `}`}}.find)
		require.NoError(t, err)
		require.Equal(t, `{"z":"{","a\"b":`+value+`}`, stored.Data)
	}
	_, err := setOf(t, definition).Judge("E", `{}`, history{{"L", `{"v":null}`}}.find)
	requireViolation(t, err, "is missing")
	// The same text in another spelling is the same value.
	_, err = setOf(t, definition).Judge("E", `{"a\"b":"a"}`, history{{"L", `{"v":"\u0061"}`}}.find)
	require.NoError(t, err)
	_, err = setOf(t, definition).Judge("E", `{"a\"b":"a","a\"b":"a"}`, history{{"L", `{"v":"a"}`}}.find)
	requireViolation(t, err, "must be")
}

func TestLookupErrorIsNotAViolation(t *testing.T) {
	failure := errors.New("disk failed")
	_, err := setOf(t, usernameRule).Judge("UserRegistered", `{"username":"ada"}`, func([]orisun.ReadCriterion) (*FoundEvent, error) {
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
		stored, err := set.Judge("UserRegistered", data, func(criteria []orisun.ReadCriterion) (*FoundEvent, error) {
			require.Equal(t, orisun.ReadTag{Key: "username", Value: want}, criteria[0].Tags[1], value)
			return nil, nil
		})
		require.NoError(t, err, value)
		require.Equal(t, data, stored.Data)
	}
	for _, data := range []string{
		`{}`, `{"nested":{"username":"ada"}}`,
		`{"username":null}`, `{"username":{}}`, `{"username":[1]}`,
		`{"username":1.0}`, `{"username":1e2}`, `{"username":-0}`, `{"username":9223372036854775808}`,
		`{"username":"a\u0000"}`, `{"username":"\ud800"}`,
		`{"username":"ada","username":"bob"}`, `{"username":"ada","usern\u0061me":"bob"}`,
	} {
		_, err := set.Judge("UserRegistered", data, history{}.find)
		requireViolation(t, err, "username-registered-once")
	}
}

func TestParseRejectsUnreadableRules(t *testing.T) {
	const names = `"rule":"r","on":"E"`
	const latest = `"latest":{"l":[{"a":"1"}]}`
	const holds = `"require":[{"$equal":[{"$latest":"l.b"},"2"]}]`
	requires := func(expression string) string { return `{` + names + `,"require":[` + expression + `]}` }
	computes := func(compute string) string { return `{` + names + `,"compute":` + compute + `}` }
	for _, definition := range []string{
		`{` + names + `,` + latest + `,` + holds + `}`,
		`{` + holds + `,` + latest + `,` + names + `}`,
		computes(`{"a":1}`),
		requires(`{"$less_than":[0,{"$event":"amount"}]}`),
	} {
		_, err := Parse(definition)
		require.NoError(t, err, definition)
	}
	for name, definition := range map[string]string{
		"not JSON":               `{`,
		"not an object":          `[]`,
		"no name":                `{"on":"E",` + latest + `,` + holds + `}`,
		"empty name":             `{"rule":"","on":"E",` + latest + `,` + holds + `}`,
		"name not text":          `{"rule":1,"on":"E",` + latest + `,` + holds + `}`,
		"no trigger":             `{"rule":"r",` + latest + `,` + holds + `}`,
		"no effect":              `{` + names + `,` + latest + `}`,
		"unknown field":          `{` + names + `,` + latest + `,` + holds + `,"when":1}`,
		"earlier shape":          `{` + names + `,"latest":[{"a":"1"}],"reject_if":[{"b":"2"}]}`,
		"wrong case":             `{"Rule":"r","on":"E",` + latest + `,` + holds + `}`,
		"repeated field":         `{` + names + `,"on":"F",` + latest + `,` + holds + `}`,
		"empty latest":           `{` + names + `,"latest":{},` + holds + `}`,
		"latest not an object":   `{` + names + `,"latest":[{"a":"1"}],` + holds + `}`,
		"empty lookup":           `{` + names + `,"latest":{"l":[]},` + holds + `}`,
		"dotted lookup name":     `{` + names + `,"latest":{"l":[{"a":"1"}],"l.b":[{"a":"1"}]},` + holds + `}`,
		"unused lookup":          `{` + names + `,"latest":{"l":[{"a":"1"}],"m":[{"a":"1"}]},` + holds + `}`,
		"unknown lookup":         `{` + names + `,` + holds + `}`,
		"empty criterion":        `{` + names + `,"latest":{"l":[{}]},` + holds + `}`,
		"criterion not object":   `{` + names + `,"latest":{"l":["a"]},` + holds + `}`,
		"repeated key":           `{` + names + `,"latest":{"l":[{"a":"1","a":"2"}]},` + holds + `}`,
		"null in criterion":      `{` + names + `,"latest":{"l":[{"a":null}]},` + holds + `}`,
		"inexact number":         `{` + names + `,"latest":{"l":[{"a":1.5}]},` + holds + `}`,
		"operator in criterion":  `{` + names + `,"latest":{"l":[{"a":[{"operator":"gt","value":"1"}]}]},` + holds + `}`,
		"unknown reference":      `{` + names + `,"latest":{"l":[{"a":{"$env":"x"}}]},` + holds + `}`,
		"empty reference":        `{` + names + `,"latest":{"l":[{"a":{}}]},` + holds + `}`,
		"reserved reference":     `{` + names + `,"latest":{"l":[{"a":{"$event":"__eventType"}}]},` + holds + `}`,
		"reference not a field":  `{` + names + `,"latest":{"l":[{"a":{"$event":1}}]},` + holds + `}`,
		"lookup by computed":     `{` + names + `,"latest":{"l":[{"a":{"$event":"n"}}]},"compute":{"n":{"$latest":"l.n"}}}`,
		"computed from computed": computes(`{"n":1,"m":{"$add":[{"$event":"n"},1]}}`),
		"compute nothing":        computes(`{}`),
		"compute reserved":       computes(`{"__eventType":"x"}`),
		"compute empty name":     computes(`{"":1}`),
		"compute condition":      computes(`{"a":{"$equal":[1,1]}}`),
		"compute null":           computes(`{"a":null}`),
		"compute rule events":    `{"rule":"r","on":"$RuleDefined","compute":{"a":1}}`,
		"compute index events":   `{"rule":"r","on":"$IndexReady","compute":{"a":1}}`,
		"no source":              `{` + names + `,"only_emitted_by":""}`,
		"source not text":        `{` + names + `,"only_emitted_by":["a"]}`,
		"no event types":         `{` + names + `,"latest":{"l":[{"__eventType":[]}]},` + holds + `}`,
		"repeated event type":    `{` + names + `,"latest":{"l":[{"__eventType":["A","A"]}]},` + holds + `}`,
		"event type reference":   `{` + names + `,"latest":{"l":[{"__eventType":["A",{"$event":"t"}]}]},` + holds + `}`,
		"list of values":         `{` + names + `,"latest":{"l":[{"a":["1","2"]}]},` + holds + `}`,
		"emit nothing":           `{` + names + `,"emit":[]}`,
		"emit not an array":      `{` + names + `,"emit":{"__eventType":"F"}}`,
		"emit without type":      `{` + names + `,"emit":[{"a":1}]}`,
		"emit empty type":        `{` + names + `,"emit":[{"__eventType":""}]}`,
		"emit computed type":     `{` + names + `,"emit":[{"__eventType":{"$event":"type"}}]}`,
		"emit system type":       `{` + names + `,"emit":[{"__eventType":"$RuleRetired","rule":"r"}]}`,
		"emit reserved field":    `{` + names + `,"emit":[{"__eventType":"F","__writeId":1}]}`,
		"emit condition":         `{` + names + `,"emit":[{"__eventType":"F","a":{"$equal":[1,1]}}]}`,
		"emit unknown lookup":    `{` + names + `,"emit":[{"__eventType":"F","a":{"$latest":"l.a"}}]}`,
		"emit repeated field":    `{` + names + `,"emit":[{"__eventType":"F","a":1,"a":2}]}`,
		"require nothing":        `{` + names + `,"require":[]}`,
		"require not an array":   `{` + names + `,"require":{"$equal":[1,1]}}`,
		"require value":          requires(`{"$event":"a"}`),
		"require constant":       requires(`true`),
		"no operator":            requires(`{}`),
		"two operators":          requires(`{"$equal":[1,1],"$at_most":[1,1]}`),
		"unknown operator":       requires(`{"$greater":[1,1]}`),
		"one operand":            requires(`{"$equal":[1]}`),
		"three operands":         requires(`{"$equal":[1,1,1]}`),
		"operands not an array":  requires(`{"$equal":1}`),
		"equal conditions":       requires(`{"$equal":[{"$equal":[1,1]},true]}`),
		"order text":             requires(`{"$at_most":["1",2]}`),
		"order true":             requires(`{"$at_most":[true,2]}`),
		"add condition":          requires(`{"$equal":[{"$add":[{"$equal":[1,1]},1]},1]}`),
		"decimal constant":       requires(`{"$less_than":[1.5,2]}`),
		"not a value":            requires(`{"$not":{"$event":"a"}}`),
		"not an array":           requires(`{"$not":[{"$equal":[1,1]}]}`),
		"any of nothing":         requires(`{"$any":[]}`),
		"any value":              requires(`{"$any":[1]}`),
		"latest without field":   requires(`{"$equal":[{"$latest":"l"},1]}`),
		"latest reserved":        `{` + names + `,` + latest + `,"require":[{"$equal":[{"$latest":"l.__writeId"},1]}]}`,
		"event reserved":         requires(`{"$equal":[{"$event":"__eventType"},1]}`),
		"nested too deep":        requires(strings.Repeat(`{"$not":`, 20) + `{"$equal":[1,1]}` + strings.Repeat(`}`, 20)),
	} {
		_, err := Parse(definition)
		require.Error(t, err, name)
	}
}

func TestDryRunNamesUnseenFields(t *testing.T) {
	run, err := NewDryRun(`{"rule":"r","on":"E","latest":{"l":[{"__eventType":"L"}],"never":[{"__eventType":"Never"}]},
		"compute":{"n":{"$latest":"l.n"}},
		"require":[{"$not":{"$equal":[{"$latest":"l.typo"},{"$event":"typo"}]}},{"$not":{"$equal":[{"$latest":"never.x"},{"$event":"n"}]}},
		           {"$not":{"$equal":[{"$event":"a"},{"$latest":"l.__eventType"}]}}]}`, 1)
	require.NoError(t, err)
	require.True(t, run.NeedsAllData())
	require.Empty(t, run.Result().UnseenFields, "an empty history says nothing")
	for i, e := range (history{{"L", `{"n":1}`}, {"E", `{"a":1}`}}) {
		values := make([]DryRunValue, len(run.Keys()))
		for j := range values {
			values[j] = DryRunValue{Text: e.eventType, Found: true} // every key is __eventType
		}
		require.NoError(t, run.Observe(DryRunEvent{orisun.Position{PreparePosition: int64(i)}, e.eventType, e.data, "", values}))
	}
	result := run.Result()
	require.Zero(t, result.Rejected)
	require.Equal(t, []string{"l.typo", "typo"}, result.UnseenFields)
}
