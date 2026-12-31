package rules

import (
	"errors"
	"fmt"
	"testing"

	"github.com/OrisunLabs/Orisun/internal/statuscode"
	"github.com/OrisunLabs/Orisun/orisun"
	"github.com/goccy/go-json"
	"github.com/stretchr/testify/require"
)

const usernameRule = `{
  "rule": "username-registered-once",
  "on": "UserRegistered",
  "latest": [
    {"__eventType": "UserRegistered", "username": {"$event": "username"}},
    {"__eventType": "UserDeregistered", "username": {"$event": "username"}}
  ],
  "reject_if": [{"__eventType": "UserRegistered"}]
}`

const shipRule = `{
  "rule": "ship-only-paid-orders",
  "on": "OrderShipped",
  "latest": [
    {"__eventType": "OrderPaid", "order": {"$event": "order"}},
    {"__eventType": "OrderShipped", "order": {"$event": "order"}}
  ],
  "reject_unless": [{"__eventType": "OrderPaid"}]
}`

type event struct{ eventType, data string }

// history is a reference model of latest-position lookup.
type history []event

func (h history) latest(criteria []orisun.ReadCriterion) (orisun.Position, error) {
	if len(criteria) == 0 {
		return orisun.Position{}, errors.New("empty criteria would match every event")
	}
	for i := len(h) - 1; i >= 0; i-- {
		var fields map[string]any
		if err := json.Unmarshal([]byte(h[i].data), &fields); err != nil {
			return orisun.Position{}, err
		}
		fields["__eventType"] = h[i].eventType
		for _, criterion := range criteria {
			matches := true
			for _, tag := range criterion.Tags {
				value, ok := fields[tag.Key]
				matches = matches && ok && orisun.MatchTagValue(value, tag.Value, tag.Operator)
			}
			if matches {
				return orisun.Position{CommitPosition: int64(i + 1), PreparePosition: int64(i)}, nil
			}
		}
	}
	return orisun.NotExistsPosition(), nil
}

func evaluate(t *testing.T, definition string, h history, data string) error {
	t.Helper()
	rule, err := Parse(definition)
	require.NoError(t, err)
	check, err := rule.Bind(data)
	if err != nil {
		return err
	}
	return check.Evaluate(h.latest)
}

func TestEvaluate(t *testing.T) {
	registered := event{"UserRegistered", `{"username":"ada"}`}
	deregistered := event{"UserDeregistered", `{"username":"ada"}`}
	paid, shipped := event{"OrderPaid", `{"order":7}`}, event{"OrderShipped", `{"order":7}`}
	for _, tc := range []struct {
		name, rule, data string
		history          history
		rejected         bool
	}{
		{"reject_if without match", usernameRule, `{"username":"ada"}`, nil, false},
		{"reject_if on rejected latest", usernameRule, `{"username":"ada"}`, history{registered}, true},
		{"reject_if on allowed latest", usernameRule, `{"username":"ada"}`, history{registered, deregistered}, false},
		{"reject_if after cycle", usernameRule, `{"username":"ada"}`, history{registered, deregistered, registered}, true},
		{"reject_if ignores other values", usernameRule, `{"username":"bob"}`, history{registered}, false},
		{"reject_unless without match", shipRule, `{"order":7}`, nil, true},
		{"reject_unless on allowed latest", shipRule, `{"order":7}`, history{paid}, false},
		{"reject_unless on rejected latest", shipRule, `{"order":7}`, history{paid, shipped}, true},
		{"reject_unless ignores other values", shipRule, `{"order":8}`, history{paid}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := evaluate(t, tc.rule, tc.history, tc.data)
			if !tc.rejected {
				require.NoError(t, err)
				return
			}
			require.Equal(t, statuscode.FailedPrecondition, statuscode.CodeOf(err), "%v", err)
			require.ErrorContains(t, err, "rule")
		})
	}
}

// References can make an outcome contradict its context only once bound. The
// outcome then cannot hold, and must not become an empty, match-all query.
func TestOutcomeContradictedByBinding(t *testing.T) {
	const definition = `{"rule":"r","on":"Moved",
	  "latest":[{"account":{"$event":"from"}}],
	  "%s":[{"account":{"$event":"to"}}]}`
	h := history{{"Opened", `{"account":"a"}`}}
	rejectIf := fmt.Sprintf(definition, "reject_if")
	rejectUnless := fmt.Sprintf(definition, "reject_unless")

	require.NoError(t, evaluate(t, rejectIf, h, `{"from":"a","to":"b"}`))
	require.Error(t, evaluate(t, rejectIf, h, `{"from":"a","to":"a"}`))
	require.Error(t, evaluate(t, rejectUnless, h, `{"from":"a","to":"b"}`))
	require.NoError(t, evaluate(t, rejectUnless, h, `{"from":"a","to":"a"}`))
}

func TestLookupErrorIsNotAViolation(t *testing.T) {
	rule, err := Parse(usernameRule)
	require.NoError(t, err)
	check, err := rule.Bind(`{"username":"ada"}`)
	require.NoError(t, err)
	failure := errors.New("disk failed")
	require.ErrorIs(t, check.Evaluate(func([]orisun.ReadCriterion) (orisun.Position, error) {
		return orisun.Position{}, failure
	}), failure)
}

func TestBindValues(t *testing.T) {
	rule, err := Parse(usernameRule)
	require.NoError(t, err)
	for value, want := range map[string]string{
		`"ada"`: "ada", `"\u0061da"`: "ada", `""`: "", `"a \"b\", {c}: d"`: `a "b", {c}: d`,
		`true`: "true", `false`: "false", `0`: "0", `-12`: "-12", `9223372036854775807`: "9223372036854775807",
	} {
		check, err := rule.Bind(`{"before":[{"username":"nested"}], "username" : ` + value + ` , "after":1}`)
		require.NoError(t, err, value)
		require.Equal(t, orisun.ReadTag{Key: "username", Value: want}, check.latest[0].Tags[1], value)
	}
	for _, data := range []string{
		`{}`, `{"nested":{"username":"ada"}}`,
		`{"username":null}`, `{"username":{}}`, `{"username":[1]}`,
		`{"username":1.0}`, `{"username":1e2}`, `{"username":-0}`, `{"username":9223372036854775808}`,
		`{"username":"a\u0000"}`, `{"username":"\ud800"}`,
		`{"username":"ada","username":"bob"}`, `{"username":"ada","usern\u0061me":"bob"}`,
	} {
		_, err := rule.Bind(data)
		require.Equal(t, statuscode.FailedPrecondition, statuscode.CodeOf(err), "%s: %v", data, err)
		require.ErrorContains(t, err, "username-registered-once", data)
	}
}

func TestParseRejectsUnreadableRules(t *testing.T) {
	const context, outcome = `"latest":[{"a":"1"}]`, `"reject_if":[{"b":"2"}]`
	const names = `"rule":"r","on":"E"`
	_, err := Parse(`{` + names + `,` + context + `,` + outcome + `}`)
	require.NoError(t, err)
	for name, definition := range map[string]string{
		"not JSON":              `{`,
		"not an object":         `[]`,
		"no name":               `{"on":"E",` + context + `,` + outcome + `}`,
		"empty name":            `{"rule":"","on":"E",` + context + `,` + outcome + `}`,
		"name not text":         `{"rule":1,"on":"E",` + context + `,` + outcome + `}`,
		"no trigger":            `{"rule":"r",` + context + `,` + outcome + `}`,
		"no latest":             `{` + names + `,` + outcome + `}`,
		"empty latest":          `{` + names + `,"latest":[],` + outcome + `}`,
		"latest not an array":   `{` + names + `,"latest":{"a":"1"},` + outcome + `}`,
		"empty criterion":       `{` + names + `,"latest":[{}],` + outcome + `}`,
		"criterion not object":  `{` + names + `,"latest":["a"],` + outcome + `}`,
		"no outcome":            `{` + names + `,` + context + `}`,
		"both outcomes":         `{` + names + `,` + context + `,` + outcome + `,"reject_unless":[{"b":"2"}]}`,
		"empty outcome":         `{` + names + `,` + context + `,"reject_if":[]}`,
		"impossible reject_if":  `{` + names + `,` + context + `,"reject_if":[{"a":"2"}]}`,
		"unknown field":         `{` + names + `,` + context + `,` + outcome + `,"when":1}`,
		"wrong case":            `{"Rule":"r","on":"E",` + context + `,` + outcome + `}`,
		"repeated field":        `{` + names + `,"on":"F",` + context + `,` + outcome + `}`,
		"repeated key":          `{` + names + `,"latest":[{"a":"1","a":"2"}],` + outcome + `}`,
		"null value":            `{` + names + `,"latest":[{"a":null}],` + outcome + `}`,
		"inexact number":        `{` + names + `,"latest":[{"a":1.5}],` + outcome + `}`,
		"operator":              `{` + names + `,"latest":[{"a":[{"operator":"gt","value":"1"}]}],` + outcome + `}`,
		"unknown reference":     `{` + names + `,"latest":[{"a":{"$env":"x"}}],` + outcome + `}`,
		"empty reference":       `{` + names + `,"latest":[{"a":{}}],` + outcome + `}`,
		"reserved reference":    `{` + names + `,"latest":[{"a":{"$event":"__eventType"}}],` + outcome + `}`,
		"reference not a field": `{` + names + `,"latest":[{"a":{"$event":1}}],` + outcome + `}`,
	} {
		_, err := Parse(definition)
		require.Error(t, err, name)
	}
}
