package rules

import (
	"testing"

	"github.com/OrisunLabs/Orisun/orisun"
	"github.com/stretchr/testify/require"
)

func TestQuoteGivesCode(t *testing.T) {
	give := func(expression string) string {
		t.Helper()
		change, err := ParseChange(DefinedEventType, `{"rule":"r","on":"Ask","record":[{"__eventType":"Answer","v":`+expression+`}]}`)
		require.NoError(t, err, expression)
		answers, err := (*Set)(nil).With(change).Answer([]Request{{EventType: "Ask", Data: `{"n":7,"price":"1.50","list":[1,2],"field":{"$":"event.n"}}`}}, "2026-01-01T00:00:00Z", nil)
		require.NoError(t, err, expression)
		return answers[0][0].Data
	}
	for expression, want := range map[string]string{
		`{"$quote":{"$at_most":[{"$":"event.n"},100]}}`:                          `{"$at_most":[{"$":"event.n"},100]}`,
		`{"$quote":{"$at_most":[{"$":"event.n"},{"$unquote":{"$":"event.n"}}]}}`: `{"$at_most":[{"$":"event.n"},7]}`,
		`{"$quote":{"$no_such_operation":true}}`:                                 `{"$no_such_operation":true}`,
		`{"$quote":[1,"x",true,{},[]]}`:                                          `[1,"x",true,{},[]]`,
		`{"$quote":"x"}`:                                                         `"x"`,
		`{"$quote":{"$unquote":{"$add":[1,{"$":"event.n"}]}}}`:                   `8`,
		// Code from a request stays code, and is not read again.
		`{"$quote":{"a":{"$unquote":{"$":"event.field"}}}}`: `{"a":{"$":"event.n"}}`,
		// An inner quote keeps its own holes. Two unquotes reach the outer one.
		`{"$quote":{"$quote":{"$unquote":{"$":"event.n"}}}}`:                    `{"$quote":{"$unquote":{"$":"event.n"}}}`,
		`{"$quote":{"$quote":{"$unquote":{"$unquote":{"$":"event.n"}}}}}`:       `{"$quote":{"$unquote":7}}`,
		`{"$quote":{"$let":{"a":1},"in":{"$":"a"}}}`:                            `{"$let":{"a":1},"in":{"$":"a"}}`,
		`{"$let":{"x":{"$":"event.n"}},"in":{"$quote":{"$unquote":{"$":"x"}}}}`: `7`,
	} {
		require.JSONEq(t, `{"v":`+want+`}`, give(expression), expression)
	}
}

func TestQuoteIsRefused(t *testing.T) {
	for expression, why := range map[string]string{
		`{"$unquote":1}`:                             "only inside $quote",
		`{"$quote":{"$unquote":1,"x":2}}`:            "only field",
		`{"$quote":null}`:                            "null",
		`{"$quote":{"a":1.5}}`:                       `field "a"`,
		`{"$quote":{"a":{"$unquote":{"$":"gone"}}}}`: `unknown name "gone"`,
		`{"$quote":1,"x":2}`:                         "exactly one operator",
	} {
		_, err := Parse(`{"rule":"r","on":"Ask","record":[{"__eventType":"Answer","v":` + expression + `}]}`)
		require.ErrorContains(t, err, why, expression)
	}
}

// A rule that writes a definition as an ordinary object would work out the
// conditions in it, and record their results.
func TestDefinitionsHaveToBeQuoted(t *testing.T) {
	const code = `{"rule":"made","on":"Pay","require":[{"small":{"$at_most":[1,100]}}]}`
	rule := func(fact, let string) error {
		_, err := Parse(`{"rule":"r","on":"Make",` + let + `"record":[` + fact + `],"takes_over":["$RuleDefined"]}`)
		return err
	}
	whole := func(expression, let string) error {
		return rule(`{"__eventType":"$RuleDefined","$fields":`+expression+`}`, let)
	}
	require.NoError(t, whole(`{"$quote":`+code+`}`, ""))
	require.NoError(t, whole(`{"$":"event.definition"}`, ""))
	require.NoError(t, whole(`{"$":"made"}`, `"let":{"made":{"$quote":`+code+`}},`))
	for _, err := range []error{
		whole(code, ""),
		whole(`{"$quote":{"$unquote":`+code+`}}`, ""),
		whole(`{"$if":[{"$":"event.yes"},{"$":"event.definition"},`+code+`]}`, ""),
		whole(`{"$default":[{"$":"event.definition"},`+code+`]}`, ""),
		whole(`{"$let":{"x":1},"in":`+code+`}`, ""),
		whole(`{"$merge":[{"$":"event.definition"},`+code+`]}`, ""),
		whole(`{"$set":[`+code+`,"on",{"$":"event.type"}]}`, ""),
		whole(`{"$":"made"}`, `"let":{"made":`+code+`},`),
	} {
		require.ErrorContains(t, err, "has to be in $quote")
	}
	require.ErrorContains(t, rule(`{"__eventType":"$RuleDefined","rule":"made"}`, ""), "needs $fields")
}

func TestNamesThatBelongToOrisun(t *testing.T) {
	for eventType, definitions := range map[string][]string{
		DefinedEventType: {
			`{"rule":"$r","on":"A","require":[{"a":true}]}`,
			`{"rule":"r","on":"$Later","require":[{"a":true}]}`,
			`{"rule":"r","on":"A","require":[{"$a":true}]}`,
			`{"rule":"r","on":"A","id":"$id"}`,
			`{"rule":"r","on":"A","let":{"$now":1},"require":[{"a":{"$equal":[{"$":"$now"},1]}}]}`,
			`{"rule":"r","on":"A","let":{"row":1},"require":[{"a":{"$equal":[{"$":"row"},1]}}]}`,
			`{"rule":"r","on":"A","let":{"so_far":1},"require":[{"a":{"$equal":[{"$":"so_far"},1]}}]}`,
			`{"rule":"r","on":"A","each":{"$line":{"in":"event.lines"}},"require":[{"a":true}]}`,
			`{"rule":"r","on":"A","find":{"x":[{"__eventType":"$Later"}]},"require":[{"a":{"$equal":[{"$":"x.a"},1]}}]}`,
			`{"rule":"r","on":"A","find":{"x":[{"__eventType":["B","$Later"]}]},"require":[{"a":{"$equal":[{"$":"x.a"},1]}}]}`,
			`{"rule":"r","on":"A","find":{"x":[{"__eventType":"B","$not":"1"}]},"require":[{"a":{"$equal":[{"$":"x.a"},1]}}]}`,
			`{"rule":"r","on":"A","record":[{"__eventType":"B","$when":1}]}`,
			`{"rule":"r","on":"A","record":[{"__eventType":"$ViewReady","view":"v"}]}`,
			`{"rule":"r","on":"A","record":[{"__eventType":"B","a":{"$let":{"$x":1},"in":{"$":"$x"}}}]}`,
			`{"rule":"r","on":"A","record":[{"__eventType":"B","a":{"$fold":{"in":[1],"as":"row","start":0,"next":{"$":"row"}}}}]}`,
		},
		RetiredEventType:                {`{"rule":"$index-defined-once"}`},
		orisun.FunctionDefinedEventType: {`{"function":"$f","of":[],"is":1}`, `{"function":"f","of":["$a"],"is":{"$":"$a"}}`, `{"function":"f","of":["row"],"is":{"$":"row"}}`},
		orisun.TypeDefinedEventType:     {`{"type":"$T","fields":{}}`, `{"type":"T","fields":{"$x":{"is":"text"}}}`, `{"type":"T","fields":{"a":{"fields":{"$x":{"is":"text"}}}}}`},
		orisun.ViewDefinedEventType: {
			`{"view":"$v","key":["k"],"on":{"A":{"rows":{"k":{"$":"event.k"}},"set":{"x":1}}}}`,
			`{"view":"v","key":["$k"],"on":{"A":{"rows":{"$k":{"$":"event.k"}},"set":{"x":1}}}}`,
			`{"view":"v","key":["k"],"on":{"A":{"rows":{"k":{"$":"event.k"}},"set":{"$x":1}}}}`,
			`{"view":"v","key":["k"],"on":{"$Later":{"rows":{"k":{"$":"event.k"}},"set":{"x":1}}}}`,
		},
		orisun.ReactionDefinedEventType: {`{"reaction":"$r","for":"v","save":{"__eventType":"A"}}`, `{"reaction":"r","for":"v","save":{"__eventType":"A","$x":1}}`},
	} {
		for _, definition := range definitions {
			_, err := ParseNewChange(eventType, definition)
			require.Error(t, err, definition)
		}
	}
	// Events can have such fields, and definitions can read them.
	_, err := ParseNewChange(DefinedEventType, `{"rule":"r","on":"A","require":[{"a":{"$equal":[{"$":"event.$x"},1]}}]}`)
	require.NoError(t, err)
	// Orisun itself uses such names, so a log can hold them.
	_, err = ParseChange(DefinedEventType, `{"rule":"$r","on":"A","require":[{"a":true}]}`)
	require.NoError(t, err)
}
