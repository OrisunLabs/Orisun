package main

import (
	"bytes"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestConvert(t *testing.T) {
	const source = "function double(n) = n * 2\n\nrule small on Number\n  require \"n < 10\": double(event.n) < 20\n"
	var events, text bytes.Buffer
	require.NoError(t, toJSON(strings.NewReader("# a comment\n"+source), &events))
	require.Equal(t, `{"event_type":"$FunctionDefined","data":{"function":"double","of":["n"],"is":{"$multiply":[{"$":"n"},2]}}}
{"event_type":"$RuleDefined","data":{"rule":"small","on":"Number","require":[{"n < 10":{"$less_than":[{"$call":["double",{"$":"event.n"}]},20]}}]}}
`, events.String())
	require.NoError(t, toText(&events, &text))
	require.Equal(t, source, text.String())

	require.ErrorContains(t, toJSON(strings.NewReader("rule x"), &events), "line 1")
	require.ErrorContains(t, toText(strings.NewReader(`{"event_type":"UserRegistered","data":{}}`), &text), "event 1")
	require.ErrorContains(t, toText(strings.NewReader(`{"event_type":"$RuleDefined"}`), &text), "event 1")
}
