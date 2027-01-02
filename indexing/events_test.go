package indexing

import (
	"testing"

	"github.com/OrisunLabs/Orisun/orisun"
	"github.com/OrisunLabs/Orisun/rules"
	"github.com/stretchr/testify/require"
)

func TestDefinitionRoundTrip(t *testing.T) {
	want, err := NewDefinition("open_orders",
		[]orisun.BoundaryIndexField{{JsonKey: "customer_id"}, {JsonKey: "amount", ValueType: "numeric"}},
		[]orisun.BoundaryIndexCondition{{Key: "status", Operator: "=", Value: "it's open"}, {Key: "amount", Operator: ">=", Value: "10"}}, "OR")
	require.NoError(t, err)
	event, err := want.Event()
	require.NoError(t, err)
	require.Equal(t, orisun.IndexDefinedEventType, event.EventType)
	require.JSONEq(t, `{"index":"open_orders","fields":[{"key":"customer_id","type":"text"},{"key":"amount","type":"numeric"}],
		"conditions":[{"key":"status","operator":"=","value":"it's open"},{"key":"amount","operator":">=","value":"10"}],"combinator":"OR"}`, event.DataJSON)
	got, err := ParseDefinition(event.DataJSON)
	require.NoError(t, err)
	require.True(t, want.Equal(got))
}

func TestEquivalentDefinitionsAreEqual(t *testing.T) {
	parse := func(data string) Definition {
		definition, err := ParseDefinition(data)
		require.NoError(t, err)
		return definition
	}
	short := parse(`{"index":"i","fields":[{"key":"a"}],"conditions":[{"key":"b","operator":"=","value":"1"}]}`)
	require.True(t, short.Equal(parse(`{"combinator":"OR","index":"i","fields":[{"type":"text","key":"a"}],"conditions":[{"key":"b","operator":"=","value":"1"}]}`)))
	for _, other := range []string{
		`{"index":"j","fields":[{"key":"a"}],"conditions":[{"key":"b","operator":"=","value":"1"}]}`,
		`{"index":"i","fields":[{"key":"a","type":"numeric"}],"conditions":[{"key":"b","operator":"=","value":"1"}]}`,
		`{"index":"i","fields":[{"key":"a"}]}`,
	} {
		require.False(t, short.Equal(parse(other)), other)
	}
}

func TestUnusableDefinitions(t *testing.T) {
	for data, reason := range map[string]string{
		`{`:                                  "",
		`[]`:                                 "",
		`{"fields":[{"key":"a"}]}`:           "index is required",
		`{"index":"i"}`:                      "at least one field",
		`{"index":"i","fields":[{}]}`:        "no key",
		`{"index":5,"fields":[{"key":"a"}]}`: "",
		`{"index":"i","fields":[{"key":"a","type":"money"}]}`:                                 `unknown type "money"`,
		`{"index":"i","fields":[{"key":"a"}],"condition":[]}`:                                 "condition",
		`{"index":"i","fields":[{"key":"a"}],"conditions":[{"key":"b","operator":"; DROP"}]}`: "unknown operator",
		`{"index":"i","fields":[{"key":"a"}],"combinator":"XOR"}`:                             "AND or OR",
	} {
		_, err := ParseDefinition(data)
		require.ErrorContains(t, err, reason, data)
	}
}

func TestRulesAndStates(t *testing.T) {
	batch, err := Rules()
	require.NoError(t, err)
	judged := make(map[string]bool)
	for _, event := range batch {
		rule, err := rules.Parse(event.DataJSON)
		require.NoError(t, err)
		judged[rule.On()] = true
	}
	for _, eventType := range eventTypes {
		require.True(t, judged[eventType], "%s has no rule", eventType)
		require.True(t, orisun.IsSystemEventType(eventType))
		state, exists, err := State(eventType)
		require.NoError(t, err)
		require.Equal(t, exists, state != "")
	}
	_, _, err = State("OrderPlaced")
	require.Error(t, err)
}
