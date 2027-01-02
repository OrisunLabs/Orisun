package rules

import (
	"maps"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/OrisunLabs/Orisun/orisun"
	"github.com/goccy/go-json"
	"github.com/stretchr/testify/require"
)

// TestEveryPartHasASample keeps the samples and the reference page complete.
// Definitions stay in logs for good, so a part without a sample could change its
// meaning unnoticed. Package storagecontract runs the samples on each storage.
func TestEveryPartHasASample(t *testing.T) {
	var samples []any
	for _, name := range []string{"expressions", "forms", "applications"} {
		content, err := os.ReadFile("../internal/storagecontract/definitions/" + name + ".json")
		require.NoError(t, err)
		var sample any
		require.NoError(t, json.Unmarshal(content, &sample))
		samples = append(samples, sample)
	}
	page, err := os.ReadFile("../docs/docs/concepts/definition-format.md")
	require.NoError(t, err)

	keys := make(map[string]bool)   // of all objects
	fields := make(map[string]bool) // of each definition, such as "$RuleDefined.on"
	rounded, formed := make(map[string]bool), make(map[string]bool)
	var visit func(any)
	visit = func(sample any) {
		switch sample := sample.(type) {
		case []any:
			for _, item := range sample {
				visit(item)
			}
		case map[string]any:
			eventType, _ := sample[eventTypeKey].(string)
			for key, value := range sample {
				keys[key] = true
				fields[eventType+"."+key] = true
				visit(value)
			}
			if operands, ok := sample[opRound].([]any); ok {
				how, _ := operands[2].(string)
				rounded[how] = true
			}
			for _, is := range []string{formOneOf, formList, formMap, formObject} {
				if sample[is] != nil {
					formed[is] = true
					for _, detail := range formDetails[is] {
						formed[is+"."+detail] = formed[is+"."+detail] || sample[detail] != nil
					}
				}
			}
			if is, ok := sample["is"].(string); ok {
				formed[is] = true
				for _, detail := range formDetails[is] {
					formed[is+"."+detail] = formed[is+"."+detail] || sample[detail] != nil
				}
			}
		}
	}
	for _, sample := range samples {
		visit(sample)
	}

	operators := append(slices.Collect(maps.Keys(operations)), slices.Collect(maps.Keys(comparisons))...)
	operators = append(operators, reference, opLet, opFold, opIf, opAny, opAll, opNot, opDefault, opEqual, opSum, opGet, opCall, opNewID, opRound, opQuote, opUnquote, wholeKey)
	for _, operator := range operators {
		require.True(t, keys[operator], "no sample uses %s", operator)
		require.True(t, strings.Contains(string(page), `"`+operator+`":`) || strings.Contains(string(page), "`"+operator+"`"), "the page leaves out %s", operator)
	}
	for how := range roundings {
		require.True(t, rounded[how], "no sample rounds %s", how)
		require.Contains(t, string(page), `"`+how+`"`)
	}
	for is, details := range formDetails {
		require.True(t, formed[is], "no sample has the form %s", is)
		require.Contains(t, string(page), `"`+is+`"`)
		for _, detail := range details {
			require.True(t, formed[is+"."+detail], "no sample has %s with %s", is, detail)
			require.Contains(t, string(page), "`"+detail+"`")
		}
	}
	require.True(t, keys["optional"])

	// The fields that the parsers know.
	for eventType, known := range map[string][]string{
		DefinedEventType:                {"rule", "on", "id", "each", "find", "let", "when", "require", "record", "takes_over"},
		orisun.FunctionDefinedEventType: {"function", "of", "is"},
		orisun.TypeDefinedEventType:     {"type", "fields", "require"},
		orisun.ViewDefinedEventType:     {"view", "key", "indexes", "on", "derive"},
		orisun.ReactionDefinedEventType: {"reaction", "for", "due", "time_zone", "save", "to", "then"},
		RetiredEventType:                {"rule"},
		orisun.FunctionRetiredEventType: {"function"},
		orisun.TypeRetiredEventType:     {"type"},
		orisun.ViewRetiredEventType:     {"view"},
		orisun.ReactionRetiredEventType: {"reaction"},
		orisun.IndexDefinedEventType:    {"index", "fields", "conditions", "combinator"},
	} {
		for _, field := range known {
			require.True(t, fields[eventType+"."+field], "no sample of %s has %s", eventType, field)
			if eventType != orisun.IndexDefinedEventType {
				require.Contains(t, string(page), "`"+field+"`", eventType)
			}
		}
	}
	for _, field := range []string{"rows", "set", "remove", "by"} {
		require.True(t, keys[field], "no sample has %s", field)
		require.Contains(t, string(page), "`"+field+"`")
	}
}
