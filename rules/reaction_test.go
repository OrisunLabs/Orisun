package rules

import (
	"fmt"
	"testing"
	"time"

	"github.com/OrisunLabs/Orisun/internal/statuscode"
	"github.com/OrisunLabs/Orisun/orisun"
	"github.com/stretchr/testify/require"
)

const (
	dueView = `{"view":"work","key":["id"],"indexes":[["due"],["at.day"]],"on":{"Added":{"rows":{"id":{"$":"event.id"}},
	  "set":{"due":{"$":"event.due"},"at.day":{"$":"event.day"},"n":{"$":"event.n"}}}}}`
	dueRule = `{"rule":"do","on":"Do","id":"id"}`
)

func proposed(t *testing.T, definitions ...[2]string) (set *Set, err error) {
	t.Helper()
	for _, definition := range definitions {
		if set, err = set.Propose(definition[0], definition[1]); err != nil {
			return nil, err
		}
	}
	return set, nil
}

func TestReactionRefusals(t *testing.T) {
	for data, why := range map[string]string{
		`{`:                             `not valid JSON`,
		`{}`:                            `reaction, for, and save are required`,
		`{"reaction":"r","for":"work"}`: `reaction, for, and save are required`,
		`{"reaction":"r","for":"work","every":"day","save":{"__eventType":"Do"}}`:                                           `unknown field "every"`,
		`{"reaction":"r","for":"work","due":{"$":"row.due"},"save":{"__eventType":"Do"}}`:                                   `due: `,
		`{"reaction":"r","for":"work","time_zone":"UTC","save":{"__eventType":"Do"}}`:                                       `time_zone has no meaning without due`,
		`{"reaction":"r","for":"work","due":"due","time_zone":"Mars","save":{"__eventType":"Do"}}`:                          `time_zone: `,
		`{"reaction":"r","for":"work","save":{"id":1}}`:                                                                     `save: `,
		`{"reaction":"r","for":"work","save":{"__eventType":"Do","id":{"$new_id":"uuid"}}}`:                                 `would make every attempt a new request`,
		`{"reaction":"r","for":"work","save":{"__eventType":"Do","id":{"$":"event.id"}}}`:                                   `unknown name "event"`,
		`{"reaction":"r","for":"work","save":{"__eventType":"Do","id":{"$default":[{"$":"found.id"},"none"]}}}`:             `unknown name "found"`,
		`{"reaction":"r","for":"work","save":{"__eventType":"Do"},"to":"other"}`:                                            `to and then need each other`,
		`{"reaction":"r","for":"work","save":{"__eventType":"Do"},"then":{"__eventType":"Done"}}`:                           `to and then need each other`,
		`{"reaction":"r","for":"work","save":{"__eventType":"Do"},"to":"a b","then":{"__eventType":"Done"}}`:                `to: `,
		`{"reaction":"r","for":"work","save":{"__eventType":"Do"},"to":"b","then":{"__eventType":"D","x":{"$":"event.x"}}}`: `then: field "x": unknown name "event"`,
	} {
		_, err := ParseReaction(data)
		require.ErrorContains(t, err, why, data)
	}
}

func TestReactionDependsOnOtherDefinitions(t *testing.T) {
	view := [2]string{orisun.ViewDefinedEventType, dueView}
	rule := [2]string{DefinedEventType, dueRule}
	reaction := [2]string{orisun.ReactionDefinedEventType, `{"reaction":"r","for":"work","due":"at.day","save":{"__eventType":"Do","id":{"$":"row.id"}}}`}
	set, err := proposed(t, view, rule, reaction)
	require.NoError(t, err)
	require.Equal(t, "r", set.Reaction("r").Name())

	for name, definitions := range map[string][][2]string{
		`view "work" is not defined`:          {rule, reaction},
		`a rule on Do with an id is required`: {view, reaction},
		`is the id of Do, and has to come from the row`: {view, rule,
			{orisun.ReactionDefinedEventType, `{"reaction":"r","for":"work","save":{"__eventType":"Do","id":"always"}}`}},
		`needs an index that starts with "n"`: {view, rule,
			{orisun.ReactionDefinedEventType, `{"reaction":"r","for":"work","due":"n","save":{"__eventType":"Do","id":{"$":"row.id"}}}`}},
	} {
		_, err := proposed(t, definitions...)
		require.Equal(t, statuscode.FailedPrecondition, statuscode.CodeOf(err), "%v", err)
		require.ErrorContains(t, err, name)
	}
	retired := [2]string{orisun.ReactionRetiredEventType, `{"reaction":"r"}`}
	for _, needed := range [][2]string{{RetiredEventType, `{"rule":"do"}`}, {orisun.ViewRetiredEventType, `{"view":"work"}`}} {
		_, err := set.Propose(needed[0], needed[1])
		require.Equal(t, statuscode.FailedPrecondition, statuscode.CodeOf(err), "%v", err)
		without, err := set.Propose(retired[0], retired[1])
		require.NoError(t, err)
		_, err = without.Propose(needed[0], needed[1])
		require.NoError(t, err)
	}
}

func TestReactionDueAt(t *testing.T) {
	reaction := func(zone string) *Reaction {
		r, err := ParseReaction(fmt.Sprintf(`{"reaction":"r","for":"work","due":"at.day","time_zone":%q,"save":{"__eventType":"Do","id":{"$":"row.id"}}}`, zone))
		require.NoError(t, err)
		return r
	}
	for _, c := range []struct{ zone, day, want string }{
		{"UTC", `"2026-03-01"`, "2026-03-01T00:00:00Z"},
		{"Africa/Lagos", `"2026-03-01"`, "2026-02-28T23:00:00Z"},
		{"America/New_York", `"2026-07-01"`, "2026-07-01T04:00:00Z"},
		{"Africa/Lagos", `"2026-03-01T10:00:00+05:00"`, "2026-03-01T05:00:00Z"},
		{"UTC", `"soon"`, ""}, {"UTC", `20260301`, ""}, {"UTC", `null`, ""}, {"UTC", `"2026-02-30"`, ""},
	} {
		at, ok := reaction(c.zone).DueAt(`{"id":"a","at.day":` + c.day + `}`)
		require.Equal(t, c.want != "", ok, c.day)
		if ok {
			require.Equal(t, c.want, at.UTC().Format(time.RFC3339))
			// A row is due exactly when the limits of that time include it.
			for _, step := range []time.Duration{-time.Second, 0, time.Second} {
				date, moment, err := reaction(c.zone).Limits(at.Add(step))
				require.NoError(t, err)
				if day := c.day[1 : len(c.day)-1]; len(day) == len(time.DateOnly) {
					require.Equal(t, step >= 0, day <= date, "%s %s", c.day, step)
				} else {
					limit, err := time.Parse(time.RFC3339Nano, moment)
					require.NoError(t, err)
					require.Equal(t, step >= 0, !at.After(limit), "%s %s", c.day, step)
				}
			}
		}
	}
	_, ok := reaction("UTC").DueAt(`{"id":"a"}`)
	require.False(t, ok)
}

func TestReactionRequestIsAlwaysTheSame(t *testing.T) {
	set, err := proposed(t, [2]string{orisun.ViewDefinedEventType, dueView}, [2]string{DefinedEventType, dueRule},
		[2]string{orisun.FunctionDefinedEventType, `{"function":"twice","of":["n"],"is":{"$add":[{"$":"n"},{"$":"n"}]}}`},
		[2]string{orisun.ReactionDefinedEventType, `{"reaction":"r","for":"work","save":{"__eventType":"Do","id":{"$":"row.id"},"n":{"$call":["twice",{"$":"row.n"}]}}}`})
	require.NoError(t, err)
	for range 3 {
		request, err := set.Reaction("r").Request(set, `{"id":"a","n":"1.50"}`)
		require.NoError(t, err)
		require.Equal(t, "Do", request.EventType)
		require.JSONEq(t, `{"id":"a","n":"3.00"}`, request.Data)
	}
	_, err = set.Reaction("r").Request(set, `{"id":"a","n":"x"}`)
	require.Error(t, err)
}

// Each boundary has its own definitions, and the request has to fit those of the
// one that gets it.
func TestReactionToAnotherBoundary(t *testing.T) {
	const reaction = `{"reaction":"r","for":"work","to":"other","save":{"__eventType":"Do","id":{"$":"row.id"},"n":{"$":"row.n"}},"then":{"__eventType":"Sent","id":{"$":"row.id"}}}`
	here := [][2]string{{orisun.ViewDefinedEventType, dueView}, {DefinedEventType, `{"rule":"sent","on":"Sent","id":"id"}`}}
	sender, err := proposed(t, append(here, [2]string{orisun.ReactionDefinedEventType, reaction})...)
	require.NoError(t, err, "the other boundary is not known here")
	_, err = proposed(t, here[0], [2]string{orisun.ReactionDefinedEventType, reaction})
	require.ErrorContains(t, err, "then: a rule on Sent with an id is required")
	_, err = sender.Propose(RetiredEventType, `{"rule":"sent"}`)
	require.Equal(t, statuscode.FailedPrecondition, statuscode.CodeOf(err), "%v", err)

	r := sender.Reaction("r")
	require.Equal(t, "other", r.To())
	for why, definitions := range map[string][][2]string{
		"": {{DefinedEventType, dueRule}},
		"save: a rule on Do with an id is required":    {{DefinedEventType, `{"rule":"do","on":"Do","require":[{"x":{"$equal":[1,1]}}]}`}},
		`save: "other" is the id of Do`:                {{DefinedEventType, `{"rule":"do","on":"Do","id":"other"}`}},
		`save: Do is recorded by rule "x"`:             {{DefinedEventType, `{"rule":"x","on":"X","record":[{"__eventType":"Do"}]}`}},
		`save: Do: field "n": is not part of the type`: {{DefinedEventType, dueRule}, {orisun.TypeDefinedEventType, `{"type":"Do","fields":{"id":{"is":"text"}}}`}},
	} {
		receiver, err := proposed(t, definitions...)
		require.NoError(t, err)
		if err = receiver.Accepts(r); why == "" {
			require.NoError(t, err)
		} else {
			require.ErrorContains(t, err, why)
		}
	}
	then, err := r.Then(sender, `{"id":"a"}`)
	require.NoError(t, err)
	require.Equal(t, Request{EventType: "Sent", Data: `{"id":"a"}`}, then)
}

func TestRuleRecordsDefinitions(t *testing.T) {
	const record = `"record":[{"__eventType":"$RuleDefined","$fields":{"$":"event.definition"}}]`
	for data, why := range map[string]string{
		record: `takes_over has to name it`,
		record + `,"takes_over":["$RuleDefined","$RuleRetired"]`:                                                       `$RuleRetired is not a definition that the rule records`,
		record + `,"takes_over":["$RuleDefined","$RuleDefined"]`:                                                       `is repeated`,
		`"record":[{"__eventType":"Done"}],"takes_over":["Done"]`:                                                      `Done is not a definition`,
		`"record":[{"__eventType":"Done","$fields":{"$":"event"}}]`:                                                    `$fields is only for definitions`,
		`"record":[{"__eventType":"$IndexDefined"}]`:                                                                   `belong to Orisun`,
		`"record":[{"__eventType":"$RuleDefined","$fields":{"$":"event.a"},"rule":"x"}],"takes_over":["$RuleDefined"]`: `cannot be others`,
		`"record":[{"__eventType":"$RuleDefined","$fields":{"$":"other.a"}}],"takes_over":["$RuleDefined"]`:            `unknown name "other"`,
	} {
		_, err := Parse(`{"rule":"r","on":"Do",` + data + `}`)
		require.ErrorContains(t, err, why, data)
	}
	approve := `{"rule":"r","on":"Do",` + record + `,"takes_over":["$RuleDefined"]}`
	set, err := proposed(t, [2]string{DefinedEventType, approve})
	require.NoError(t, err)
	_, err = set.Propose(RetiredEventType, `{"rule":"r"}`)
	require.ErrorContains(t, err, "no rule would record $RuleDefined any more")
	_, err = set.Propose(DefinedEventType, `{"rule":"other","on":"$RuleDefined","require":[{"x":{"$equal":[1,1]}}]}`)
	require.ErrorContains(t, err, "cannot answer $RuleDefined")
}
