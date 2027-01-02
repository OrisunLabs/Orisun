package sqlite

import (
	"context"
	"fmt"
	"math/rand"
	"strings"
	"testing"
	"time"

	"github.com/OrisunLabs/Orisun/internal/statuscode"
	eventstore "github.com/OrisunLabs/Orisun/orisun"
	"github.com/OrisunLabs/Orisun/rules"
	"github.com/stretchr/testify/require"
)

func (h ruleHarness) dryRun(definition string, limit int) rules.DryRunResult {
	h.Helper()
	getter := NewSqliteGetEvents(map[string]*BoundaryPools{gcBoundary: h.pool}, h.saver.logger)
	result, err := getter.DryRunRule(h.Context(), gcBoundary, definition, limit)
	require.NoError(h, err)
	return result
}

func TestDryRunThenEnable(t *testing.T) {
	h := newRuleHarness(t)
	require.Zero(t, h.dryRun(usernameRule, 10).Evaluated)
	h.accept(registered("ada"), registered("bob")) // positions 1, 2
	h.accept(registered("ada"))                    // 3 breaks the rule
	h.accept(deregistered("ada"), registered("ada"))
	h.accept(registered("ada")) // 6 breaks the rule

	result := h.dryRun(usernameRule, 1)
	require.Equal(t, 5, result.Evaluated)
	require.Equal(t, 2, result.Rejected, "every violation is counted")
	require.Len(t, result.Violations, 1, "only the requested number is returned")
	require.EqualValues(t, 3, result.Violations[0].Position.PreparePosition)
	require.Contains(t, result.Violations[0].Reason, "position (2, 1)")

	require.EqualValues(t, 6, h.count(), "a dry run stores nothing")
	h.accept(registered("ada")) // and enables nothing
	h.accept(defineRule(usernameRule))
	h.violates(h.save(registered("ada")))
}

func TestDryRunErrors(t *testing.T) {
	h := newRuleHarness(t)
	h.accept(registered("ada"))
	getter := NewSqliteGetEvents(map[string]*BoundaryPools{gcBoundary: h.pool}, h.saver.logger)
	cancelled, cancel := context.WithCancel(t.Context())
	cancel()
	for _, tc := range []struct {
		ctx            context.Context
		boundary, rule string
		limit          int
		code           statuscode.Code
	}{
		{t.Context(), gcBoundary, `{"rule":"r"}`, 1, statuscode.InvalidArgument},
		{t.Context(), "missing", usernameRule, 1, statuscode.InvalidArgument},
		{t.Context(), gcBoundary, usernameRule, -1, statuscode.InvalidArgument},
		{cancelled, gcBoundary, usernameRule, 1, statuscode.Canceled},
	} {
		_, err := getter.DryRunRule(tc.ctx, tc.boundary, tc.rule, tc.limit)
		require.Equal(t, tc.code, statuscode.CodeOf(err), "%v", err)
	}
}

// A dry run promises what enabling the rule would have done. Compare it with
// the commit path's own verdict, taken just before each event was stored.
func TestDryRunMatchesCommitPath(t *testing.T) {
	definitions := []string{
		`{"rule":"r","on":"A","find":{"found":[{"__eventType":"A","x":{"$":"event.x"}},{"__eventType":"B","x":{"$":"event.x"}}]},"require":[{"allowed":{"$not":{"$equal":[{"$":"found.__eventType"},"A"]}}}]}`,
		`{"rule":"r","on":"A","find":{"found":[{"__eventType":"A","x":{"$":"event.x"}},{"__eventType":"B","x":{"$":"event.x"}}]},"require":[{"allowed":{"$equal":[{"$":"found.__eventType"},"B"]}}]}`,
		// No literals: every event can matter.
		`{"rule":"r","on":"A","find":{"found":[{"x":{"$":"event.x"}}]},"require":[{"allowed":{"$not":{"$any":[{"$equal":[{"$":"found.y"},{"$":"event.y"}]},{"$equal":[{"$":"found.y"},"1"]}]}}}]}`,
		// One stored field compared with two references.
		`{"rule":"r","on":"B","find":{"found":[{"x":{"$":"event.x"}},{"y":{"$":"event.x"}}]},"require":[{"allowed":{"$equal":[{"$":"found.x"},{"$":"event.y"}]}}]}`,
		// Several references, where joined values could be confused.
		`{"rule":"r","on":"A","find":{"found":[{"x":{"$":"event.x"},"y":{"$":"event.y"}}]},"require":[{"allowed":{"$not":{"$any":[{"$equal":[{"$":"found.__eventType"},"B"]},{"$equal":[{"$":"found.__eventType"},"C"]}]}}}]}`,
		// Rule events carry an "on" field, but only the second rule names their type.
		`{"rule":"r","on":"A","find":{"found":[{"on":"Z"},{"x":{"$":"event.x"}}]},"require":[{"allowed":{"$not":{"$any":[{"$equal":[{"$":"found.on"},"Z"]},{"$equal":[{"$":"found.x"},"1"]}]}}}]}`,
		`{"rule":"r","on":"A","find":{"found":[{"__eventType":"$RuleDefined","on":"Z"},{"x":{"$":"event.x"}}]},"require":[{"allowed":{"$not":{"$any":[{"$equal":[{"$":"found.on"},"Z"]},{"$equal":[{"$":"found.x"},"1"]}]}}}]}`,
		// Lookups that depend on each other, and a rule that is often skipped.
		`{"rule":"r","on":"A","find":{"last":[{"x":{"$":"first.y"}},{"__eventType":"C","y":{"$":"event.y"}}],"first":[{"__eventType":"B","x":{"$":"event.x"}}]},"when":{"$not":{"$equal":[{"$":"first.y"},"1"]}},"require":[{"allowed":{"$not":{"$equal":[{"$":"last.__eventType"},"B"]}}}]}`,
		// Limits, whose latest match is not found by its values alone.
		`{"rule":"r","on":"A","find":{"found":[{"__eventType":"B","x":{"$at_most":{"$default":[{"$":"event.n"},50]}}},{"__eventType":"C","y":{"$":"event.y"},"n":{"$at_least":7,"$at_most":{"$":"event.n"}}}]},"require":[{"allowed":{"$not":{"$any":[{"$equal":[{"$":"found.x"},{"$":"event.x"}]},{"$equal":[{"$":"found.n"},9]}]}}}]}`,
		// Named steps, some of which lookups need, and a whole event as a value.
		`{"rule":"r","on":"A","let":{"wanted":{"$if":[{"$equal":[{"$":"event.y"},true]},"11",{"$default":[{"$":"event.x"},1]}]},"text":{"$default":[{"$get":[{"$":"found"},"y"]},"none"]}},
		  "find":{"found":[{"x":{"$":"wanted"}}]},"when":{"$not":{"$equal":[{"$":"text"},"none"]}},"require":[{"allowed":{"$not":{"$equal":[{"$":"text"},{"$":"event.y"}]}}}]}`,
		// Literals only.
		`{"rule":"r","on":"C","find":{"found":[{"x":1},{"y":true}]},"require":[{"allowed":{"$not":{"$equal":[{"$":"found.__eventType"},"A"]}}}]}`,
	}
	values := []string{`1`, `"1"`, `11`, `"1:1"`, `""`, `true`, `"true"`, `1.0`, `1e2`, `100`, `"100.0"`, `null`, `{"a":1}`, `"é"`, `"\u00e9"`}
	for i, definition := range definitions {
		t.Run(fmt.Sprint(i), func(t *testing.T) {
			h := newRuleHarness(t)
			change, err := rules.ParseChange(rules.DefinedEventType, definition)
			require.NoError(t, err)
			active := (*rules.Set)(nil).With(change)
			rng := rand.New(rand.NewSource(int64(i)))
			var want rules.DryRunResult
			for position := int64(1); position <= 400; position++ {
				data := ""
				for _, field := range []string{"x", "y", "x"} {
					// The second x is rare: a repeated field is a violation.
					chance := 10
					if field == "x" && data != "" {
						chance = 1
					}
					if rng.Intn(11) < chance {
						if data != "" {
							data += ","
						}
						data += fmt.Sprintf(`%q:%s`, field, values[rng.Intn(len(values))])
					}
				}
				if rng.Intn(4) > 0 {
					data = strings.TrimPrefix(data+`,"n":`+[]string{"3", "7", "9", "11", "100", `"9"`}[rng.Intn(6)], ",")
				}
				event := ruleEvent([]string{"A", "B", "C"}[rng.Intn(3)], "{"+data+"}")
				if rng.Intn(20) == 0 {
					event = defineRule(`{"rule":"idle","on":"Z","find":{"found":[{"a":"1"}]},"require":[{"allowed":{"$not":{"$equal":[{"$":"found.b"},"2"]}}}]}`)
				}
				row := prepareEventRow(event)
				conn, err := h.pool.Write.Take(t.Context())
				require.NoError(t, err)
				_, verdict := active.Answer([]rules.Request{{EventType: row.eventType, Data: row.data}}, storedTime(time.Now()), findForRules(conn))
				h.pool.Write.Put(conn)
				if len(active.For(event.EventType)) > 0 {
					want.Evaluated++
				}
				if verdict != nil {
					require.Equal(t, statuscode.FailedPrecondition, statuscode.CodeOf(verdict))
					want.Rejected++
					want.Violations = append(want.Violations, rules.Violation{
						Position: eventstore.Position{CommitPosition: position, PreparePosition: position}, Reason: verdict.Error(),
					})
				}
				h.accept(event)
			}
			require.Positive(t, want.Rejected)
			require.Less(t, want.Rejected, want.Evaluated)
			got := h.dryRun(definition, 1000)
			got.MissingIndexes, got.UnseenFields = nil, nil // covered elsewhere
			require.Equal(t, want, got)
		})
	}
}

func BenchmarkSqlite_DryRunRule(b *testing.B) {
	const events = 100_000
	saver, getter, _, teardown := setupBenchmarkPools(b)
	defer teardown()
	for start := 0; start < events; start += 1000 {
		batch := make(eventstore.PreparedEventBatch, 1000)
		for i := range batch {
			batch[i] = registered(fmt.Sprintf("user-%d", (start+i)%(events-100)))
		}
		_, _, err := saver.SavePrepared(b.Context(), batch, benchBoundary, nil)
		require.NoError(b, err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		result, err := getter.DryRunRule(b.Context(), benchBoundary, usernameRule, 10)
		require.NoError(b, err)
		require.Equal(b, 100, result.Rejected)
	}
}
