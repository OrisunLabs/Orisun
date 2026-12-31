package rules

import (
	"fmt"
	"math/rand"
	"strings"
	"testing"
	"time"

	"github.com/OrisunLabs/Orisun/orisun"
	"github.com/stretchr/testify/require"
)

// The index must answer as a plain backwards scan does, errors included.
func TestEventIndexMatchesScan(t *testing.T) {
	patterns := []pattern{
		{{key: "x"}}, {{key: eventTypeKey}, {key: "x"}}, {{key: "x"}, {key: "y"}}, {{key: eventTypeKey}},
	}
	values := []string{`1`, `"1"`, `"\u0031"`, `"a"`, `true`, `null`, `1.0`, `{"a":1}`, `"1:1"`, `""`}
	texts := []string{"1", "a", "true", "", "null", "1:1", `{"a":1}`, "A", "$RuleDefined"}
	rng := rand.New(rand.NewSource(20261231))
	outcomes := map[string]int{}
	for range 300 {
		var index eventIndex
		for range 40 {
			var fields []string
			for _, field := range []string{"x", "y", "x"} {
				if rng.Intn(4) > 0 && (len(fields) < 2 || rng.Intn(8) == 0) {
					fields = append(fields, fmt.Sprintf(`%q:%s`, field, values[rng.Intn(len(values))]))
				}
			}
			event, err := newRecord([]string{"A", "B", DefinedEventType}[rng.Intn(3)], now, "{"+strings.Join(fields, ",")+"}")
			require.NoError(t, err)
			index.add(event)

			var criteria []criterion
			for range 1 + rng.Intn(3) {
				c := criterion{terms: patterns[rng.Intn(len(patterns))]}
				for range c.terms {
					c.values = append(c.values, texts[rng.Intn(len(texts))])
				}
				criteria = append(criteria, c)
			}
			var want *record
			var wantErr error
			for i := len(index.events) - 1; i >= 0 && want == nil && wantErr == nil; i-- {
				for _, c := range criteria {
					matched, err := c.matches(index.events[i])
					if matched {
						want = index.events[i]
					}
					if matched || err != nil {
						wantErr = err
						break
					}
				}
			}
			latest, err := index.latest(criteria)
			require.Equal(t, wantErr, err)
			if want == nil {
				require.Equal(t, -1, latest)
			} else {
				require.Same(t, want, index.events[latest])
			}
			outcomes[fmt.Sprint(want != nil, wantErr != nil)]++
		}
	}
	require.Len(t, outcomes, 3)
	for _, count := range outcomes {
		require.Greater(t, count, 500, "%v", outcomes)
	}
}

// A save blocks other writers, so its cost must follow its size. Comparing every
// event with every other took many times this limit.
func TestLargeSaves(t *testing.T) {
	const size = 30_000
	requests, lines := make([]Request, size), make([]string, size)
	for i := range size {
		requests[i] = Request{EventType: "UserRegistered", Data: fmt.Sprintf(`{"username":"u%d"}`, i)}
		lines[i] = fmt.Sprintf(`{"account":"%d","amount":1}`, i)
	}
	journal := Request{EventType: "Post", Data: `{"lines":[` + strings.Join(lines, ",") + `]}`}
	start := time.Now()
	err := setOf(t, usernameRule).Check(requests, now, history{}.find)
	require.NoError(t, err)
	err = setOf(t, `{"rule":"r","on":"Post","each":{"line":{"in":"event.lines","by":"account"}},"find":{"account":[{"__eventType":"Opened","account":{"$":"line.account"}}]},
		"require":{"enough":{"$at_most":[{"$sum":"line.amount"},{"$":"account.balance"}]}}}`).Check([]Request{journal}, now, func([]orisun.ReadCriterion) (*FoundEvent, error) {
		return &FoundEvent{EventType: "Opened", Data: `{"balance":1}`}, nil
	})
	require.NoError(t, err)
	require.Less(t, time.Since(start), 5*time.Second)
	t.Log(time.Since(start))
}
