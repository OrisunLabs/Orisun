package postgres

import (
	"fmt"
	"math/rand"
	"strings"
	"testing"

	"github.com/OrisunLabs/Orisun/orisun"
	"github.com/goccy/go-json"
	"github.com/stretchr/testify/require"
)

func TestLatestEventsSQLMatchesSingleLookups(t *testing.T) {
	db, saver, _ := newExecutionTest(t)
	rng := rand.New(rand.NewSource(7))
	values := []string{"1", "2", "a", `it's`, `back\slash`, "", "é"}
	var events orisun.PreparedEventBatch
	for range 300 {
		events = append(events, ruleTestEvent([]string{"A", "B"}[rng.Intn(2)], fmt.Sprintf(`{"x":%q,"y":%q,"n":%d}`, values[rng.Intn(5)], values[rng.Intn(5)], rng.Intn(5))))
	}
	events = append(events, ruleTestEvent("$RuleDefined", `{"rule":"r","on":"Z","require":[{"x":{"$equal":[{"$":"event.x"},"1"]}}]}`))
	_, last, err := saver.SavePrepared(t.Context(), events, "test_boundary", nil)
	require.NoError(t, err)
	first := last - int64(len(events)) + 1

	table := postgresEventTable("public", "test_boundary")
	read := func(criteria []map[string]any) map[int]int64 {
		query, err := latestEventsSQL(table, criteria, nil)
		require.NoError(t, err)
		rows, err := db.Query(*query)
		require.NoError(t, err)
		defer rows.Close()
		found := map[int]int64{}
		for rows.Next() {
			var id int
			var commit, position int64
			var eventType, data, created string
			require.NoError(t, rows.Scan(&id, &commit, &position, &eventType, &data, &created))
			require.NotContains(t, found, id-1)
			found[id-1] = position
		}
		require.NoError(t, rows.Err())
		return found
	}
	matched := 0
	for range 40 {
		var criteria []map[string]any
		for range 1 + rng.Intn(30) {
			fields := map[string]any{}
			for _, key := range []string{"x", "y", "n", "rule", "__eventType", "__preparePosition"} {
				if rng.Intn(3) > 0 {
					continue
				}
				switch key {
				case "__eventType":
					fields[key] = []string{"A", "B", "C", "$RuleDefined"}[rng.Intn(4)]
				case "rule":
					fields[key] = "r"
				case "__preparePosition":
					fields[key] = fmt.Sprint(rng.Intn(300))
				default:
					fields[key] = values[rng.Intn(len(values))]
				}
			}
			if rng.Intn(6) == 0 {
				fields = orisun.EncodeCriterion([]orisun.ReadTag{{Key: "n", Operator: "gt", Value: "2"}, {Key: "x", Value: values[rng.Intn(5)]}})
			}
			if len(fields) > 0 {
				criteria = append(criteria, fields)
			}
		}
		if len(criteria) == 0 {
			continue
		}
		together := read(criteria)
		matched += len(together)
		for i, fields := range criteria {
			alone, found := read([]map[string]any{fields})[0]
			position, ok := together[i]
			require.Equal(t, found, ok, "%v", fields)
			require.Equal(t, alone, position, "%v", fields)
		}
	}
	require.Greater(t, matched, 100)

	// Limits differ between criteria, even between equal ones.
	var criteria []map[string]any
	var before []int64
	var want []int64
	for range 200 {
		fields := []map[string]any{{"__eventType": "A"}, {"__eventType": "A", "x": values[rng.Intn(5)]}, orisun.EncodeCriterion([]orisun.ReadTag{{Key: "n", Operator: "gt", Value: "2"}})}[rng.Intn(3)]
		limit := int64(rng.Intn(310))
		criteria, before = append(criteria, fields), append(before, limit)
		found := int64(-1)
		for i, event := range events {
			var data struct {
				X string
				N int
			}
			require.NoError(t, json.Unmarshal([]byte(event.DataJSON), &data))
			x, hasX := fields["x"]
			if position := first + int64(i); position < limit && !strings.HasPrefix(event.EventType, "$") &&
				(fields["__eventType"] == nil && data.N > 2 || event.EventType == "A" && fields["__eventType"] != nil && (!hasX || data.X == x)) {
				found = position
			}
		}
		want = append(want, found)
	}
	query, err := latestEventsSQL(table, criteria, before)
	require.NoError(t, err)
	rows, err := db.Query("SELECT id, global_id FROM (" + *query + ") AS found(id, tx, global_id, event_type, data, created)")
	require.NoError(t, err)
	defer rows.Close()
	got := make([]int64, len(want))
	for i := range got {
		got[i] = -1
	}
	for rows.Next() {
		var id int
		var position int64
		require.NoError(t, rows.Scan(&id, &position))
		got[id-1] = position
	}
	require.Equal(t, want, got)
}

// A partial index on the event type must serve lookups that share a subquery.
func TestLatestEventsSQLUsesPartialIndex(t *testing.T) {
	db, _, _ := newExecutionTest(t)
	_, err := db.Exec(`INSERT INTO public.test_boundary_orisun_es_event(transaction_id, global_id, write_id, event_type, data, date_created)
			SELECT g + 1, g, g, 'Opened', jsonb_build_object('account', g::TEXT), '2026-01-01T00:00:00Z' FROM generate_series(1000, 20000) AS g;
		CREATE INDEX partial ON public.test_boundary_orisun_es_event ((data ->> 'account'), global_id DESC) WHERE event_type = 'Opened';
		ANALYZE public.test_boundary_orisun_es_event`)
	require.NoError(t, err)
	var criteria []map[string]any
	for i := range 100 {
		criteria = append(criteria, map[string]any{"__eventType": "Opened", "account": fmt.Sprint(i)})
	}
	query, err := latestEventsSQL(postgresEventTable("public", "test_boundary"), criteria, nil)
	require.NoError(t, err)
	require.Equal(t, 1, strings.Count(*query, "FROM \"public\""))
	rows, err := db.Query("EXPLAIN " + *query)
	require.NoError(t, err)
	defer rows.Close()
	var plan strings.Builder
	for rows.Next() {
		var line string
		require.NoError(t, rows.Scan(&line))
		plan.WriteString(line + "\n")
	}
	require.Contains(t, plan.String(), "using partial")
}
