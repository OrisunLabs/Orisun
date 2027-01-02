package postgres

import (
	"context"
	"database/sql"
	"fmt"
	"math/rand"
	"strings"
	"testing"

	"github.com/OrisunLabs/Orisun/config"
	"github.com/OrisunLabs/Orisun/internal/statuscode"
	"github.com/OrisunLabs/Orisun/logging"
	"github.com/OrisunLabs/Orisun/orisun"
	"github.com/OrisunLabs/Orisun/rules"
	"github.com/stretchr/testify/require"
)

func dryRunTest(t *testing.T, getter *PostgresGetEvents, definition string, limit int) rules.DryRunResult {
	t.Helper()
	result, err := getter.DryRunRule(t.Context(), "test_boundary", definition, limit)
	require.NoError(t, err)
	return result
}

func clearTestEvents(t *testing.T, db *sql.DB) {
	t.Helper()
	_, err := db.Exec("TRUNCATE public.test_boundary_orisun_es_event, public.test_boundary_orisun_es_write CASCADE")
	require.NoError(t, err)
}

func TestPostgresDryRunThenEnable(t *testing.T) {
	_, saver, getter := newExecutionTest(t)
	require.Zero(t, dryRunTest(t, getter, usernameRule, 10).Evaluated)
	for _, event := range []orisun.PreparedEvent{
		registered("ada"), registered("bob"), registered("ada"), deregistered("ada"), registered("ada"), registered("ada"),
	} {
		require.NoError(t, saver.saveRuleTest(t, event))
	}
	result := dryRunTest(t, getter, usernameRule, 1)
	require.Equal(t, 5, result.Evaluated)
	require.Equal(t, 2, result.Rejected, "every violation is counted")
	require.Len(t, result.Violations, 1, "only the requested number is returned")
	require.EqualValues(t, 2, result.Violations[0].Position.PreparePosition)

	require.NoError(t, saver.saveRuleTest(t, registered("ada")), "a dry run enables nothing")
	require.Equal(t, 6, dryRunTest(t, getter, usernameRule, 0).Evaluated, "and stores nothing")
	require.NoError(t, saver.saveRuleTest(t, ruleTestEvent(rules.DefinedEventType, usernameRule)))
	requireViolation(t, saver.saveRuleTest(t, registered("ada")))

	cancelled, cancel := context.WithCancel(t.Context())
	cancel()
	for _, tc := range []struct {
		ctx            context.Context
		boundary, rule string
		limit          int
		code           statuscode.Code
	}{
		{t.Context(), "test_boundary", `{"rule":"r"}`, 1, statuscode.InvalidArgument},
		{t.Context(), "missing", usernameRule, 1, statuscode.InvalidArgument},
		{t.Context(), "test_boundary", usernameRule, -1, statuscode.InvalidArgument},
		{cancelled, "test_boundary", usernameRule, 1, statuscode.Canceled},
	} {
		_, err := getter.DryRunRule(tc.ctx, tc.boundary, tc.rule, tc.limit)
		require.Equal(t, tc.code, statuscode.CodeOf(err), "%v", err)
	}
}

// Everything a dry run needs from the database: chained lookups, the time of an
// event, lists, and ids.
func TestPostgresDryRunReadsRequests(t *testing.T) {
	_, saver, getter := newExecutionTest(t)
	forged := ruleTestEvent("Order", `{}`)
	forged.MetadataJSON = `{"$recorded_by":{"rule":"a"}}`
	require.Equal(t, statuscode.InvalidArgument, statuscode.CodeOf(saver.saveRuleTest(t, forged)))
	for _, event := range []orisun.PreparedEvent{
		ruleTestEvent("Shop", `{"shop":"s","region":"r"}`), ruleTestEvent("Region", `{"region":"r","limit":"3"}`),
		ruleTestEvent("Order", `{"order":1,"shop":"s","lines":[{"n":1},{"n":2}]}`),
		ruleTestEvent("Order", `{"order":2,"shop":"s","lines":[{"n":1},{"n":"3"}]}`),
		ruleTestEvent("Order", `{"order":"1","shop":"s","lines":[]}`),
		ruleTestEvent("Order", `{"order":3,"shop":"none","lines":[]}`),
	} {
		require.NoError(t, saver.saveRuleTest(t, event))
	}
	result := dryRunTest(t, getter, `{"rule":"order","on":"Order","id":"order","find":{
		"region":[{"__eventType":"Region","region":{"$":"shop.region"}}],"shop":[{"__eventType":"Shop","shop":{"$":"event.shop"}}]},
		"require":[{"within limit":{"$at_most":[{"$sum":"event.lines.n"},{"$":"region.limit"}]}},{"time is known":{"$not":{"$equal":[{"$":"region.__dateCreated"},""]}}}],
		"record":[{"__eventType":"Ordered","at":{"$":"event.__dateCreated"}}]}`, 10)
	require.Equal(t, 4, result.Evaluated)
	var reasons []string
	for _, violation := range result.Violations {
		reasons = append(reasons, violation.Reason)
	}
	require.Len(t, reasons, 3)
	require.Contains(t, reasons[0], `"within limit" does not hold`)
	require.Contains(t, reasons[1], `order "1" is already used`)
	require.Contains(t, reasons[2], `no earlier event matches "region"`)
	require.Empty(t, result.UnseenFields)
}

// A dry run promises what enabling the rule would have done. Compare it with
// the commit path: every event is first saved with the rule in force. If it is
// rejected, the rule is retired just long enough to store the event anyway.
func TestPostgresDryRunMatchesCommitPath(t *testing.T) {
	db, _, getter := newExecutionTest(t)
	values := []string{`1`, `"1"`, `11`, `"1:1"`, `""`, `true`, `"true"`, `1.0`, `100`, `"100.0"`, `null`, `{"a":1}`, `"é"`, `"\u00e9"`}
	for i, definition := range []string{
		`{"rule":"r","on":"A","find":{"found":[{"__eventType":"A","x":{"$":"event.x"}},{"__eventType":"B","x":{"$":"event.x"}}]},"require":[{"allowed":{"$not":{"$equal":[{"$":"found.__eventType"},"A"]}}}]}`,
		`{"rule":"r","on":"A","find":{"found":[{"__eventType":"A","x":{"$":"event.x"}},{"__eventType":"B","x":{"$":"event.x"}}]},"require":[{"allowed":{"$equal":[{"$":"found.__eventType"},"B"]}}]}`,
		// No literals: every event can matter.
		`{"rule":"r","on":"A","find":{"found":[{"x":{"$":"event.x"}}]},"require":[{"allowed":{"$not":{"$any":[{"$equal":[{"$":"found.y"},{"$":"event.y"}]},{"$equal":[{"$":"found.y"},"1"]}]}}}]}`,
		// One stored field compared with two references.
		`{"rule":"r","on":"B","find":{"found":[{"x":{"$":"event.x"}},{"y":{"$":"event.x"}}]},"require":[{"allowed":{"$equal":[{"$":"found.x"},{"$":"event.y"}]}}]}`,
		// Several references, where joined values could be confused.
		`{"rule":"r","on":"A","find":{"found":[{"x":{"$":"event.x"},"y":{"$":"event.y"}}]},"require":[{"allowed":{"$not":{"$any":[{"$equal":[{"$":"found.__eventType"},"B"]},{"$equal":[{"$":"found.__eventType"},"C"]}]}}}]}`,
		// Rule events carry an "on" field, but only the second rule names their type.
		`{"rule":"r","on":"A","find":{"found":[{"on":"A"},{"x":{"$":"event.x"}}]},"require":[{"allowed":{"$not":{"$any":[{"$equal":[{"$":"found.on"},"A"]},{"$equal":[{"$":"found.x"},"1"]}]}}}]}`,
		`{"rule":"r","on":"A","find":{"found":[{"__eventType":"$RuleDefined","on":"A"},{"x":{"$":"event.x"}}]},"require":[{"allowed":{"$not":{"$any":[{"$equal":[{"$":"found.on"},"A"]},{"$equal":[{"$":"found.x"},"1"]}]}}}]}`,
		// Limits, whose latest match is not found by its values alone.
		`{"rule":"r","on":"A","find":{"found":[{"__eventType":"B","x":{"$at_most":{"$default":[{"$":"event.n"},50]}}},{"__eventType":"C","y":{"$":"event.y"},"n":{"$at_least":7,"$at_most":{"$":"event.n"}}}]},"require":[{"allowed":{"$not":{"$any":[{"$equal":[{"$":"found.x"},{"$":"event.x"}]},{"$equal":[{"$":"found.n"},9]}]}}}]}`,
		// Named steps, some of which lookups need, and a whole event as a value.
		`{"rule":"r","on":"A","let":{"wanted":{"$if":[{"$equal":[{"$":"event.y"},true]},"11",{"$default":[{"$":"event.x"},1]}]},"text":{"$default":[{"$get":[{"$":"found"},"y"]},"none"]}},
		  "find":{"found":[{"x":{"$":"wanted"}}]},"when":{"$not":{"$equal":[{"$":"text"},"none"]}},"require":[{"allowed":{"$not":{"$equal":[{"$":"text"},{"$":"event.y"}]}}}]}`,
		// A function, which must be defined first.
		`{"rule":"r","on":"A","find":{"found":[{"__eventType":"B","n":{"$":"event.n"}}]},"require":[{"allowed":{"$less_than":[{"$call":["gap",{"$":"found.n"},{"$":"event.n"}]},5]}}]}`,
		// Literals only.
		`{"rule":"r","on":"C","find":{"found":[{"x":1},{"y":true}]},"require":[{"allowed":{"$not":{"$equal":[{"$":"found.__eventType"},"A"]}}}]}`,
	} {
		t.Run(fmt.Sprint(i), func(t *testing.T) {
			clearTestEvents(t, db)
			// A new saver: truncation is outside its view of the active rules.
			logger, err := logging.ZapLogger("error")
			require.NoError(t, err)
			saver := NewPostgresSaveEvents(t.Context(), db, logger, map[string]config.BoundaryToPostgresSchemaMapping{"test_boundary": {Boundary: "test_boundary", Schema: "public"}})
			defer saver.close()
			require.NoError(t, saver.saveRuleTest(t, ruleTestEvent(orisun.FunctionDefinedEventType,
				`{"function":"gap","of":["a","b"],"is":{"$let":{"by":{"$subtract":[{"$":"a"},{"$default":[{"$":"b"},0]}]}},"in":{"$max":[{"$":"by"},{"$subtract":[0,{"$":"by"}]}]}}}`)))
			define := ruleTestEvent(rules.DefinedEventType, definition)
			require.NoError(t, saver.saveRuleTest(t, define))
			rng := rand.New(rand.NewSource(int64(i)))
			var want rules.DryRunResult
			on := []string{"A", "A", "A", "B", "A", "A", "A", "A", "A", "A", "C"}[i]
			for range 200 {
				var fields []string
				for _, field := range []string{"x", "y"} {
					if rng.Intn(11) < 10 {
						fields = append(fields, fmt.Sprintf(`%q:%s`, field, values[rng.Intn(len(values))]))
					}
				}
				if rng.Intn(4) > 0 {
					fields = append(fields, `"n":`+[]string{"3", "7", "9", "11", "100", `"9"`}[rng.Intn(6)])
				}
				event := ruleTestEvent([]string{"A", "B", "C"}[rng.Intn(3)], "{"+strings.Join(fields, ",")+"}")
				if event.EventType == on {
					want.Evaluated++
				}
				verdict := saver.saveRuleTest(t, event)
				if verdict == nil {
					continue
				}
				require.Equal(t, statuscode.FailedPrecondition, statuscode.CodeOf(verdict))
				require.NoError(t, saver.saveRuleTest(t, ruleTestEvent(rules.RetiredEventType, `{"rule":"r"}`)))
				tx, id, err := saver.SavePrepared(t.Context(), orisun.PreparedEventBatch{event}, "test_boundary", nil)
				require.NoError(t, err)
				require.NoError(t, saver.saveRuleTest(t, define))
				var commit int64
				_, err = fmt.Sscan(tx, &commit)
				require.NoError(t, err)
				want.Rejected++
				want.Violations = append(want.Violations, rules.Violation{
					Position: orisun.Position{CommitPosition: commit, PreparePosition: id}, Reason: verdict.Error(),
				})
			}
			require.Positive(t, want.Rejected)
			got := dryRunTest(t, getter, definition, 1000)
			got.MissingIndexes, got.UnseenFields = nil, nil // covered elsewhere
			require.Equal(t, want, got)
		})
	}

}

func indexFields(keys ...string) (fields []orisun.BoundaryIndexField) {
	for _, key := range keys {
		fields = append(fields, orisun.BoundaryIndexField{JsonKey: key, ValueType: "text"})
	}
	return fields
}

// Advice reasons from index definitions. The pages that
// PostgreSQL reads must agree with it on a boundary large enough to matter, and following the
// advice must leave nothing to advise.
func TestPostgresIndexAdviceMatchesWork(t *testing.T) {
	db, saver, getter := newExecutionTest(t)
	logger, err := logging.ZapLogger("error")
	require.NoError(t, err)
	admin := NewPostgresAdminDB(db, logger, "public", "test_boundary", map[string]config.BoundaryToPostgresSchemaMapping{"test_boundary": {Boundary: "test_boundary", Schema: "public"}})
	for batch := range 10 {
		var events orisun.PreparedEventBatch
		for i := range 1000 {
			data := fmt.Sprintf(`{"username":"user-%d-%d","email":"e-%d","tier":"%d"}`, batch, i, i, i%3)
			events = append(events, ruleTestEvent("UserRegistered", data), ruleTestEvent("UserDeregistered", data))
		}
		require.NoError(t, saver.saveRuleTest(t, events...))
	}
	condition := func(key, operator, value string) orisun.BoundaryIndexCondition {
		return orisun.BoundaryIndexCondition{Key: key, Operator: operator, Value: value}
	}
	registeredOnly := condition("__eventType", "=", "UserRegistered")
	deregisteredOnly := condition("__eventType", "=", "UserDeregistered")
	type index struct {
		fields     []orisun.BoundaryIndexField
		conditions []orisun.BoundaryIndexCondition
		combinator string
	}
	advised := indexFields("username", "__eventType")
	for name, tc := range map[string]struct {
		indexes []index
		serves  bool
	}{
		"none":                         {nil, false},
		"advised":                      {[]index{{fields: advised}}, true},
		"plain":                        {[]index{{fields: indexFields("username")}}, true},
		"leading field":                {[]index{{fields: indexFields("username", "email")}}, true},
		"username not reachable":       {[]index{{fields: indexFields("email", "username")}}, false},
		"unusable value type":          {[]index{{fields: []orisun.BoundaryIndexField{{JsonKey: "tier", ValueType: "numeric"}, {JsonKey: "username", ValueType: "text"}}}}, false},
		"one event type only":          {[]index{{fields: indexFields("username"), conditions: []orisun.BoundaryIndexCondition{registeredOnly}}}, false},
		"one index for each type":      {[]index{{fields: indexFields("username"), conditions: []orisun.BoundaryIndexCondition{registeredOnly}}, {fields: indexFields("username"), conditions: []orisun.BoundaryIndexCondition{deregisteredOnly}}}, true},
		"either event type":            {[]index{{fields: indexFields("username"), conditions: []orisun.BoundaryIndexCondition{registeredOnly, deregisteredOnly}, combinator: "OR"}}, true},
		"condition the rule lacks":     {[]index{{fields: indexFields("username"), conditions: []orisun.BoundaryIndexCondition{condition("tier", "=", "1")}}}, false},
		"condition on the bound field": {[]index{{fields: indexFields("username"), conditions: []orisun.BoundaryIndexCondition{condition("username", "=", "user-1-1")}}}, false},
	} {
		t.Run(name, func(t *testing.T) {
			for i, index := range tc.indexes {
				name := fmt.Sprintf("candidate_%d", i)
				require.NoError(t, admin.CreateBoundaryIndex(t.Context(), "test_boundary", name, index.fields, index.conditions, index.combinator))
				defer func() { require.NoError(t, admin.DropBoundaryIndex(context.Background(), "test_boundary", name)) }()
			}
			_, err := db.Exec("ANALYZE public.test_boundary_orisun_es_event")
			require.NoError(t, err)

			missing := dryRunTest(t, getter, usernameRule, 0).MissingIndexes
			if tc.serves {
				require.Empty(t, missing)
			} else {
				require.Equal(t, [][]orisun.BoundaryIndexField{advised}, missing)
			}

			var criteria []compiledCriterion
			for _, eventType := range []string{"UserRegistered", "UserDeregistered"} {
				criterion, err := compileCriterion(map[string]any{"__eventType": eventType, "username": "user-3-7"})
				require.NoError(t, err)
				criteria = append(criteria, criterion)
			}
			// Count pages: PostgreSQL also lists a condition on an index that it
			// walks from end to end.
			var pages int
			for _, criterion := range criteria {
				var plan string
				require.NoError(t, db.QueryRow("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) SELECT global_id FROM public.test_boundary_orisun_es_event AS stored WHERE "+criterion.storedSQL+" ORDER BY global_id DESC LIMIT 1").Scan(&plan))
				var hit, read int
				require.NoError(t, db.QueryRow("SELECT ($1::jsonb #>> '{0,Plan,Shared Hit Blocks}')::int, ($1::jsonb #>> '{0,Plan,Shared Read Blocks}')::int", plan).Scan(&hit, &read))
				pages = max(pages, hit+read)
			}
			if tc.serves {
				require.Less(t, pages, 10, "a served lookup reads one path of the index")
			} else {
				require.Greater(t, pages, 50, "an unserved lookup scans")
			}
			t.Logf("pages read: %d", pages)
		})
	}
}

func BenchmarkPostgres_DryRunRule(b *testing.B) {
	db, cleanup := setupBenchmarkDB(b)
	defer cleanup()
	_, err := db.Exec(`INSERT INTO public.bench_boundary_orisun_es_event (global_id, transaction_id, event_type, date_created, metadata, data)
		SELECT g, g + 1, 'UserRegistered', '2026-01-01T00:00:00Z', '{}', jsonb_build_object('username', 'user-' || g % 99900) FROM generate_series(0, 99999) g`)
	require.NoError(b, err)
	logger, err := logging.ZapLogger("error")
	require.NoError(b, err)
	getter := NewPostgresGetEvents(db, logger, map[string]config.BoundaryToPostgresSchemaMapping{"bench_boundary": {Boundary: "bench_boundary", Schema: "public"}})
	b.ResetTimer()
	for range b.N {
		result, err := getter.DryRunRule(b.Context(), "bench_boundary", usernameRule, 10)
		require.NoError(b, err)
		require.Equal(b, 100, result.Rejected)
	}
}
