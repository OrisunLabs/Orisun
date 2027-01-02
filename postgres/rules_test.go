package postgres

import (
	"fmt"
	"math/rand"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/OrisunLabs/Orisun/config"
	"github.com/OrisunLabs/Orisun/internal/statuscode"
	"github.com/OrisunLabs/Orisun/internal/storagecontract"
	"github.com/OrisunLabs/Orisun/logging"
	"github.com/OrisunLabs/Orisun/orisun"
	"github.com/OrisunLabs/Orisun/rules"
	"github.com/goccy/go-json"
	"github.com/stretchr/testify/require"
)

const usernameRule = `{"rule":"username-registered-once","on":"UserRegistered",
 "find":{"found":[{"__eventType":"UserRegistered","username":{"$":"event.username"}},
   {"__eventType":"UserDeregistered","username":{"$":"event.username"}}]},
 "require":[{"allowed":{"$not":{"$equal":[{"$":"found.__eventType"},"UserRegistered"]}}}]}`

const retireUsernameRule = `{"rule":"username-registered-once"}`

func ruleTestEvent(eventType, data string) orisun.PreparedEvent {
	return orisun.PreparedEvent{EventType: eventType, DataJSON: data, MetadataJSON: "{}"}
}
func registered(name string) orisun.PreparedEvent {
	return ruleTestEvent("UserRegistered", fmt.Sprintf(`{"username":%q}`, name))
}
func deregistered(name string) orisun.PreparedEvent {
	return ruleTestEvent("UserDeregistered", fmt.Sprintf(`{"username":%q}`, name))
}

func flushSaves(t *testing.T, saver *PostgresSaveEvents, saves ...orisun.PreparedEventBatch) []error {
	t.Helper()
	requests := make([]*postgresTestRequest, len(saves))
	for i, events := range saves {
		requests[i] = &postgresTestRequest{ctx: t.Context(), events: events}
	}
	outcomes, err := saver.executeTestBatch(t.Context(), "test_boundary", requests)
	require.NoError(t, err)
	errs := make([]error, len(outcomes))
	for i := range outcomes {
		errs[i] = outcomes[i].err
	}
	return errs
}

func requireViolation(t *testing.T, err error) {
	t.Helper()
	require.Equal(t, statuscode.FailedPrecondition, statuscode.CodeOf(err), "%v", err)
	require.ErrorContains(t, err, "username-registered-once")
}

func TestPostgresRulesWithinOneFlush(t *testing.T) {
	_, saver, _ := newExecutionTest(t)
	errs := flushSaves(t, saver,
		orisun.PreparedEventBatch{registered("ada")},
		// The rule does not judge the save that defines it.
		orisun.PreparedEventBatch{ruleTestEvent(rules.DefinedEventType, usernameRule), registered("ada")},
		orisun.PreparedEventBatch{registered("ada")},
		// Rejected as a whole, so bob stays free.
		orisun.PreparedEventBatch{registered("bob"), registered("ada")},
		orisun.PreparedEventBatch{registered("bob")},
		orisun.PreparedEventBatch{registered("bob")},
		orisun.PreparedEventBatch{registered("eve"), deregistered("eve"), registered("eve")},
		orisun.PreparedEventBatch{registered("kim"), registered("kim")},
		orisun.PreparedEventBatch{ruleTestEvent("UserRegistered", `{}`)},
		orisun.PreparedEventBatch{ruleTestEvent(rules.RetiredEventType, retireUsernameRule)},
		orisun.PreparedEventBatch{registered("bob")},
	)
	for i, rejected := range []bool{false, false, true, true, false, true, false, true, true, false, false} {
		if rejected {
			requireViolation(t, errs[i])
		} else {
			require.NoError(t, errs[i], "save %d", i)
		}
	}
}

func TestPostgresApprovedRuleWithinOneFlush(t *testing.T) {
	nodes := newRuleNodes(t, 2)
	saves, refused := storagecontract.ApprovalFlush()
	for i, err := range flushSaves(t, nodes[0], saves...) {
		require.Equal(t, refused[i], err != nil, "save %d: %v", i, err)
	}
	for _, node := range nodes {
		require.ErrorContains(t, node.saveRuleTest(t, saves[0][0]), "callers cannot save this type")
	}
	// A definition that a rule records reaches the other nodes as well.
	require.NoError(t, nodes[0].saveRuleTest(t, storagecontract.ProposeChange("c3", "ada", "define", storagecontract.LimitRule(3))))
	require.NoError(t, nodes[1].saveRuleTest(t, storagecontract.Payment(4)))
	require.NoError(t, nodes[0].saveRuleTest(t, storagecontract.ApproveChange("c3", "bob")))
	for _, node := range nodes {
		require.ErrorContains(t, node.saveRuleTest(t, storagecontract.Payment(4)), "within the limit")
	}
}

// memoryLog is an independent model of the boundary: a plain list of events
// searched backwards, with no plans, arrays, or batches.
type memoryLog []struct {
	position orisun.Position
	fields   map[string]any
	data     string
}

func (l memoryLog) latest(criteria []orisun.ReadCriterion) (orisun.Position, error) {
	for i := len(l) - 1; i >= 0; i-- {
		for _, criterion := range criteria {
			matches, named := true, false
			for _, tag := range criterion.Tags {
				named = named || tag.Key == "__eventType" && (tag.Operator == "" || tag.Operator == "eq")
				value, ok := l[i].fields[tag.Key]
				matches = matches && ok && orisun.MatchTagValue(value, tag.Value, tag.Operator)
			}
			system := orisun.IsSystemEventType(l[i].fields["__eventType"].(string))
			if matches && (named || !system) {
				return l[i].position, nil
			}
		}
	}
	return orisun.NotExistsPosition(), nil
}

func (l memoryLog) find(criteria []orisun.ReadCriterion) (*rules.FoundEvent, error) {
	latest, err := l.latest(criteria)
	for _, event := range l {
		if err == nil && event.position == latest {
			return &rules.FoundEvent{Position: latest, EventType: event.fields["__eventType"].(string), Data: event.data}, nil
		}
	}
	return nil, err
}

func TestPostgresRulesMatchSerialModel(t *testing.T) {
	_, saver, _ := newExecutionTest(t)
	definitions := []string{
		`{"rule":"once","on":"A","find":{"found":[{"__eventType":"A","x":{"$":"event.x"}},{"__eventType":"B","x":{"$":"event.x"}}]},"require":[{"allowed":{"$not":{"$equal":[{"$":"found.__eventType"},"A"]}}}]}`,
		`{"rule":"after","on":"B","find":{"found":[{"__eventType":"A","x":{"$":"event.x"}},{"__eventType":"B","x":{"$":"event.x"}}]},"require":[{"allowed":{"$equal":[{"$":"found.__eventType"},"A"]}}]}`,
		`{"rule":"any","on":"C","find":{"found":[{"x":{"$":"event.x"}}]},"require":[{"allowed":{"$not":{"$any":[{"$equal":[{"$":"found.y"},{"$":"event.y"}]},{"$equal":[{"$":"found.y"},"1"]}]}}}]}`,
		`{"rule":"cross","on":"C","find":{"found":[{"x":{"$":"event.x"}},{"y":{"$":"event.x"}}]},"require":[{"allowed":{"$any":[{"$equal":[{"$":"found.x"},{"$":"event.y"}]},{"$equal":[{"$":"found.__eventType"},"A"]}]}}]}`,
		// Rule events carry an "on" field, but only the second rule names their type.
		`{"rule":"unnamed","on":"A","find":{"found":[{"on":"B"}]},"require":[{"allowed":{"$not":{"$equal":[{"$":"found.on"},"B"]}}}]}`,
		`{"rule":"named","on":"D","find":{"found":[{"__eventType":"$RuleDefined","on":"B"}]},"require":[{"allowed":{"$not":{"$equal":[{"$":"found.on"},"B"]}}}]}`,
		// Limits, and a function that can be missing or change.
		`{"rule":"limits","on":"D","find":{"found":[{"__eventType":"A","n":{"$at_most":{"$default":[{"$":"event.n"},8]}}},{"__eventType":"C","y":{"$":"event.y"},"n":{"$at_least":5}}]},"require":[{"allowed":{"$not":{"$equal":[{"$":"found.n"},9]}}}]}`,
		`{"rule":"calls","on":"B","let":{"limit":{"$call":["limit",{"$default":[{"$":"event.n"},1]}]}},"find":{"found":[{"__eventType":"D","n":{"$at_most":{"$":"limit"}}}]},"require":[{"allowed":{"$not":{"$equal":[{"$":"found.n"},{"$":"event.n"}]}}}]}`,
		// Reads within a field, whose repeated fields JSONB drops as well.
		`{"rule":"nested","on":"D","find":{"found":[{"__eventType":"D","x":{"$":"event.x"}}]},"require":[{"allowed":{"$not":{"$equal":[{"$default":[{"$":"found.o.a"},{"$":"event.n"}]},{"$sum":"event.o.b.c"}]}}}]}`,
		// Replaces an earlier rule of the same name.
		`{"rule":"once","on":"B","find":{"found":[{"y":{"$":"event.y"}}]},"require":[{"allowed":{"$not":{"$equal":[{"$":"found.__eventType"},"C"]}}}]}`,
	}
	functions := []string{
		`{"function":"limit","of":["n"],"is":{"$add":[{"$":"n"},1]}}`, `{"function":"limit","of":["n"],"is":{"$multiply":[{"$":"n"},2]}}`,
		`{"function":"limit","of":["n"],"is":{"$call":["other",{"$":"n"}]}}`, `{"function":"other","of":["n"],"is":{"$":"n"}}`,
	}
	values := []string{`1`, `"1"`, `11`, `true`, `"true"`, `1.0`, `null`, `"é"`, `"\u00e9"`, `"1:1"`}
	rng := rand.New(rand.NewSource(20261231))
	var log memoryLog
	var active *rules.Set
	next, counts := int64(0), map[statuscode.Code]int{}
	for flush := range 60 {
		var requests []*postgresTestRequest
		var want []error
		for range 1 + rng.Intn(24) {
			request := &postgresTestRequest{ctx: t.Context()}
			for range 1 + rng.Intn(4) {
				data := ""
				for _, field := range []string{"x", "y", "x"} {
					chance := 11
					if field == "x" && data != "" {
						chance = 1
					}
					if rng.Intn(12) < chance {
						if data != "" {
							data += ","
						}
						data += fmt.Sprintf(`%q:%s`, field, values[rng.Intn(len(values))])
					}
				}
				if rng.Intn(3) > 0 {
					data = strings.TrimPrefix(data+`,"n":`+[]string{"1", "3", "5", "9", "10", `"9"`}[max(rng.Intn(30)-24, rng.Intn(5))], ",")
				}
				if rng.Intn(3) > 0 {
					data = strings.TrimPrefix(data+`,"o":`+[]string{`{"a":3,"b":[{"c":3},{"c":0}]}`, `{"a":1,"a":3,"b":[{"c":3}]}`, `{"a":3e0,"b":[{"c":1}]}`, `{"b":[{"c":1,"c":3}]}`, `{"a":5,"b":[]}`}[rng.Intn(5)], ",")
				}
				event := ruleTestEvent([]string{"A", "B", "C", "D"}[rng.Intn(4)], "{"+data+"}")
				switch pick := rng.Intn(60); {
				case pick < 3:
					event = ruleTestEvent(rules.DefinedEventType, definitions[rng.Intn(len(definitions))])
				case pick == 3:
					event = ruleTestEvent(rules.RetiredEventType, fmt.Sprintf(`{"rule":%q}`, []string{"once", "after", "any", "cross", "named", "unnamed", "limits", "calls", "nested"}[rng.Intn(9)]))
				case pick < 6:
					event = ruleTestEvent(orisun.FunctionDefinedEventType, functions[rng.Intn(len(functions))])
				case pick == 6 && rng.Intn(3) == 0:
					event = ruleTestEvent(orisun.FunctionRetiredEventType, fmt.Sprintf(`{"function":%q}`, []string{"limit", "other"}[rng.Intn(2)]))
				}
				request.events = append(request.events, event)
			}

			// Observations share criteria with rules, and use operators that
			// follow a separate matching path in the database.
			var failure error
			if rng.Intn(3) == 0 {
				operator := []string{"eq", "gte"}[rng.Intn(2)]
				criteria := []orisun.ReadCriterion{{Tags: []orisun.ReadTag{{Key: "x", Value: "1", Operator: operator}, {Key: "__eventType", Value: "A"}}}}
				position, _ := log.latest(criteria)
				if rng.Intn(4) == 0 {
					position = orisun.Position{CommitPosition: 1 << 40, PreparePosition: 1 << 40}
					failure = statuscode.New(statuscode.AlreadyExists, "")
				}
				request.consistency = []orisun.ConsistencyCheck{{Criteria: criteria, Position: position}}
			}

			candidate, changes := log[:len(log):len(log)], []rules.Change(nil)
			commit := next + int64(len(request.events))
			var sent []rules.Request
			for i, event := range request.events {
				judged := rules.Request{EventType: event.EventType, Data: event.DataJSON}
				if rules.IsDefinition(event.EventType) {
					change, err := rules.ParseChange(event.EventType, event.DataJSON)
					require.NoError(t, err)
					changes = append(changes, change)
					judged.Change = &change
				}
				sent = append(sent, judged)
				decoder := json.NewDecoder(strings.NewReader(event.DataJSON))
				decoder.UseNumber()
				fields := map[string]any{}
				require.NoError(t, decoder.Decode(&fields))
				// JSONB keeps the last of repeated fields, and respells 3e0.
				stored, err := json.Marshal(fields)
				require.NoError(t, err)
				fields["__eventType"] = event.EventType
				candidate = append(candidate, struct {
					position orisun.Position
					fields   map[string]any
					data     string
				}{orisun.Position{CommitPosition: commit, PreparePosition: next + int64(i)}, fields, strings.ReplaceAll(string(stored), "3e0", "3")})
			}
			if failure == nil {
				_, failure = active.Answer(sent, "", log.find)
			}
			if failure == nil {
				log, next = candidate, commit
				if len(changes) > 0 {
					active = active.With(changes...)
				}
			}
			counts[statuscode.CodeOf(failure)]++
			requests, want = append(requests, request), append(want, failure)
		}
		outcomes, err := saver.executeTestBatch(t.Context(), "test_boundary", requests)
		require.NoError(t, err)
		for i, outcome := range outcomes {
			require.Equal(t, statuscode.CodeOf(want[i]), statuscode.CodeOf(outcome.err), "flush %d save %d: want %v, got %v", flush, i, want[i], outcome.err)
			if statuscode.CodeOf(want[i]) == statuscode.FailedPrecondition {
				require.EqualError(t, outcome.err, want[i].Error())
			}
		}
	}
	for _, code := range []statuscode.Code{statuscode.OK, statuscode.AlreadyExists, statuscode.FailedPrecondition} {
		require.Greater(t, counts[code], 20, "%v", counts)
	}
}

func newRuleNodes(t *testing.T, count int) []*PostgresSaveEvents {
	t.Helper()
	db, first, _ := newExecutionTest(t)
	logger, err := logging.ZapLogger("error")
	require.NoError(t, err)
	nodes := []*PostgresSaveEvents{first}
	for len(nodes) < count {
		node := NewPostgresSaveEvents(t.Context(), db, logger, map[string]config.BoundaryToPostgresSchemaMapping{
			"test_boundary": {Boundary: "test_boundary", Schema: "public"},
		})
		t.Cleanup(node.close)
		nodes = append(nodes, node)
	}
	return nodes
}

func (s *PostgresSaveEvents) saveRuleTest(t *testing.T, events ...orisun.PreparedEvent) error {
	_, _, err := s.SavePrepared(t.Context(), events, "test_boundary", nil)
	return err
}

func TestPostgresRuleChangeReachesEveryNode(t *testing.T) {
	nodes := newRuleNodes(t, 2)
	first, second := nodes[0], nodes[1]
	require.NoError(t, second.saveRuleTest(t, registered("ada")))
	require.NoError(t, first.saveRuleTest(t, ruleTestEvent(rules.DefinedEventType, usernameRule)))
	requireViolation(t, second.saveRuleTest(t, registered("ada")))
	require.NoError(t, second.saveRuleTest(t, ruleTestEvent(rules.RetiredEventType, retireUsernameRule)))
	require.NoError(t, first.saveRuleTest(t, registered("ada")))
	require.NoError(t, first.saveRuleTest(t, ruleTestEvent(rules.DefinedEventType, usernameRule)))
	requireViolation(t, second.saveRuleTest(t, registered("ada")))
}

// Nodes race to register the same names while the rule comes and goes. The log
// itself is the judge: replaying it must find no violation while the rule held.
func TestPostgresRulesHoldAcrossRacingNodes(t *testing.T) {
	nodes := newRuleNodes(t, 3)
	var wg sync.WaitGroup
	var mu sync.Mutex
	violations := 0
	save := func(node *PostgresSaveEvents, events ...orisun.PreparedEvent) {
		if err := node.saveRuleTest(t, events...); statuscode.CodeOf(err) == statuscode.FailedPrecondition {
			mu.Lock()
			violations++
			mu.Unlock()
		} else if err != nil {
			t.Errorf("save: %v", err)
		}
	}
	for n, node := range nodes {
		wg.Go(func() {
			for i := range 20 {
				if (i+n)%2 == 0 {
					save(node, ruleTestEvent(rules.DefinedEventType, usernameRule))
				} else {
					save(node, ruleTestEvent(rules.RetiredEventType, retireUsernameRule))
				}
			}
		})
		for worker := range 6 {
			wg.Go(func() {
				rng := rand.New(rand.NewSource(int64(n*100 + worker)))
				for range 40 {
					name := fmt.Sprint("user-", rng.Intn(6))
					if rng.Intn(3) == 0 {
						save(node, deregistered(name))
					} else {
						save(node, registered(name))
					}
				}
			})
		}
	}
	wg.Wait()

	rows, err := nodes[0].db.Query(`SELECT event_type, COALESCE(data ->> 'username', '') FROM public.test_boundary_orisun_es_event ORDER BY global_id`)
	require.NoError(t, err)
	defer rows.Close()
	active, checked, live := false, 0, map[string]bool{}
	for rows.Next() {
		var eventType, name string
		require.NoError(t, rows.Scan(&eventType, &name))
		switch eventType {
		case rules.DefinedEventType:
			active = true
		case rules.RetiredEventType:
			active = false
		case "UserDeregistered":
			live[name] = false
		case "UserRegistered":
			if active {
				checked++
				require.False(t, live[name], "%s registered twice while the rule was active", name)
			}
			live[name] = true
		}
	}
	require.NoError(t, rows.Err())
	require.Positive(t, checked)
	require.Positive(t, violations)
}

// A definition shares the transaction of its flush, so a later failure undoes it
// too, and the saver must not go on as if it were in force.
func TestPostgresFlushFailureAfterRuleChange(t *testing.T) {
	db, saver, _ := newExecutionTest(t)
	_, err := db.Exec(`CREATE FUNCTION public.reject_event() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF NEW.event_type = 'Fail' THEN RAISE EXCEPTION 'injected'; END IF; RETURN NEW; END $$;
		CREATE TRIGGER reject_event BEFORE INSERT ON public.test_boundary_orisun_es_event FOR EACH ROW EXECUTE FUNCTION public.reject_event()`)
	require.NoError(t, err)
	_, err = saver.executeTestBatch(t.Context(), "test_boundary", []*postgresTestRequest{
		{ctx: t.Context(), events: orisun.PreparedEventBatch{ruleTestEvent(rules.DefinedEventType, usernameRule)}},
		{ctx: t.Context(), events: orisun.PreparedEventBatch{registered("ada")}},
		{ctx: t.Context(), events: orisun.PreparedEventBatch{ruleTestEvent("Fail", `{}`)}},
	})
	require.ErrorContains(t, err, "injected")
	require.NoError(t, saver.saveRuleTest(t, registered("ada")))
	require.NoError(t, saver.saveRuleTest(t, registered("ada")))
	require.NoError(t, saver.saveRuleTest(t, ruleTestEvent(rules.DefinedEventType, usernameRule)))
	requireViolation(t, saver.saveRuleTest(t, registered("ada")))
}

func TestPostgresUnreadableStoredRuleStopsSaves(t *testing.T) {
	db, saver, _ := newExecutionTest(t)
	require.NoError(t, saver.saveRuleTest(t, registered("ada")))
	_, err := db.Exec(`UPDATE public.test_boundary_orisun_es_event SET event_type = '$RuleDefined'`)
	require.NoError(t, err)
	saver.rules = nil // the view of a node that has just started
	require.ErrorContains(t, saver.saveRuleTest(t, registered("bob")), "definition at position 0")
}

// The function of the preceding release ignores rules, so initialization must
// not leave it callable beside its replacement.
func TestPostgresInitializationRemovesRulelessWriteFunction(t *testing.T) {
	db, _, _ := newExecutionTest(t)
	_, err := db.Exec(`CREATE FUNCTION public.test_boundary_orisun_write_events(JSONB, INT, INT[], INT[], INT[], BIGINT[], BIGINT[], TEXT, JSONB, JSONB, TEXT) RETURNS INT LANGUAGE sql AS 'SELECT 1'`)
	require.NoError(t, err)
	require.NoError(t, RunDbScripts(db, "test_boundary", "public", t.Context()))
	var functions int
	require.NoError(t, db.QueryRow(`SELECT COUNT(*) FROM pg_proc WHERE proname = 'test_boundary_orisun_write_events'`).Scan(&functions))
	require.Equal(t, 1, functions)
}

// Storage without rules differs from the preceding release only by its version,
// which keeps that release from opening a log whose rules it would ignore.
func TestPostgresRuleStorageUpgrade(t *testing.T) {
	db, saver, _ := newExecutionTest(t)
	require.NoError(t, saver.saveRuleTest(t, registered("ada")))
	setVersion := func(version int) {
		_, err := db.Exec("UPDATE public.test_boundary_orisun_schema_version SET version = $1", version)
		require.NoError(t, err)
	}
	version := func() (stored int) {
		require.NoError(t, db.QueryRow("SELECT version FROM public.test_boundary_orisun_schema_version").Scan(&stored))
		return stored
	}
	setVersion(6)
	require.NoError(t, RunDbScripts(db, "test_boundary", "public", t.Context()))
	require.Equal(t, boundarySchemaVersion, version())

	// An application may have used any type with $, but Orisun itself used some.
	allowed := orisun.EarlierSystemEventTypes()
	for _, eventType := range append(append(orisun.SystemEventTypes(), "$Later"), allowed...) {
		clearTestEvents(t, db)
		_, err := db.Exec(`INSERT INTO public.test_boundary_orisun_es_event (global_id, transaction_id, event_type, date_created, metadata, data)
			VALUES (0, 1, $1, '2026-01-01T00:00:00Z', '{}', '{}')`, eventType)
		require.NoError(t, err)
		setVersion(6)
		err = RunDbScripts(db, "test_boundary", "public", t.Context())
		if slices.Contains(allowed, eventType) {
			require.NoError(t, err)
			continue
		}
		require.ErrorContains(t, err, eventType+"; types that start with $ now belong")
		require.Equal(t, 6, version())
	}
}

func TestPostgresSystemEvents(t *testing.T) {
	_, saver, getter := newExecutionTest(t)
	storagecontract.SystemEvents(t, saver, getter, "test_boundary")
}

func TestPostgresNeedsRule(t *testing.T) {
	_, saver, getter := newExecutionTest(t)
	storagecontract.NeedsRule(t, saver, getter, "test_boundary")
}

func TestPostgresSystemEventsWithinSave(t *testing.T) {
	_, saver, _ := newExecutionTest(t)
	storagecontract.SystemEventsWithinSave(t, saver, "test_boundary")
}

func TestPostgresIndexEvents(t *testing.T) {
	_, saver, _ := newExecutionTest(t)
	storagecontract.IndexEvents(t, saver, "test_boundary")
}

// JSONB drops all but the last of repeated fields and respells numbers, also
// within a field. A rule must not see the difference between an event that is
// stored and one that is accepted in the same flush.
func TestPostgresRulesReadPendingEventsAsStored(t *testing.T) {
	_, saver, _ := newExecutionTest(t)
	require.NoError(t, saver.saveRuleTest(t, ruleTestEvent(rules.DefinedEventType, `{"rule":"r","on":"Ask",
		"find":{"state":[{"__eventType":"State","key":{"$":"event.key"}}]},
		"require":[{"field":{"$equal":[{"$":"state.n.a"},3]}},{"items":{"$equal":[{"$sum":"state.list.b"},4]}}]}`)))
	for i, fields := range []string{
		`"n":{"a":1,"a":3},"list":[{"b":4}]`, `"n":{"a":3e0},"list":[{"b":4}]`,
		`"n":{"a":3},"list":[{"b":1},{"b":1,"b":3}]`, `"n":{"a":3},"list":[{"b":4e0}]`,
	} {
		state := func(key string) orisun.PreparedEventBatch {
			return orisun.PreparedEventBatch{ruleTestEvent("State", fmt.Sprintf(`{"key":"%s-%d",%s}`, key, i, fields))}
		}
		ask := func(key string) orisun.PreparedEventBatch {
			return orisun.PreparedEventBatch{ruleTestEvent("Ask", fmt.Sprintf(`{"key":"%s-%d"}`, key, i))}
		}
		require.NoError(t, saver.saveRuleTest(t, state("alone")...))
		require.NoError(t, saver.saveRuleTest(t, ask("alone")...))
		for _, err := range flushSaves(t, saver, state("grouped"), ask("grouped")) {
			require.NoError(t, err, fields)
		}
	}
}
