package sqlite

import (
	"context"
	"fmt"
	"math/rand"
	"slices"
	"testing"

	"github.com/OrisunLabs/Orisun/internal/statuscode"
	"github.com/OrisunLabs/Orisun/internal/storagecontract"
	eventstore "github.com/OrisunLabs/Orisun/orisun"
	"github.com/OrisunLabs/Orisun/rules"
	"github.com/stretchr/testify/require"
	"zombiezen.com/go/sqlite/sqlitex"
)

const usernameRule = `{"rule":"username-registered-once","on":"UserRegistered",
 "find":{"found":[{"__eventType":"UserRegistered","username":{"$":"event.username"}},
   {"__eventType":"UserDeregistered","username":{"$":"event.username"}}]},
 "require":[{"allowed":{"$not":{"$equal":[{"$":"found.__eventType"},"UserRegistered"]}}}]}`

func ruleEvent(eventType, data string) eventstore.PreparedEvent {
	return eventstore.PreparedEvent{EventType: eventType, DataJSON: data, MetadataJSON: "{}"}
}

func defineRule(data string) eventstore.PreparedEvent { return ruleEvent(rules.DefinedEventType, data) }
func registered(name string) eventstore.PreparedEvent {
	return ruleEvent("UserRegistered", fmt.Sprintf(`{"username":%q}`, name))
}
func deregistered(name string) eventstore.PreparedEvent {
	return ruleEvent("UserDeregistered", fmt.Sprintf(`{"username":%q}`, name))
}

type ruleHarness struct {
	*testing.T
	saver *SqliteSaveEvents
	pool  *BoundaryPools
}

func newRuleHarness(t *testing.T) ruleHarness {
	saver, pool, cleanup := newGCTestSaver(t)
	t.Cleanup(cleanup)
	return ruleHarness{t, saver, pool}
}

func (h ruleHarness) save(events ...eventstore.PreparedEvent) error {
	_, _, err := h.saver.SavePrepared(h.Context(), events, gcBoundary, nil)
	return err
}

func (h ruleHarness) accept(events ...eventstore.PreparedEvent) {
	h.Helper()
	require.NoError(h, h.save(events...))
}

func (h ruleHarness) violates(err error) {
	h.Helper()
	require.Equal(h, statuscode.FailedPrecondition, statuscode.CodeOf(err), "%v", err)
	require.ErrorContains(h, err, "username-registered-once")
}

// flush commits the saves as one group and returns each save's error.
func (h ruleHarness) flush(saves ...eventstore.PreparedEventBatch) ([]error, error) {
	h.Helper()
	live := make([]preparedSQLiteSave, len(saves))
	for i, events := range saves {
		prepared, err := prepareSQLiteSave(h.Context(), events, nil)
		require.NoError(h, err)
		live[i] = prepared
	}
	outcomes, err := h.saver.executeBatch(context.Background(), gcBoundary, live)
	errs := make([]error, len(outcomes))
	for i := range outcomes {
		errs[i] = outcomes[i].err
	}
	return errs, err
}

func (h ruleHarness) exec(sql string) {
	h.Helper()
	conn, err := h.pool.Write.Take(h.Context())
	require.NoError(h, err)
	defer h.pool.Write.Put(conn)
	require.NoError(h, sqlitex.ExecuteScript(conn, sql, nil))
}

func (h ruleHarness) count() int64 {
	h.Helper()
	conn, err := h.pool.Read.Take(h.Context())
	require.NoError(h, err)
	defer h.pool.Read.Put(conn)
	count, err := sqlitex.ResultInt64(conn.Prep("SELECT COUNT(*) FROM orisun_es_event"))
	require.NoError(h, err)
	return count
}

func TestRuleProtectsAcrossSaves(t *testing.T) {
	h := newRuleHarness(t)
	h.accept(registered("old"), registered("old")) // history is not judged
	h.accept(defineRule(usernameRule))
	h.violates(h.save(registered("old")))
	h.accept(registered("ada"))
	h.violates(h.save(registered("ada")))
	h.accept(registered("bob"))
	h.accept(deregistered("ada"))
	h.accept(registered("ada"))
	h.violates(h.save(ruleEvent("UserRegistered", `{}`)))
}

func TestRuleSeesEarlierEventsOfTheSameSave(t *testing.T) {
	h := newRuleHarness(t)
	h.accept(defineRule(usernameRule))
	before := h.count()
	h.violates(h.save(registered("ada"), registered("ada")))
	require.Equal(t, before, h.count(), "a rejected save stores nothing")
	h.accept(registered("ada"), deregistered("ada"), registered("ada"))
}

func TestRulesWithinOneFlush(t *testing.T) {
	h := newRuleHarness(t)
	errs, err := h.flush(
		eventstore.PreparedEventBatch{registered("ada")},
		// The rule does not judge the save that defines it.
		eventstore.PreparedEventBatch{defineRule(usernameRule), registered("ada")},
		eventstore.PreparedEventBatch{registered("ada")},
		// Rejected as a whole, so bob stays free.
		eventstore.PreparedEventBatch{registered("bob"), registered("ada")},
		eventstore.PreparedEventBatch{registered("bob")},
		eventstore.PreparedEventBatch{registered("bob")},
		eventstore.PreparedEventBatch{ruleEvent(rules.RetiredEventType, `{"rule":"username-registered-once"}`)},
		eventstore.PreparedEventBatch{registered("bob")},
	)
	require.NoError(t, err)
	for i, rejected := range []bool{false, false, true, true, false, true, false, false} {
		if rejected {
			h.violates(errs[i])
		} else {
			require.NoError(t, errs[i], "save %d", i)
		}
	}
	h.accept(registered("bob"))
}

func TestApprovedRuleWithinOneFlush(t *testing.T) {
	h := newRuleHarness(t)
	saves, refused := storagecontract.ApprovalFlush()
	errs, err := h.flush(saves...)
	require.NoError(t, err)
	for i := range saves {
		require.Equal(t, refused[i], errs[i] != nil, "save %d: %v", i, errs[i])
	}
	h.pool.activeRules = nil // the state of a newly opened boundary
	require.Error(t, h.save(saves[0][0]))
}

func TestRulesSurviveRestartAndReplacement(t *testing.T) {
	h := newRuleHarness(t)
	h.accept(defineRule(usernameRule))
	h.accept(registered("ada"))
	h.pool.activeRules = nil // the state of a newly opened boundary
	h.violates(h.save(registered("ada")))

	h.accept(defineRule(`{"rule":"username-registered-once","on":"Other","find":{"found":[{"a":"1"}]},"require":[{"allowed":{"$not":{"$equal":[{"$":"found.b"},"2"]}}}]}`))
	h.accept(registered("ada"))
	h.pool.activeRules = nil
	h.accept(registered("ada"))
}

func TestFailedSaveDoesNotChangeRules(t *testing.T) {
	h := newRuleHarness(t)
	h.exec(`CREATE TRIGGER fail_insert BEFORE INSERT ON orisun_es_event WHEN NEW.event_type = 'Fail' BEGIN SELECT RAISE(ABORT,'injected'); END`)
	require.Error(t, h.save(defineRule(usernameRule), ruleEvent("Fail", `{}`)))
	h.accept(registered("ada"))
	h.accept(registered("ada"))
}

func TestFailedCommitDoesNotChangeRules(t *testing.T) {
	h := newRuleHarness(t)
	h.accept(registered("ada"))
	// A deferred foreign key fails at COMMIT, after every save was accepted.
	h.exec(`CREATE TABLE parent(id INTEGER PRIMARY KEY);
		CREATE TABLE child(id INTEGER REFERENCES parent(id) DEFERRABLE INITIALLY DEFERRED);
		CREATE TRIGGER fail_commit AFTER INSERT ON orisun_es_event WHEN NEW.event_type = 'FailCommit' BEGIN INSERT INTO child VALUES (1); END`)
	_, err := h.flush(
		eventstore.PreparedEventBatch{defineRule(usernameRule)},
		eventstore.PreparedEventBatch{ruleEvent("FailCommit", `{}`)},
	)
	require.Error(t, err)
	require.EqualValues(t, 1, h.count())
	h.accept(registered("ada"))
}

func TestUnreadableRuleIsRejected(t *testing.T) {
	h := newRuleHarness(t)
	for _, event := range []eventstore.PreparedEvent{
		defineRule(`{"rule":"r"}`), ruleEvent(rules.RetiredEventType, `{}`),
	} {
		require.Equal(t, statuscode.InvalidArgument, statuscode.CodeOf(h.save(event)))
	}
	require.Zero(t, h.count())

	// One already in the log must stop saves rather than protect nothing.
	h.accept(registered("ada"))
	h.exec(`UPDATE orisun_es_event SET event_type = '$RuleDefined'`)
	h.pool.activeRules = nil
	require.ErrorContains(t, h.save(registered("bob")), "definition at position 1")
}

func TestStaleObservationPrecedesRule(t *testing.T) {
	h := newRuleHarness(t)
	h.accept(defineRule(usernameRule))
	h.accept(registered("ada"))
	stale := []eventstore.ConsistencyCheck{{
		Criteria: []eventstore.ReadCriterion{{Tags: []eventstore.ReadTag{{Key: "username", Value: "ada"}}}},
		Position: eventstore.NotExistsPosition(),
	}}
	_, _, err := h.saver.SavePrepared(t.Context(), eventstore.PreparedEventBatch{registered("ada")}, gcBoundary, stale)
	require.Equal(t, statuscode.AlreadyExists, statuscode.CodeOf(err))
}

// Rules are events, so a rule can protect another rule.
func TestRuleProtectsRule(t *testing.T) {
	h := newRuleHarness(t)
	h.accept(defineRule(usernameRule), defineRule(`{"rule":"permanent","on":"$RuleRetired",
 "find":{"found":[{"__eventType":"$RuleDefined","rule":{"$":"event.rule"}}]},
 "require":[{"allowed":{"$not":{"$any":[{"$equal":[{"$":"found.rule"},"username-registered-once"]},{"$equal":[{"$":"found.rule"},"permanent"]}]}}}]}`))
	for _, name := range []string{"username-registered-once", "permanent"} {
		err := h.save(ruleEvent(rules.RetiredEventType, fmt.Sprintf(`{"rule":%q}`, name)))
		require.Equal(t, statuscode.FailedPrecondition, statuscode.CodeOf(err), "%v", err)
	}
}

// Grouped saves must have the outcomes of a one-at-a-time model that knows
// nothing about criteria, savepoints, or caching.
func TestRulesMatchSerialModel(t *testing.T) {
	for _, seed := range []int64{1, 41719, 20261231} {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			h := newRuleHarness(t)
			rng := rand.New(rand.NewSource(seed))
			live, active, rejected := map[string]bool{}, false, 0
			for range 60 {
				var saves []eventstore.PreparedEventBatch
				var want []bool
				for range 1 + rng.Intn(12) {
					var events eventstore.PreparedEventBatch
					next, nextActive, ok := map[string]bool{}, active, true
					for name, registered := range live {
						next[name] = registered
					}
					for range 1 + rng.Intn(3) {
						name := string(rune('a' + rng.Intn(5)))
						switch pick := rng.Intn(20); {
						case pick == 0:
							events, nextActive = append(events, ruleEvent(rules.RetiredEventType, `{"rule":"username-registered-once"}`)), false
						case pick < 3:
							events, nextActive = append(events, defineRule(usernameRule)), true
						case pick < 11:
							events, next[name] = append(events, deregistered(name)), false
						default:
							ok = ok && !(active && next[name])
							events, next[name] = append(events, registered(name)), true
						}
					}
					saves, want = append(saves, events), append(want, ok)
					if ok {
						live, active = next, nextActive
					} else {
						rejected++
					}
				}
				errs, err := h.flush(saves...)
				require.NoError(t, err)
				for i, ok := range want {
					if ok {
						require.NoError(t, errs[i])
					} else {
						h.violates(errs[i])
					}
				}
			}
			require.Positive(t, rejected)
		})
	}
}

func BenchmarkSqlite_Rules(b *testing.B) {
	const batch = 128
	for _, test := range []struct {
		rules          int
		indexed, typed bool
	}{{0, false, false}, {0, false, true}, {1, false, false}, {1, true, false}, {1, true, true}, {5, false, false}, {5, true, false}} {
		count, indexed := test.rules, test.indexed
		b.Run(fmt.Sprintf("rules=%d/indexed=%v/typed=%v", count, indexed, test.typed), func(b *testing.B) {
			saver, _, admin, teardown := setupBenchmarkPools(b)
			defer teardown()
			if indexed {
				require.NoError(b, admin.CreateBoundaryIndex(b.Context(), benchBoundary, "username", textFields("username", "__eventType"), nil, "AND"))
			}
			flush := func(events []eventstore.PreparedEvent) {
				live := make([]preparedSQLiteSave, len(events))
				for i, event := range events {
					var err error
					live[i], err = prepareSQLiteSave(b.Context(), eventstore.PreparedEventBatch{event}, nil)
					require.NoError(b, err)
				}
				outcomes, err := saver.executeBatch(b.Context(), benchBoundary, live)
				require.NoError(b, err)
				for _, outcome := range outcomes {
					require.NoError(b, outcome.err)
				}
			}
			next := 0
			users := func(n int) []eventstore.PreparedEvent {
				events := make([]eventstore.PreparedEvent, n)
				for i := range events {
					events[i] = registered(fmt.Sprintf("user-%d", next))
					next++
				}
				return events
			}
			flush(users(10_000))
			if test.typed {
				flush([]eventstore.PreparedEvent{{EventType: eventstore.TypeDefinedEventType, MetadataJSON: "{}",
					DataJSON: `{"type":"UserRegistered","fields":{"username":{"is":"text","trimmed":true,"at_least":1,"at_most":40}}}`}})
			}
			for i := range count {
				flush([]eventstore.PreparedEvent{defineRule(fmt.Sprintf(`{"rule":"r%d","on":"UserRegistered",
 "find":{"found":[{"__eventType":"UserRegistered","username":{"$":"event.username"}}]},
 "require":[{"allowed":{"$not":{"$equal":[{"$":"found.__eventType"},"UserRegistered"]}}}]}`, i))})
			}
			b.ResetTimer()
			for range b.N {
				flush(users(batch))
			}
			b.ReportMetric(float64(b.Elapsed().Microseconds())/float64(b.N*batch), "us/save")
		})
	}
}

// Storage without rules differs from the preceding release only by its version,
// which keeps that release from opening a log whose rules it would ignore.
func TestRuleStorageUpgrade(t *testing.T) {
	h := newRuleHarness(t)
	h.accept(registered("ada"))
	upgrade := func() (int, error) {
		h.exec("CREATE TABLE IF NOT EXISTS orisun_boundary_index_metadata (name TEXT, fields TEXT, conditions TEXT, combinator TEXT)")
		h.exec("PRAGMA user_version = 11")
		conn, err := h.pool.Write.Take(t.Context())
		require.NoError(t, err)
		defer h.pool.Write.Put(conn)
		err = applyMigrations(conn)
		return connSchemaVersion(t, conn), err
	}
	version, err := upgrade()
	require.NoError(t, err)
	require.Equal(t, eventSchemaVersion, version)
	require.EqualValues(t, 6, h.count(), "the event and the index rules")

	h.exec("DELETE FROM orisun_es_event WHERE global_id > 1")
	h.accept(defineRule(usernameRule))
	// An application may have used any type with $, but Orisun itself used some.
	allowed := eventstore.EarlierSystemEventTypes()
	for _, eventType := range append(eventstore.SystemEventTypes(), "$Later") {
		if slices.Contains(allowed, eventType) {
			continue
		}
		h.exec("UPDATE orisun_es_event SET event_type = '" + eventType + "' WHERE global_id = 7")
		version, err = upgrade()
		require.ErrorContains(t, err, "position 7 has the type "+eventType)
		require.Equal(t, 11, version)
	}
	for _, eventType := range allowed {
		h.exec("UPDATE orisun_es_event SET event_type = '" + eventType + "' WHERE global_id = 7")
		h.exec("DELETE FROM orisun_es_event WHERE global_id > 7")
		version, err = upgrade()
		require.NoError(t, err)
		require.Equal(t, eventSchemaVersion, version)
	}
}

func TestSystemEvents(t *testing.T) {
	h := newRuleHarness(t)
	pools := map[string]*BoundaryPools{gcBoundary: h.pool}
	getter := NewSqliteGetEvents(pools, h.saver.logger)
	storagecontract.SystemEvents(t, h.saver, getter, gcBoundary)

	// The count agrees with what an unfiltered reader sees.
	events, err := getter.GetBatch(t.Context(), &eventstore.GetEventsRequest{Boundary: gcBoundary, Count: 100})
	require.NoError(t, err)
	count, err := countEventsThrough(t.Context(), h.pool, h.count())
	require.NoError(t, err)
	require.EqualValues(t, len(events), count)
	require.Less(t, count, h.count())
}

func TestNeedsRule(t *testing.T) {
	h := newRuleHarness(t)
	storagecontract.NeedsRule(t, h.saver, NewSqliteGetEvents(map[string]*BoundaryPools{gcBoundary: h.pool}, h.saver.logger), gcBoundary)
}

func TestSystemEventsWithinSave(t *testing.T) {
	h := newRuleHarness(t)
	storagecontract.SystemEventsWithinSave(t, h.saver, gcBoundary)
}

func TestApplications(t *testing.T) {
	for seed := range int64(4) {
		for name, application := range map[string]func(*testing.T, eventstore.EventsSaver, eventstore.EventsRetriever, string, int64){
			"ledger": storagecontract.Ledger, "loans": storagecontract.LoanRepayments, "debts": storagecontract.Debts, "approvals": storagecontract.Approvals,
		} {
			t.Run(fmt.Sprintf("%s/%d", name, seed), func(t *testing.T) {
				h := newRuleHarness(t)
				application(t, h.saver, NewSqliteGetEvents(map[string]*BoundaryPools{gcBoundary: h.pool}, h.saver.logger), gcBoundary, seed)
			})
		}
	}
}

func TestIndexEvents(t *testing.T) {
	h := newRuleHarness(t)
	storagecontract.IndexEvents(t, h.saver, gcBoundary)
}
