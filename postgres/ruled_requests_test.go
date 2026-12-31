package postgres

import (
	"fmt"
	"math/rand"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/OrisunLabs/Orisun/internal/statuscode"
	"github.com/OrisunLabs/Orisun/internal/storagecontract"
	"github.com/OrisunLabs/Orisun/orisun"
	"github.com/OrisunLabs/Orisun/rules"
	"github.com/stretchr/testify/require"
)

func TestPostgresApplications(t *testing.T) {
	db, saver, getter := newExecutionTest(t)
	t.Run("ledger", func(t *testing.T) { storagecontract.Ledger(t, saver, getter, "test_boundary", 1) })
	clearTestEvents(t, db)
	saver.rules = nil // truncation is outside its view of the active rules
	t.Run("loans", func(t *testing.T) { storagecontract.LoanRepayments(t, saver, getter, "test_boundary", 2) })
}

func openBank(t *testing.T, saver *PostgresSaveEvents, accounts ...string) storagecontract.Bank {
	t.Helper()
	for _, rule := range storagecontract.LedgerRules {
		require.NoError(t, saver.saveRuleTest(t, ruleTestEvent(rules.DefinedEventType, rule)))
	}
	require.NoError(t, saver.saveRuleTest(t, storagecontract.OpenAccount("bank")))
	bank := storagecontract.Bank{}
	for i, account := range accounts {
		var events orisun.PreparedEventBatch
		events, bank = bank.Move(fmt.Sprint("start-", i), "bank", account, 100)
		require.NoError(t, saver.saveRuleTest(t, append(orisun.PreparedEventBatch{storagecontract.OpenAccount(account)}, events...)...))
	}
	return bank
}

// bankBalances adds up every account and compares each recorded balance.
func bankBalances(t *testing.T, saver *PostgresSaveEvents) storagecontract.Bank {
	t.Helper()
	rows, err := saver.db.Query(`SELECT data ->> 'account', COALESCE(data ->> 'debit', '0'), COALESCE(data ->> 'credit', '0'), data ->> 'balance'
		FROM public.test_boundary_orisun_es_event WHERE event_type IN ('AccountOpened', 'AccountPosted') ORDER BY global_id`)
	require.NoError(t, err)
	defer rows.Close()
	balances := storagecontract.Bank{}
	for rows.Next() {
		var account, balance string
		var debit, credit int
		require.NoError(t, rows.Scan(&account, &debit, &credit, &balance))
		balances[account] += credit - debit
		require.Equal(t, strconv.Itoa(balances[account]), balance)
		if account != "bank" {
			require.GreaterOrEqual(t, balances[account], 0)
		}
	}
	require.NoError(t, rows.Err())
	return balances
}

// A group must leave exactly what the same saves leave one at a time, including
// where JSON is respelled by the database, a field is repeated, or a check uses
// an operator.
func TestPostgresRuledGroupMatchesSingleSaves(t *testing.T) {
	db, saver, _ := newExecutionTest(t)
	definitions := []string{
		`{"rule":"moved","on":"A","find":{"b":[{"x":{"$":"event.x"}}]},"require":{"y moved":{"$not":{"$equal":[{"$":"b.y"},{"$":"event.y"}]}}}}`,
		`{"rule":"follows","on":"B","find":{"first":[{"__eventType":["A","B"],"x":{"$":"event.x"}}],"second":[{"__eventType":["C","D"],"y":{"$":"first.y"}},{"__eventType":"D","x":{"$":"event.x"}}]},
		  "when":{"$equal":[{"$":"first.x"},{"$":"event.x"}]},"require":{"changed":{"$not":{"$equal":[{"$":"second.x"},{"$":"event.y"}]}}}}`,
		`{"rule":"small","on":"C","require":{"small":{"$less_than":[{"$":"event.y"},100]}}}`,
	}
	values := []string{`1`, `"1"`, `2`, `1e2`, `100`, `1.0`, `-0`, `"100"`, `true`, `null`, `{"a": 1}`, `"\u0061"`, `"a"`}
	rng := rand.New(rand.NewSource(20261231))
	outcomes := map[statuscode.Code]int{}
	for _, boundary := range []string{"test_boundary", "reference_boundary"} {
		for _, definition := range definitions {
			_, _, err := saver.SavePrepared(t.Context(), orisun.PreparedEventBatch{ruleTestEvent(rules.DefinedEventType, definition)}, boundary, nil)
			require.NoError(t, err)
		}
	}
	for range 60 {
		var requests []*postgresTestRequest
		var want []postgresTestOutcome
		for range 1 + rng.Intn(16) {
			request := &postgresTestRequest{ctx: t.Context()}
			for range 1 + rng.Intn(3) {
				data := fmt.Sprintf(`"x":%s,"y":%s`, values[rng.Intn(len(values))], values[rng.Intn(len(values))])
				if rng.Intn(10) == 0 {
					data += `,"y":` + values[rng.Intn(len(values))]
				}
				request.events = append(request.events, ruleTestEvent([]string{"A", "B", "C", "D"}[rng.Intn(4)], "{"+data+"}"))
			}
			if rng.Intn(3) == 0 {
				criteria := []orisun.ReadCriterion{{Tags: []orisun.ReadTag{
					{Key: "x", Value: "1"}, {Key: "y", Operator: []string{"eq", "gt", "ne"}[rng.Intn(3)], Value: "1"},
				}}}
				position := orisun.NotExistsPosition()
				latest, err := NewPostgresGetEvents(db, saver.logger, saver.registry.Mappings()).GetLatestByCriteria(t.Context(), orisun.LatestByCriteriaQuery{Boundary: "reference_boundary", Criteria: criteria})
				require.NoError(t, err)
				if rng.Intn(4) > 0 {
					position = orisun.Position{CommitPosition: latest.ContextCommitPosition, PreparePosition: latest.ContextPreparePosition}
				}
				request.consistency = []orisun.ConsistencyCheck{{Criteria: criteria, Position: position}}
			}
			single, err := saver.executeTestBatch(t.Context(), "reference_boundary", []*postgresTestRequest{request})
			require.NoError(t, err)
			requests, want = append(requests, request), append(want, single[0])
			outcomes[statuscode.CodeOf(single[0].err)]++
		}
		got, err := saver.executeTestBatch(t.Context(), "test_boundary", requests)
		require.NoError(t, err)
		for i := range want {
			if want[i].err != nil {
				require.EqualError(t, got[i].err, want[i].err.Error())
				continue
			}
			require.NoError(t, got[i].err)
			require.Equal(t, []any{want[i].transactionID, want[i].globalID}, []any{got[i].transactionID, got[i].globalID})
		}
	}
	for _, code := range []statuscode.Code{statuscode.OK, statuscode.AlreadyExists, statuscode.FailedPrecondition} {
		require.Greater(t, outcomes[code], 20, "%v", outcomes)
	}
	var stored [2]string
	for i, boundary := range []string{"test_boundary", "reference_boundary"} {
		require.NoError(t, db.QueryRow(`SELECT jsonb_agg(jsonb_build_array(global_id, transaction_id, write_id, event_type, metadata, data) ORDER BY global_id)::TEXT FROM public.`+boundary+`_orisun_es_event`).Scan(&stored[i]))
	}
	require.JSONEq(t, stored[1], stored[0])
	require.Contains(t, stored[0], `"B"`)
}

// Callers on several nodes read balances and post without an observation. The
// rules refuse every posting that another one overtook.
func TestPostgresLedgerAcrossRacingNodes(t *testing.T) {
	nodes := newRuleNodes(t, 3)
	accounts := []string{"a", "b", "c"}
	openBank(t, nodes[0], accounts...)
	var wg sync.WaitGroup
	var accepted, refused atomic.Int64
	for worker := range 12 {
		wg.Go(func() {
			rng := rand.New(rand.NewSource(int64(worker)))
			for i := range 25 {
				events, _ := bankBalances(t, nodes[worker%3]).Move(fmt.Sprintf("%d-%d", worker, i), accounts[rng.Intn(3)], accounts[rng.Intn(3)], 1+rng.Intn(80))
				switch err := nodes[(worker+i)%3].saveRuleTest(t, events...); {
				case err == nil:
					accepted.Add(1)
				case statuscode.CodeOf(err) == statuscode.FailedPrecondition:
					refused.Add(1)
				default:
					t.Error(err)
				}
			}
		})
	}
	wg.Wait()
	balances := bankBalances(t, nodes[0])
	require.Equal(t, 300, balances["a"]+balances["b"]+balances["c"])
	require.Positive(t, accepted.Load())
	require.Positive(t, refused.Load())
}

// A value that a rule looks up but the database cannot hold must fail only its
// own request.
func TestPostgresUnusableLookupValueFailsAlone(t *testing.T) {
	_, saver, _ := newExecutionTest(t)
	require.NoError(t, saver.saveRuleTest(t, ruleTestEvent(rules.DefinedEventType, usernameRule)))
	for i, name := range []string{`"\u0000"`, `"\ud800"`, "\"\xff\"", `1e400`, `1e200000`, `{}`, `null`} {
		bad := ruleTestEvent("UserRegistered", fmt.Sprintf(`{"username":%s}`, name))
		var results sync.WaitGroup
		errs := make([]error, 3)
		for n, event := range []orisun.PreparedEvent{registered(fmt.Sprint("good-", i)), bad, registered(fmt.Sprint("fine-", i))} {
			results.Go(func() { errs[n] = saver.saveRuleTest(t, event) })
		}
		results.Wait()
		require.NoError(t, errs[0], name)
		require.NoError(t, errs[2], name)
		require.Contains(t, []statuscode.Code{statuscode.FailedPrecondition, statuscode.InvalidArgument}, statuscode.CodeOf(errs[1]), "%s: %v", name, errs[1])
	}
	// Text that needs care in SQL is ordinary data.
	for _, name := range []string{`"\\u0000"`, `"'; --"`, `"$1 \\"`, `"` + "\U0010ffff" + `"`} {
		event := ruleTestEvent("UserRegistered", fmt.Sprintf(`{"username":%s}`, name))
		require.NoError(t, saver.saveRuleTest(t, event), name)
		requireViolation(t, saver.saveRuleTest(t, event))
	}
}

func TestPostgresRulesSeeTheStoredTime(t *testing.T) {
	db, saver, _ := newExecutionTest(t)
	require.NoError(t, saver.saveRuleTest(t, ruleTestEvent(rules.DefinedEventType,
		`{"rule":"same-time","on":"B","find":{"a":[{"__eventType":"A"}]},"require":{"same time":{"$equal":[{"$":"a.__dateCreated"},{"$":"event.__dateCreated"}]}}}`)))
	require.NoError(t, saver.saveRuleTest(t, ruleTestEvent("A", `{}`), ruleTestEvent("B", `{}`)))
	require.ErrorContains(t, saver.saveRuleTest(t, ruleTestEvent("B", `{}`)), "same time")
	var stored string
	require.NoError(t, db.QueryRow(`SELECT date_created FROM public.test_boundary_orisun_es_event WHERE event_type = 'A'`).Scan(&stored))
	require.NoError(t, saver.saveRuleTest(t, ruleTestEvent(rules.DefinedEventType,
		fmt.Sprintf(`{"rule":"stored-time","on":"C","find":{"a":[{"__eventType":"A"}]},"require":{"as stored":{"$equal":[{"$":"a.__dateCreated"},%q]}}}`, stored))))
	require.NoError(t, saver.saveRuleTest(t, ruleTestEvent("C", `{}`)))
}

// The lock is held while lookups run, so a group must not need a round trip for
// each one.
func TestPostgresGroupReadsItsLookupsTogether(t *testing.T) {
	db, saver, _ := newExecutionTest(t)
	bank := openBank(t, saver, "a", "b", "c")
	_, err := db.Exec(`ALTER DATABASE testdb SET track_functions = 'pl'`)
	require.NoError(t, err)
	db.SetMaxIdleConns(0) // the setting applies to new connections, and closing one publishes its counts
	var group []orisun.PreparedEventBatch
	for i := range 40 {
		var events orisun.PreparedEventBatch
		events, bank = bank.Move(fmt.Sprint("j", i), []string{"a", "b", "c"}[i%3], []string{"b", "c", "a"}[i%3], 1)
		group = append(group, events)
	}
	for _, err := range flushSaves(t, saver, group...) {
		require.NoError(t, err)
	}
	var calls int
	require.Eventually(t, func() bool {
		return db.QueryRow(`SELECT COALESCE(SUM(calls), 0) FROM pg_stat_user_functions WHERE funcname = 'test_boundary_orisun_begin_write'`).Scan(&calls) == nil && calls > 0
	}, 5*time.Second, 50*time.Millisecond)
	require.Equal(t, 1, calls)
}
