package postgres

import (
	"fmt"
	"math/rand"
	"strconv"
	"sync"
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
	for name, application := range map[string]func(*testing.T, orisun.EventsSaver, orisun.EventsRetriever, string, int64){
		"ledger": storagecontract.Ledger, "loans": storagecontract.LoanRepayments, "debts": storagecontract.Debts, "approvals": storagecontract.Approvals,
	} {
		clearTestEvents(t, db)
		saver.rules = nil // truncation is outside its view of the active rules
		t.Run(name, func(t *testing.T) { application(t, saver, getter, "test_boundary", 1) })
	}
}

func openAccount(name string) orisun.PreparedEvent {
	return ruleTestEvent("OpenAccount", fmt.Sprintf(`{"account":%q}`, name))
}

func posting(journal, from, to string, amount int) orisun.PreparedEvent {
	return ruleTestEvent("PostJournal", fmt.Sprintf(`{"journal":%q,"lines":[{"account":%q,"debit":"%d","credit":"0"},{"account":%q,"debit":"0","credit":"%d"}]}`, journal, from, amount, to, amount))
}

func openBank(t *testing.T, saver *PostgresSaveEvents, accounts ...string) {
	t.Helper()
	for _, rule := range storagecontract.LedgerRules {
		require.NoError(t, saver.saveRuleTest(t, ruleTestEvent(rules.DefinedEventType, rule)))
	}
	require.NoError(t, saver.saveRuleTest(t, openAccount("bank")))
	for i, account := range accounts {
		require.NoError(t, saver.saveRuleTest(t, openAccount(account), posting(fmt.Sprint("start-", i), "bank", account, 100)))
	}
}

// bankBalances adds up every account and compares each recorded balance.
func bankBalances(t *testing.T, saver *PostgresSaveEvents) map[string]int {
	t.Helper()
	rows, err := saver.db.Query(`SELECT data ->> 'account', COALESCE(data ->> 'debit', '0'), COALESCE(data ->> 'credit', '0'), data ->> 'balance'
		FROM public.test_boundary_orisun_es_event WHERE event_type IN ('AccountOpened', 'AccountPosted') ORDER BY global_id`)
	require.NoError(t, err)
	defer rows.Close()
	balances := map[string]int{}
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

func TestPostgresRepeatedSave(t *testing.T) {
	db, saver, _ := newExecutionTest(t)
	openBank(t, saver, "a", "b")
	count := func() (n int) {
		require.NoError(t, db.QueryRow("SELECT COUNT(*) FROM public.test_boundary_orisun_es_event").Scan(&n))
		return n
	}
	save := func(checks []orisun.ConsistencyCheck, events ...orisun.PreparedEvent) (string, int64, error) {
		return saver.SavePrepared(t.Context(), events, "test_boundary", checks)
	}
	// The save itself makes its own check stale.
	checks := []orisun.ConsistencyCheck{{
		Criteria: []orisun.ReadCriterion{{Tags: []orisun.ReadTag{{Key: "journal", Value: "j1"}}}},
		Position: orisun.NotExistsPosition(),
	}}
	note := ruleTestEvent("Note", `{"n":1e2,"m":[1.0]}`) // the database respells numbers
	commit, last, err := save(checks, note, posting("j1", "a", "b", 1), posting("j2", "a", "b", 2))
	require.NoError(t, err)
	require.NoError(t, saver.saveRuleTest(t, posting("j3", "a", "b", 3)))
	stored := count()
	saver.rules = nil // the view of a node that has just started
	againCommit, againLast, err := save(checks, note, posting("j1", "a", "b", 1), posting("j2", "a", "b", 2))
	require.NoError(t, err)
	require.Equal(t, []any{commit, last}, []any{againCommit, againLast})
	_, _, err = save(checks, posting("j1", "a", "b", 1))
	require.ErrorContains(t, err, `journal "j1" is already used by a different save`)
	_, _, err = save(checks, posting("j9", "a", "b", 1))
	require.Equal(t, statuscode.AlreadyExists, statuscode.CodeOf(err), "%v", err)
	require.Equal(t, stored, count())

	// Within one group, where the original is not stored yet.
	errs := flushSaves(t, saver,
		orisun.PreparedEventBatch{posting("j4", "a", "b", 1000)},
		orisun.PreparedEventBatch{posting("j4", "a", "b", 4)},
		orisun.PreparedEventBatch{posting("j4", "a", "b", 4)},
		orisun.PreparedEventBatch{posting("j4", "a", "b", 5)},
		orisun.PreparedEventBatch{ruleTestEvent("AccountPosted", `{"account":"a","balance":"1000"}`)},
		orisun.PreparedEventBatch{posting("j5", "a", "b", 5)},
	)
	require.ErrorContains(t, errs[0], "enough money")
	require.NoError(t, errs[1])
	require.NoError(t, errs[2])
	require.ErrorContains(t, errs[3], "already used")
	require.ErrorContains(t, errs[4], "callers cannot save this type")
	require.NoError(t, errs[5])
	require.Equal(t, stored+6, count())
	require.Equal(t, 100-1-2-3-4-5, bankBalances(t, saver)["a"])

	// Facts name their rule, keep the caller's metadata, and share the save.
	event := posting("j6", "a", "b", 6)
	event.MetadataJSON = ` {"user":"ada"}`
	commit, last, err = save(nil, event)
	require.NoError(t, err)
	var same, named int
	require.NoError(t, db.QueryRow(`SELECT COUNT(*), COUNT(*) FILTER (WHERE metadata -> '$recorded_by' = (
			SELECT jsonb_build_object('rule', 'post-account', 'commit_position', transaction_id, 'prepare_position', global_id)
			FROM public.test_boundary_orisun_es_event WHERE event_type = '$RuleDefined' AND data ->> 'rule' = 'post-account'))
		FROM public.test_boundary_orisun_es_event AS stored
		WHERE transaction_id = $1::BIGINT AND write_id = $2 AND metadata ->> 'user' = 'ada'
		  AND date_created = (SELECT date_created FROM public.test_boundary_orisun_es_event WHERE global_id = $2)`, commit, last).Scan(&same, &named))
	require.Equal(t, []int{3, 2}, []int{same, named})
}

// A group must leave exactly what the same saves leave one at a time, including
// where JSON is respelled by the database, a field is repeated, or a check uses
// an operator.
func TestPostgresRuledGroupMatchesSingleSaves(t *testing.T) {
	db, saver, _ := newExecutionTest(t)
	definitions := []string{
		`{"rule":"copy","on":"A","find":{"b":[{"x":{"$":"event.x"}}]},
		  "record":[{"__eventType":"Copied","x":{"$":"event.x"},"y":{"$":"b.y"}}]}`,
		`{"rule":"add","on":"B","find":{"first":[{"__eventType":["A","B"],"x":{"$":"event.x"}}],"second":[{"__eventType":["Copied","Added"],"y":{"$":"first.y"}},{"__eventType":"Added","x":{"$":"event.x"}}]},
		  "when":{"$equal":[{"$":"first.x"},{"$":"event.x"}]},"require":[{"changed":{"$not":{"$equal":[{"$":"second.y"},{"$":"event.y"}]}}}],
		  "record":[{"__eventType":"Added","x":{"$":"event.x"},"y":{"$add":[{"$":"first.y"},1]}}]}`,
		`{"rule":"once","on":"C","id":"x","require":[{"small":{"$less_than":[{"$":"event.y"},100]}}]}`,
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
	require.Contains(t, stored[0], `"Added"`)
}

// Nodes post journals to the same accounts and repeat each other's requests.
func TestPostgresLedgerAcrossRacingNodes(t *testing.T) {
	nodes := newRuleNodes(t, 3)
	accounts := []string{"a", "b", "c"}
	openBank(t, nodes[0], accounts...)
	var wg sync.WaitGroup
	for worker := range 24 {
		wg.Go(func() {
			rng := rand.New(rand.NewSource(int64(worker)))
			for i := range 25 {
				event := posting(fmt.Sprintf("%d-%d", worker, i), accounts[rng.Intn(3)], accounts[rng.Intn(3)], 1+rng.Intn(80))
				var repeats sync.WaitGroup
				for n := range 1 + rng.Intn(2) {
					repeats.Go(func() {
						if err := nodes[(worker+n)%3].saveRuleTest(t, event); err != nil && statuscode.CodeOf(err) != statuscode.FailedPrecondition {
							t.Error(err)
						}
					})
				}
				repeats.Wait()
			}
		})
	}
	wg.Wait()
	balances := bankBalances(t, nodes[0])
	require.Equal(t, 300, balances["a"]+balances["b"]+balances["c"])
	var repeated int
	require.NoError(t, nodes[0].db.QueryRow(`SELECT COUNT(*) FROM (SELECT 1 FROM public.test_boundary_orisun_es_event WHERE event_type = 'PostJournal' GROUP BY data ->> 'journal' HAVING COUNT(*) > 1) AS journals`).Scan(&repeated))
	require.Zero(t, repeated)
}

// One request that the database cannot store must not fail the others.
func TestPostgresUnstorableRequestFailsAlone(t *testing.T) {
	_, saver, _ := newExecutionTest(t)
	openBank(t, saver, "a", "b")
	for i, account := range []string{`"\u0000"`, `"\ud800"`, "\"\xff\"", `"\\u0000"`, `"'; --"`, `"$1 \\"`, `1e400`, `1e200000`, `"` + "\U0010ffff" + `"`} {
		bad := ruleTestEvent("PostJournal", fmt.Sprintf(`{"journal":"bad-%d","lines":[{"account":%s,"debit":"1","credit":"0"},{"account":"b","debit":"0","credit":"1"}]}`, i, account))
		badID := ruleTestEvent("PostJournal", fmt.Sprintf(`{"journal":%s,"lines":[{"account":"a","debit":"1","credit":"0"},{"account":"nobody","debit":"0","credit":"1"}]}`, account))
		var results sync.WaitGroup
		errs := make([]error, 4)
		for n, event := range []orisun.PreparedEvent{posting(fmt.Sprint("good-", i), "a", "b", 1), bad, badID, posting(fmt.Sprint("fine-", i), "b", "a", 1)} {
			results.Go(func() { errs[n] = saver.saveRuleTest(t, event) })
		}
		results.Wait()
		require.NoError(t, errs[0], account)
		require.NoError(t, errs[3], account)
		for _, err := range errs[1:3] {
			require.Contains(t, []statuscode.Code{statuscode.FailedPrecondition, statuscode.InvalidArgument}, statuscode.CodeOf(err), "%s: %v", account, err)
		}
	}
	require.Equal(t, 200, bankBalances(t, saver)["a"]+bankBalances(t, saver)["b"])
}

func TestPostgresRulesSeeTheStoredTime(t *testing.T) {
	db, saver, _ := newExecutionTest(t)
	require.NoError(t, saver.saveRuleTest(t, ruleTestEvent(rules.DefinedEventType,
		`{"rule":"stamp","on":"A","record":[{"__eventType":"Stamped","at":{"$":"event.__dateCreated"}}]}`)))
	require.NoError(t, saver.saveRuleTest(t, ruleTestEvent("A", `{}`), ruleTestEvent("A", `{}`)))
	var facts, equal int
	require.NoError(t, db.QueryRow(`SELECT COUNT(*), COUNT(*) FILTER (WHERE data ->> 'at' = date_created) FROM public.test_boundary_orisun_es_event WHERE event_type = 'Stamped'`).Scan(&facts, &equal))
	require.Equal(t, []int{2, 2}, []int{facts, equal})
}

// The lock is held while lookups run, so a group must not need a round trip for
// each one.
func TestPostgresGroupReadsItsLookupsTogether(t *testing.T) {
	db, saver, _ := newExecutionTest(t)
	openBank(t, saver, "a", "b", "c")
	_, err := db.Exec(`ALTER DATABASE testdb SET track_functions = 'pl'`)
	require.NoError(t, err)
	db.SetMaxIdleConns(0) // the setting applies to new connections, and closing one publishes its counts
	var group []orisun.PreparedEventBatch
	for i := range 40 {
		group = append(group, orisun.PreparedEventBatch{posting(fmt.Sprint("j", i), []string{"a", "b", "c"}[i%3], []string{"b", "c", "a"}[i%3], 1)})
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
