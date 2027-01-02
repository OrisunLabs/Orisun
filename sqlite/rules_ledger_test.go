package sqlite

import (
	"fmt"
	"math/rand"
	"strconv"
	"sync"
	"testing"

	"github.com/OrisunLabs/Orisun/internal/statuscode"
	"github.com/OrisunLabs/Orisun/internal/storagecontract"
	eventstore "github.com/OrisunLabs/Orisun/orisun"
	"github.com/goccy/go-json"
	"github.com/stretchr/testify/require"
	"zombiezen.com/go/sqlite"
	"zombiezen.com/go/sqlite/sqlitex"
)

func openAccount(name string) eventstore.PreparedEvent {
	return ruleEvent("OpenAccount", fmt.Sprintf(`{"account":%q}`, name))
}

// posting is a journal that moves an amount between two accounts.
func posting(journal, from, to string, amount int) eventstore.PreparedEvent {
	return eventstore.PreparedEvent{EventType: "PostJournal", MetadataJSON: `{"user":"ada"}`,
		DataJSON: fmt.Sprintf(`{"journal":%q,"lines":[{"account":%q,"debit":"%d","credit":"0"},{"account":%q,"debit":"0","credit":"%d"}]}`, journal, from, amount, to, amount)}
}

func newBank(t *testing.T, accounts ...string) ruleHarness {
	h := newRuleHarness(t)
	for _, rule := range storagecontract.LedgerRules {
		h.accept(defineRule(rule))
	}
	h.accept(openAccount("bank"))
	for i, account := range accounts {
		h.accept(openAccount(account))
		h.accept(posting(fmt.Sprintf("start-%d", i), "bank", account, 100))
	}
	return h
}

func (h ruleHarness) rows(query string, each func(stmt *sqlite.Stmt)) {
	h.Helper()
	conn, err := h.pool.Read.Take(h.Context())
	require.NoError(h, err)
	defer h.pool.Read.Put(conn)
	require.NoError(h, sqlitex.ExecuteTransient(conn, query, &sqlitex.ExecOptions{ResultFunc: func(stmt *sqlite.Stmt) error {
		each(stmt)
		return nil
	}}))
}

// balances adds up every account and compares each recorded balance.
func (h ruleHarness) balances() map[string]int {
	h.Helper()
	balances := map[string]int{}
	h.rows("SELECT data FROM orisun_es_event WHERE event_type IN ('AccountOpened', 'AccountPosted') ORDER BY global_id", func(stmt *sqlite.Stmt) {
		var data struct{ Account, Debit, Credit, Balance string }
		require.NoError(h, json.Unmarshal([]byte(stmt.ColumnText(0)), &data))
		debit, _ := strconv.Atoi(data.Debit)
		credit, _ := strconv.Atoi(data.Credit)
		balances[data.Account] += credit - debit
		require.Equal(h, fmt.Sprint(balances[data.Account]), data.Balance)
		if data.Account != "bank" {
			require.GreaterOrEqual(h, balances[data.Account], 0)
		}
	})
	return balances
}

func (h ruleHarness) rejected(err error, reason string) {
	h.Helper()
	require.Equal(h, statuscode.FailedPrecondition, statuscode.CodeOf(err), "%v", err)
	require.ErrorContains(h, err, reason)
}

func TestLedger(t *testing.T) {
	h := newBank(t, "a", "b")
	h.accept(posting("j1", "a", "b", 30))
	require.Equal(t, map[string]int{"bank": -200, "a": 70, "b": 130}, h.balances())
	before := h.count()

	h.rejected(h.save(posting("j2", "a", "b", 71)), "enough money")
	h.rejected(h.save(posting("j2", "a", "b", -5)), "is not negative")
	h.rejected(h.save(posting("j2", "a", "nobody", 5)), `no earlier event matches "account"`)
	h.rejected(h.save(openAccount("a"), posting("j1", "a", "b", 30)), "already used by a different save")
	h.rejected(h.save(ruleEvent("AccountPosted", `{"account":"a","balance":"1000"}`)), "callers cannot save this type")
	forged := openAccount("c")
	forged.MetadataJSON = `{"$recorded_by":{"rule":"post-account"}}`
	require.Equal(t, statuscode.InvalidArgument, statuscode.CodeOf(h.save(forged)))
	require.Equal(t, before, h.count(), "a rejected save stores nothing")
	for _, rule := range storagecontract.LedgerRules {
		require.Empty(t, h.dryRun(rule, 10).Violations)
	}
	h.accept(posting("j2", "a", "a", 70))
	require.Equal(t, 70, h.balances()["a"])
}

// A caller that lost the reply sends the same save again.
func TestRepeatedSave(t *testing.T) {
	h := newBank(t, "a", "b")
	save := func(checks []eventstore.ConsistencyCheck, events ...eventstore.PreparedEvent) (string, int64, error) {
		return h.saver.SavePrepared(t.Context(), events, gcBoundary, checks)
	}
	note := ruleEvent("Note", `{"n":1}`)
	// The save itself makes its own check stale.
	checks := []eventstore.ConsistencyCheck{{
		Criteria: []eventstore.ReadCriterion{{Tags: []eventstore.ReadTag{{Key: "journal", Value: "j1"}}}},
		Position: eventstore.NotExistsPosition(),
	}}
	commit, last, err := save(checks, note, posting("j1", "a", "b", 1), note, posting("j2", "a", "b", 2))
	require.NoError(t, err)
	h.accept(posting("j3", "a", "b", 3))
	stored := h.count()
	h.pool.activeRules = nil // the state of a newly opened boundary
	again := posting("j2", "a", "b", 2)
	again.MetadataJSON = `{"trace":"another attempt"}`
	for range 2 {
		againCommit, againLast, err := save(checks, note, posting("j1", "a", "b", 1), note, again)
		require.NoError(t, err)
		require.Equal(t, commit, againCommit)
		require.Equal(t, last, againLast)
	}
	_, _, err = save(checks, posting("j1", "a", "b", 1))
	h.rejected(err, `journal "j1" is already used by a different save`)
	_, _, err = save(checks, posting("j9", "a", "b", 1))
	require.Equal(t, statuscode.AlreadyExists, statuscode.CodeOf(err), "%v", err)
	require.Equal(t, stored, h.count())

	// Twice in one group, and once after a refused save with the same id.
	errs, err := h.flush(
		eventstore.PreparedEventBatch{posting("j4", "a", "b", 1000)},
		eventstore.PreparedEventBatch{posting("j4", "a", "b", 4)},
		eventstore.PreparedEventBatch{posting("j4", "a", "b", 4)},
		eventstore.PreparedEventBatch{posting("j4", "a", "b", 5)},
		eventstore.PreparedEventBatch{posting("j5", "a", "b", 5)},
	)
	require.NoError(t, err)
	h.rejected(errs[0], "enough money")
	require.NoError(t, errs[1])
	require.NoError(t, errs[2])
	h.rejected(errs[3], "already used")
	require.NoError(t, errs[4])
	require.Equal(t, stored+6, h.count())
	require.Equal(t, 100-1-2-3-4-5, h.balances()["a"])
}

func TestFactsShareTheSave(t *testing.T) {
	h := newBank(t, "a", "b")
	h.pool.activeRules = nil // rules loaded from the log know their positions too
	commit, last, err := h.saver.SavePrepared(t.Context(), eventstore.PreparedEventBatch{
		posting("j1", "a", "b", 1), ruleEvent("Note", `{}`), posting("j2", "b", "a", 2), defineRule(usernameRule),
	}, gcBoundary, nil)
	require.NoError(t, err)
	require.Equal(t, fmt.Sprint(last), commit)

	var rulePosition int64
	h.rows(`SELECT global_id FROM orisun_es_event WHERE event_type = '$RuleDefined' AND data ->> 'rule' = 'post-account'`, func(stmt *sqlite.Stmt) {
		rulePosition = stmt.ColumnInt64(0)
	})
	recorded := fmt.Sprintf(`{"$recorded_by":{"rule":"post-account","commit_position":%d,"prepare_position":%[1]d},"user":"ada"}`, rulePosition)
	want := []string{"PostJournal", "AccountPosted", "AccountPosted", "Note", "PostJournal", "AccountPosted", "AccountPosted", "$RuleDefined"}
	position := last - int64(len(want))
	h.rows(fmt.Sprintf("SELECT global_id, transaction_id, write_id, event_type, metadata FROM orisun_es_event WHERE global_id > %d ORDER BY global_id", position), func(stmt *sqlite.Stmt) {
		require.NotEmpty(t, want)
		position++
		require.Equal(t, []int64{position, last, last}, []int64{stmt.ColumnInt64(0), stmt.ColumnInt64(1), stmt.ColumnInt64(2)})
		require.Equal(t, want[0], stmt.ColumnText(3))
		if want[0] == "AccountPosted" {
			require.Equal(t, recorded, stmt.ColumnText(4))
		}
		want = want[1:]
	})
	require.Empty(t, want)
	h.accept(registered("ada"))
	h.violates(h.save(registered("ada")))
	require.EqualValues(t, last, h.pool.activeRules.For("UserRegistered")[0].Position().PreparePosition)
}

func TestConcurrentPostingsKeepTheTotal(t *testing.T) {
	accounts := []string{"a", "b", "c"}
	h := newBank(t, accounts...)
	var wg sync.WaitGroup
	for worker := range 16 {
		wg.Go(func() {
			rng := rand.New(rand.NewSource(int64(worker)))
			for i := range 25 {
				event := posting(fmt.Sprintf("%d-%d", worker, i), accounts[rng.Intn(3)], accounts[rng.Intn(3)], 1+rng.Intn(80))
				var repeats sync.WaitGroup
				for range 1 + rng.Intn(2) {
					repeats.Go(func() {
						if err := h.save(event); err != nil && statuscode.CodeOf(err) != statuscode.FailedPrecondition {
							t.Error(err)
						}
					})
				}
				repeats.Wait()
			}
		})
	}
	wg.Wait()
	balances := h.balances()
	require.Equal(t, 300, balances["a"]+balances["b"]+balances["c"])
	h.rows("SELECT data ->> 'journal' FROM orisun_es_event WHERE event_type = 'PostJournal' GROUP BY 1 HAVING COUNT(*) > 1", func(stmt *sqlite.Stmt) {
		t.Errorf("journal %s was posted twice", stmt.ColumnText(0))
	})
}

func BenchmarkSqlite_LedgerRules(b *testing.B) {
	const batch, accounts = 128, 1000
	saver, _, admin, teardown := setupBenchmarkPools(b)
	defer teardown()
	require.NoError(b, admin.CreateBoundaryIndex(b.Context(), benchBoundary, "account", textFields("account", "__eventType"), nil, "AND"))
	require.NoError(b, admin.CreateBoundaryIndex(b.Context(), benchBoundary, "journal", textFields("journal", "__eventType"), nil, "AND"))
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
	var first []eventstore.PreparedEvent
	for _, rule := range storagecontract.LedgerRules {
		first = append(first, defineRule(rule))
	}
	first = append(first, openAccount("bank"))
	for i := range accounts {
		first = append(first, openAccount(fmt.Sprint(i)), posting(fmt.Sprintf("start-%d", i), "bank", fmt.Sprint(i), 1<<40))
	}
	flush(first)
	next := 0
	move := func(n int) {
		events := make([]eventstore.PreparedEvent, n)
		for i := range events {
			events[i] = posting(fmt.Sprint(next), fmt.Sprint(next%accounts), fmt.Sprint((next+7)%accounts), 1)
			next++
		}
		flush(events)
	}
	move(3000)
	b.ResetTimer()
	for range b.N {
		move(batch)
	}
	b.ReportMetric(float64(b.Elapsed().Microseconds())/float64(b.N*batch), "us/save")
}
