package sqlite

import (
	"fmt"
	"math/rand"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/OrisunLabs/Orisun/internal/statuscode"
	"github.com/OrisunLabs/Orisun/internal/storagecontract"
	eventstore "github.com/OrisunLabs/Orisun/orisun"
	"github.com/goccy/go-json"
	"github.com/stretchr/testify/require"
	"zombiezen.com/go/sqlite"
	"zombiezen.com/go/sqlite/sqlitex"
)

func newBank(t *testing.T, accounts ...string) (ruleHarness, storagecontract.Bank) {
	h, bank := newRuleHarness(t), storagecontract.Bank{}
	for _, rule := range storagecontract.LedgerRules {
		h.accept(defineRule(rule))
	}
	h.accept(storagecontract.OpenAccount("bank"))
	for i, account := range accounts {
		h.accept(storagecontract.OpenAccount(account))
		var events eventstore.PreparedEventBatch
		events, bank = bank.Move(fmt.Sprintf("start-%d", i), "bank", account, 100)
		h.accept(events...)
	}
	return h, bank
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
func (h ruleHarness) balances() storagecontract.Bank {
	h.Helper()
	balances := storagecontract.Bank{}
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

func TestLedger(t *testing.T) {
	h, bank := newBank(t, "a", "b")
	first, bank := bank.Move("j1", "a", "b", 30)
	h.accept(first...)
	require.Equal(t, storagecontract.Bank{"bank": -200, "a": 70, "b": 130}, h.balances())
	before := h.count()

	refused := func(reason, journal, from, to string, amount int) {
		t.Helper()
		events, _ := bank.Move(journal, from, to, amount)
		h.rejected(h.save(events...), reason)
	}
	refused("enough money", "j2", "a", "b", 71)
	refused("is not negative", "j2", "a", "b", -5)
	refused(`no earlier event matches "account"`, "j2", "a", "nobody", 5)
	refused("journal is new", "j1", "a", "b", 30)
	h.rejected(h.save(ruleEvent("AccountPosted", `{"journal":"j1","account":"a","debit":"0","credit":"0","balance":"1000"}`)), "balance is right")
	require.Equal(t, before, h.count(), "a rejected save stores nothing")
	for _, rule := range storagecontract.LedgerRules {
		require.Empty(t, h.dryRun(rule, 10).Violations)
	}
	same, _ := bank.Move("j2", "a", "a", 70)
	h.accept(same...)
	require.Equal(t, 70, h.balances()["a"])
}

// Callers read balances and post without an observation. The rules refuse every
// posting that another one overtook.
func TestConcurrentPostingsKeepTheTotal(t *testing.T) {
	accounts := []string{"a", "b", "c"}
	h, _ := newBank(t, accounts...)
	var wg sync.WaitGroup
	var accepted, refused atomic.Int64
	for worker := range 8 {
		wg.Go(func() {
			rng := rand.New(rand.NewSource(int64(worker)))
			for i := range 25 {
				events, _ := h.balances().Move(fmt.Sprintf("%d-%d", worker, i), accounts[rng.Intn(3)], accounts[rng.Intn(3)], 1+rng.Intn(80))
				switch err := h.save(events...); {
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
	balances := h.balances()
	require.Equal(t, 300, balances["a"]+balances["b"]+balances["c"])
	require.Positive(t, accepted.Load())
	require.Positive(t, refused.Load())
}

func BenchmarkSqlite_LedgerRules(b *testing.B) {
	const batch, accounts = 128, 1000
	saver, _, admin, teardown := setupBenchmarkPools(b)
	defer teardown()
	require.NoError(b, admin.CreateBoundaryIndex(b.Context(), benchBoundary, "account", textFields("account", "__eventType"), nil, "AND"))
	require.NoError(b, admin.CreateBoundaryIndex(b.Context(), benchBoundary, "journal", textFields("journal", "__eventType"), nil, "AND"))
	flush := func(saves []eventstore.PreparedEventBatch) {
		live := make([]preparedSQLiteSave, len(saves))
		for i, events := range saves {
			var err error
			live[i], err = prepareSQLiteSave(b.Context(), events, nil)
			require.NoError(b, err)
		}
		outcomes, err := saver.executeBatch(b.Context(), benchBoundary, live)
		require.NoError(b, err)
		for _, outcome := range outcomes {
			require.NoError(b, outcome.err)
		}
	}
	bank := storagecontract.Bank{}
	var first []eventstore.PreparedEventBatch
	for _, rule := range storagecontract.LedgerRules {
		first = append(first, eventstore.PreparedEventBatch{defineRule(rule)})
	}
	first = append(first, eventstore.PreparedEventBatch{storagecontract.OpenAccount("bank")})
	post := func(journal, from, to string, amount int) (events eventstore.PreparedEventBatch) {
		events, bank = bank.Move(journal, from, to, amount)
		return events
	}
	for i := range accounts {
		first = append(first, eventstore.PreparedEventBatch{storagecontract.OpenAccount(fmt.Sprint(i))}, post(fmt.Sprintf("start-%d", i), "bank", fmt.Sprint(i), 1<<40))
	}
	flush(first)
	next := 0
	move := func(n int) {
		saves := make([]eventstore.PreparedEventBatch, n)
		for i := range saves {
			saves[i] = post(fmt.Sprint(next), fmt.Sprint(next%accounts), fmt.Sprint((next+7)%accounts), 1)
			next++
		}
		b.StartTimer()
		flush(saves)
		b.StopTimer()
	}
	move(3000)
	b.ResetTimer()
	b.StopTimer() // the caller's bookkeeping is not part of a save
	for range b.N {
		move(batch)
	}
	b.ReportMetric(float64(b.Elapsed().Microseconds())/float64(b.N*batch), "us/save")
}
