package sqlite

import (
	"fmt"
	"math/rand"
	"sync"
	"testing"

	"github.com/OrisunLabs/Orisun/internal/statuscode"
	eventstore "github.com/OrisunLabs/Orisun/orisun"
	"github.com/goccy/go-json"
	"github.com/stretchr/testify/require"
	"zombiezen.com/go/sqlite"
	"zombiezen.com/go/sqlite/sqlitex"
)

const accountLookup = `"account":[{"__eventType":"AccountOpened","account":{"$event":"account"}},
  {"__eventType":"AccountDebited","account":{"$event":"account"}},{"__eventType":"AccountCredited","account":{"$event":"account"}}]`

// transferRules are the whole logic of an application that moves money. Every
// debit and credit names the transfer it belongs to, so saving one directly
// cannot move money that no transfer moved, nor repeat one that did.
var transferRules = []string{
	`{"rule":"open-account","on":"AccountOpened","latest":{` + accountLookup + `},"compute":{"balance":0},
	  "require":[{"$not":{"$equal":[{"$latest":"account.account"},{"$event":"account"}]}}]}`,
	`{"rule":"transfer","on":"MoneyTransferred","latest":{"same":[{"__eventType":"MoneyTransferred","transfer":{"$event":"transfer"}}]},
	  "require":[{"$less_than":[0,{"$event":"amount"}]},{"$not":{"$equal":[{"$latest":"same.transfer"},{"$event":"transfer"}]}}],
	  "emit":[{"__eventType":"AccountDebited","account":{"$event":"from"},"amount":{"$event":"amount"},"transfer":{"$event":"transfer"}},
	          {"__eventType":"AccountCredited","account":{"$event":"to"},"amount":{"$event":"amount"},"transfer":{"$event":"transfer"}}]}`,
	accountChange("debit", "AccountDebited", "from", "$subtract"),
	accountChange("credit", "AccountCredited", "to", "$add"),
}

func accountChange(rule, eventType, side, operator string) string {
	overdraft := ""
	if operator == "$subtract" {
		// "bank" lends the first money.
		overdraft = `,{"$any":[{"$at_most":[0,{"$event":"balance"}]},{"$equal":[{"$event":"account"},"bank"]}]}`
	}
	return fmt.Sprintf(`{"rule":%q,"on":%[2]q,"latest":{`+accountLookup+`,
	  "transfer":[{"__eventType":"MoneyTransferred","transfer":{"$event":"transfer"}}],
	  "same":[{"__eventType":%[2]q,"transfer":{"$event":"transfer"}}]},
	  "compute":{"balance":{%[4]q:[{"$latest":"account.balance"},{"$event":"amount"}]}},
	  "require":[{"$equal":[{"$latest":"transfer.%[3]s"},{"$event":"account"}]},{"$equal":[{"$latest":"transfer.amount"},{"$event":"amount"}]},
	             {"$not":{"$equal":[{"$latest":"same.transfer"},{"$event":"transfer"}]}}`+overdraft+`]}`, rule, eventType, side, operator)
}

func openAccount(name string) eventstore.PreparedEvent {
	return ruleEvent("AccountOpened", fmt.Sprintf(`{"account":%q}`, name))
}

func transfer(id, from, to string, amount int) eventstore.PreparedEvent {
	return eventstore.PreparedEvent{EventType: "MoneyTransferred", MetadataJSON: `{"user":"ada"}`,
		DataJSON: fmt.Sprintf(`{"transfer":%q,"from":%q,"to":%q,"amount":%d}`, id, from, to, amount)}
}

func newBank(t *testing.T, accounts ...string) ruleHarness {
	h := newRuleHarness(t)
	for _, rule := range transferRules {
		h.accept(defineRule(rule))
	}
	h.accept(openAccount("bank"))
	for i, account := range accounts {
		h.accept(openAccount(account))
		h.accept(transfer(fmt.Sprintf("start-%d", i), "bank", account, 100))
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

// balances recounts every account and compares each recorded balance.
func (h ruleHarness) balances() map[string]int {
	h.Helper()
	balances := map[string]int{}
	h.rows("SELECT event_type, data FROM orisun_es_event WHERE event_type LIKE 'Account%' ORDER BY global_id", func(stmt *sqlite.Stmt) {
		var data struct {
			Account         string
			Amount, Balance int
		}
		require.NoError(h, json.Unmarshal([]byte(stmt.ColumnText(1)), &data))
		if stmt.ColumnText(0) == "AccountDebited" {
			data.Amount = -data.Amount
		}
		balances[data.Account] += data.Amount
		require.Equal(h, balances[data.Account], data.Balance)
		if data.Account != "bank" {
			require.GreaterOrEqual(h, data.Balance, 0)
		}
	})
	return balances
}

func (h ruleHarness) rejected(err error, reason string) {
	h.Helper()
	require.Equal(h, statuscode.FailedPrecondition, statuscode.CodeOf(err), "%v", err)
	require.ErrorContains(h, err, reason)
}

func TestTransferApplication(t *testing.T) {
	h := newBank(t, "a", "b")
	h.accept(transfer("t1", "a", "b", 30))
	require.Equal(t, map[string]int{"bank": -200, "a": 70, "b": 130}, h.balances())
	before := h.count()

	h.rejected(h.save(transfer("t1", "a", "b", 30)), `rule "transfer"`) // a repeated request
	h.rejected(h.save(transfer("t2", "a", "b", 71)), `rule "debit"`)
	h.rejected(h.save(transfer("t2", "a", "b", -5)), `rule "transfer"`)
	h.rejected(h.save(transfer("t2", "a", "nobody", 5)), `rule "credit"`)
	h.rejected(h.save(openAccount("a")), `rule "open-account"`)

	// Saving the parts of a transfer directly cannot create money.
	credit := func(id, account string, amount int) error {
		return h.save(ruleEvent("AccountCredited", fmt.Sprintf(`{"transfer":%q,"account":%q,"amount":%d}`, id, account, amount)))
	}
	h.rejected(credit("t1", "b", 30), `rule "credit"`)
	h.rejected(credit("t1", "a", 30), `rule "credit"`)
	h.rejected(credit("t9", "a", 30), `rule "credit"`)
	require.Equal(t, before, h.count(), "a rejected save stores nothing")

	h.accept(transfer("t2", "a", "a", 70))
	require.Equal(t, 70, h.balances()["a"])
}

func TestEmittedEventsShareTheSave(t *testing.T) {
	h := newBank(t, "a", "b")
	h.pool.activeRules = nil // rules loaded from the log know their positions too
	commit, last, err := h.saver.SavePrepared(t.Context(), eventstore.PreparedEventBatch{
		transfer("t1", "a", "b", 1), ruleEvent("Note", `{}`), transfer("t2", "b", "a", 2), defineRule(usernameRule),
	}, gcBoundary, nil)
	require.NoError(t, err)
	require.Equal(t, fmt.Sprint(last), commit)

	var rulePosition int64
	h.rows(`SELECT global_id FROM orisun_es_event WHERE event_type = '$RuleDefined' AND data ->> 'rule' = 'transfer'`, func(stmt *sqlite.Stmt) {
		rulePosition = stmt.ColumnInt64(0)
	})
	emitted := fmt.Sprintf(`{"$emitted_by":{"rule":"transfer","commit_position":%d,"prepare_position":%[1]d},"user":"ada"}`, rulePosition)
	want := []string{
		"MoneyTransferred", "AccountDebited", "AccountCredited", "Note", "MoneyTransferred", "AccountDebited", "AccountCredited", "$RuleDefined",
	}
	position := last - int64(len(want))
	h.rows(fmt.Sprintf("SELECT global_id, transaction_id, write_id, event_type, metadata FROM orisun_es_event WHERE global_id > %d ORDER BY global_id", position), func(stmt *sqlite.Stmt) {
		require.NotEmpty(t, want)
		position++
		require.Equal(t, []int64{position, last, last}, []int64{stmt.ColumnInt64(0), stmt.ColumnInt64(1), stmt.ColumnInt64(2)})
		require.Equal(t, want[0], stmt.ColumnText(3))
		if want[0] == "AccountDebited" || want[0] == "AccountCredited" {
			require.Equal(t, emitted, stmt.ColumnText(4))
		}
		want = want[1:]
	})
	require.Empty(t, want)
	h.accept(registered("ada"))
	h.violates(h.save(registered("ada")))
	require.EqualValues(t, last, h.pool.activeRules.For("UserRegistered")[0].Position().PreparePosition)
}

func TestConcurrentTransfersKeepTheTotal(t *testing.T) {
	accounts := []string{"a", "b", "c"}
	h := newBank(t, accounts...)
	var wg sync.WaitGroup
	for worker := range 16 {
		wg.Go(func() {
			rng := rand.New(rand.NewSource(int64(worker)))
			for i := range 25 {
				err := h.save(transfer(fmt.Sprintf("%d-%d", worker, i), accounts[rng.Intn(3)], accounts[rng.Intn(3)], 1+rng.Intn(80)))
				if err != nil && statuscode.CodeOf(err) != statuscode.FailedPrecondition {
					t.Error(err)
				}
			}
		})
	}
	wg.Wait()
	balances := h.balances()
	require.Equal(t, 300, balances["a"]+balances["b"]+balances["c"])
}

func BenchmarkSqlite_TransferRules(b *testing.B) {
	const batch, accounts = 128, 1000
	saver, _, admin, teardown := setupBenchmarkPools(b)
	defer teardown()
	require.NoError(b, admin.CreateBoundaryIndex(b.Context(), benchBoundary, "account", textFields("account", "__eventType"), nil, "AND"))
	require.NoError(b, admin.CreateBoundaryIndex(b.Context(), benchBoundary, "transfer", textFields("transfer", "__eventType"), nil, "AND"))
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
	for _, rule := range transferRules {
		first = append(first, defineRule(rule))
	}
	first = append(first, openAccount("bank"))
	for i := range accounts {
		first = append(first, openAccount(fmt.Sprint(i)), transfer(fmt.Sprintf("start-%d", i), "bank", fmt.Sprint(i), 1<<40))
	}
	flush(first)
	next := 0
	move := func(n int) {
		events := make([]eventstore.PreparedEvent, n)
		for i := range events {
			events[i] = transfer(fmt.Sprint(next), fmt.Sprint(next%accounts), fmt.Sprint((next+7)%accounts), 1)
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
