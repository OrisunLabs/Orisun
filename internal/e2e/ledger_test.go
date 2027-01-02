package e2e

import (
	"context"
	"fmt"
	"math/rand"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/goccy/go-json"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/OrisunLabs/Orisun/eventstore"
	"github.com/OrisunLabs/Orisun/orisun"
)

// TestLedgerWorkload drives a double-entry general ledger — the canonical CCC
// workload — through the embedded API, so the same test runs against every
// backend:
//
//   - every event carries the account's resulting balance, so a command reads
//     only the LATEST event per account (Count=1 DESC through the index), not
//     the whole history — the CCC check is what makes the carried balance
//     trustworthy, because any concurrent write to either account invalidates
//     the save,
//   - every transfer appends a TransferDebited + TransferCredited pair in ONE
//     save (atomicity across two accounts),
//   - the consistency context is "either account touched" (two OR'd criteria),
//   - workers race on a small account set and retry on CodeAlreadyExists.
//
// Afterwards it audits the full event log for the invariants a real ledger
// cannot violate:
//
//  1. every event's carried balance equals the balance recomputed by replay —
//     a mismatch means a command read a stale balance that CCC should have
//     rejected,
//  2. no account's running balance ever goes negative at any point in its
//     history,
//  3. money is conserved: final balances sum to the seeded total,
//  4. every transfer id appears as exactly one debit and one credit of equal
//     amount (batch atomicity),
//  5. per-account criteria reads return strictly increasing positions.
func TestLedgerWorkload(t *testing.T) {
	cfg := ledgerWorkloadConfig{
		accounts:           8,
		initialBalance:     1000,
		workers:            6,
		transfersPerWorker: 15,
		maxAttempts:        200,
	}
	forEachBackend(t, func(t *testing.T, d deployment) {
		runLedgerWorkload(t, d.startWith(t, "ledger"), cfg)
	})
}

type ledgerWorkloadConfig struct {
	accounts           int
	initialBalance     int64
	workers            int
	transfersPerWorker int
	maxAttempts        int
}

func runLedgerWorkload(t *testing.T, store embeddedStore, cfg ledgerWorkloadConfig) {
	t.Helper()
	ctx := context.Background()
	const boundary = "ledger"

	accountID := func(i int) string { return fmt.Sprintf("acct-%02d", i) }
	// The index serves criteria reads and consistency checks.
	require.NoError(t, store.CreateBoundaryIndex(ctx, boundary, "account",
		[]orisun.BoundaryIndexField{{JsonKey: "account_id", ValueType: "text"}}, nil, orisun.IndexCombinatorAND))

	type entry struct {
		eventType string
		accountID string
		amount    int64
		balance   int64
		transfer  string
	}
	decodeEntry := func(event orisun.ReadEvent) entry {
		data := map[string]any{}
		if err := json.Unmarshal([]byte(event.Data), &data); err != nil {
			t.Fatalf("decode event at %d/%d: %v", event.CommitPosition, event.PreparePosition, err)
		}
		amount, _ := data["amount"].(float64)
		balance, _ := data["balance"].(float64)
		account, _ := data["account_id"].(string)
		transfer, _ := data["transfer_id"].(string)
		return entry{
			eventType: event.EventType,
			accountID: account,
			amount:    int64(amount),
			balance:   int64(balance),
			transfer:  transfer,
		}
	}
	apply := func(balance int64, e entry) int64 {
		switch e.eventType {
		case "AccountOpened", "TransferCredited":
			return balance + e.amount
		case "TransferDebited":
			return balance - e.amount
		default:
			return balance
		}
	}
	// Seed accounts: consistency context "this account is still empty".
	for i := 0; i < cfg.accounts; i++ {
		notExists := orisun.NotExistsPosition()
		_, err := store.SaveEventsV2(ctx, []orisun.EventWithMapTags{
			event("AccountOpened", map[string]any{
				"account_id": accountID(i),
				"amount":     cfg.initialBalance,
				"balance":    cfg.initialBalance,
			}),
		}, boundary, []*orisun.ConsistencyObservation{{Position: &notExists, Query: matching("account_id", accountID(i))}})
		if err != nil {
			t.Fatalf("open account %d: %v", i, err)
		}
	}

	// readContext fetches each account's latest event — whose carried balance
	// IS the account state — through GetLatestByCriteria, which assembles the
	// whole context from ONE server-side read snapshot and returns the
	// context position to use as the optimistic-lock token. Assembling the
	// same context from independent GetEvents calls is not equivalent: an
	// event can commit between the calls with a position below the observed
	// maximum, and a scalar expected position cannot detect that.
	readContext := func(src, dst string) (srcBal, dstBal int64, observed *orisun.Position, err error) {
		batch, err := store.GetLatestByCriteria(ctx, orisun.LatestByCriteriaQuery{Boundary: boundary, Criteria: latest("account_id", src, dst)})
		if err != nil {
			return 0, 0, nil, err
		}
		if len(batch.Matches) != 2 || !batch.Matches[0].Found || !batch.Matches[1].Found {
			return 0, 0, nil, fmt.Errorf("context for %s/%s incomplete: %v", src, dst, batch.Matches)
		}
		return decodeEntry(batch.Matches[0].Event).balance, decodeEntry(batch.Matches[1].Event).balance,
			&orisun.Position{CommitPosition: batch.ContextCommitPosition, PreparePosition: batch.ContextPreparePosition}, nil
	}

	var transferred, declined, conflicts int64
	var wg sync.WaitGroup
	errs := make(chan error, cfg.workers)
	for w := 0; w < cfg.workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(int64(w) + 42))
			for i := 0; i < cfg.transfersPerWorker; i++ {
				src := accountID(rng.Intn(cfg.accounts))
				dst := accountID(rng.Intn(cfg.accounts))
				for dst == src {
					dst = accountID(rng.Intn(cfg.accounts))
				}
				amount := int64(1 + rng.Intn(50))

				attempts := 0
				for {
					attempts++
					if attempts > cfg.maxAttempts {
						errs <- fmt.Errorf("worker %d transfer %d: gave up after %d attempts (livelock?)", w, i, cfg.maxAttempts)
						return
					}
					srcBal, dstBal, last, err := readContext(src, dst)
					if err != nil {
						errs <- fmt.Errorf("read context: %w", err)
						return
					}
					if srcBal < amount {
						// Business decline: no event appended.
						atomic.AddInt64(&declined, 1)
						break
					}
					transferID := uuid.NewString()
					_, err = store.SaveEventsV2(ctx, []orisun.EventWithMapTags{
						event("TransferDebited", map[string]any{
							"account_id": src, "amount": amount, "balance": srcBal - amount, "transfer_id": transferID,
						}),
						event("TransferCredited", map[string]any{
							"account_id": dst, "amount": amount, "balance": dstBal + amount, "transfer_id": transferID,
						}),
					}, boundary, []*orisun.ConsistencyObservation{{Position: last, Query: matching("account_id", src, dst)}})
					if eventstore.CodeOf(err) == eventstore.CodeAlreadyExists {
						// Lost the race on one of the two accounts; re-read and retry.
						atomic.AddInt64(&conflicts, 1)
						continue
					}
					if err != nil {
						errs <- fmt.Errorf("transfer save: %w", err)
						return
					}
					atomic.AddInt64(&transferred, 1)
					break
				}
			}
		}(w)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	t.Logf("transfers executed=%d declined=%d optimistic conflicts retried=%d", transferred, declined, conflicts)

	// Audit the complete log in position order through paged GetEvents.
	var all orisun.ReadEventBatch
	var from *orisun.Position
	for {
		page, err := store.GetEvents(ctx, &orisun.GetEventsRequest{
			Boundary: boundary, Count: 500, Direction: orisun.Direction_ASC, FromPosition: from,
		})
		if err != nil {
			t.Fatalf("audit read: %v", err)
		}
		if len(page) == 0 {
			break
		}
		all = append(all, page...)
		next := position(page[len(page)-1])
		next.PreparePosition++
		from = &next
	}
	wantEvents := cfg.accounts + int(transferred)*2
	if len(all) != wantEvents {
		t.Fatalf("expected %d events in log, got %d", wantEvents, len(all))
	}

	// Invariants 1-3: replay running balances in order; every carried balance
	// must match the replayed truth, never go negative, and money is conserved.
	balances := map[string]int64{}
	type leg struct {
		debits, credits int
		amount          int64
	}
	legs := map[string]*leg{}
	for _, event := range all {
		e := decodeEntry(event)
		balances[e.accountID] = apply(balances[e.accountID], e)
		if e.balance != balances[e.accountID] {
			for _, ev := range all {
				d := decodeEntry(ev)
				if d.accountID == e.accountID {
					t.Logf("  %s pos=(%d,%d) type=%s amount=%d carried=%d transfer=%s",
						d.accountID, ev.CommitPosition, ev.PreparePosition,
						d.eventType, d.amount, d.balance, d.transfer)
				}
			}
			t.Fatalf("account %s event at %v carries balance %d but replay says %d — stale read slipped past CCC",
				e.accountID, position(event), e.balance, balances[e.accountID])
		}
		if balances[e.accountID] < 0 {
			t.Fatalf("account %s running balance went negative at position %v — overdraft slipped past CCC", e.accountID, position(event))
		}
		if e.transfer != "" {
			l := legs[e.transfer]
			if l == nil {
				l = &leg{amount: e.amount}
				legs[e.transfer] = l
			}
			if e.amount != l.amount {
				t.Fatalf("transfer %s legs disagree on amount: %d vs %d", e.transfer, e.amount, l.amount)
			}
			switch e.eventType {
			case "TransferDebited":
				l.debits++
			case "TransferCredited":
				l.credits++
			}
		}
	}
	var total int64
	for account, balance := range balances {
		if balance < 0 {
			t.Fatalf("account %s final balance negative: %d", account, balance)
		}
		total += balance
	}
	if want := int64(cfg.accounts) * cfg.initialBalance; total != want {
		t.Fatalf("money not conserved: total %d, want %d", total, want)
	}

	// Invariant 3: every transfer has exactly one debit and one credit.
	if len(legs) != int(transferred) {
		t.Fatalf("expected %d transfer ids, got %d", transferred, len(legs))
	}
	for id, l := range legs {
		if l.debits != 1 || l.credits != 1 {
			t.Fatalf("transfer %s has %d debits / %d credits, want 1/1", id, l.debits, l.credits)
		}
	}

	// Invariant 5: per-account criteria reads come back in strictly increasing
	// position order.
	for i := 0; i < cfg.accounts; i++ {
		history := read(t, store, boundary, matching("account_id", accountID(i)))
		for j := 1; j < len(history); j++ {
			if history[j].PreparePosition <= history[j-1].PreparePosition {
				t.Fatalf("account %s history out of order at %d", accountID(i), j)
			}
		}
	}
}
