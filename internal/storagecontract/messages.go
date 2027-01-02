package storagecontract

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	coreeventstore "github.com/OrisunLabs/Orisun/eventstore"
	"github.com/OrisunLabs/Orisun/internal/statuscode"
	"github.com/OrisunLabs/Orisun/orisun"
	"github.com/OrisunLabs/Orisun/views"
	"github.com/goccy/go-json"
	"github.com/stretchr/testify/require"
)

// A bank asks a ledger to post, and the ledger answers. Each keeps a list of
// what it still has to send.
var (
	bankDefinitions = [][2]string{
		{"$RuleDefined", `{"rule":"order","on":"OrderPosting","id":"posting","record":[{"__eventType":"PostingOrdered","posting":{"$":"event.posting"},"amount":{"$":"event.amount"}}]}`},
		{"$RuleDefined", `{"rule":"sent","on":"PostingSent","id":"posting"}`},
		{"$RuleDefined", `{"rule":"answer","on":"RecordAnswer","id":"posting","record":[{"__eventType":"PostingDone","posting":{"$":"event.posting"},"balance":{"$":"event.balance"}}]}`},
		{"$ViewDefined", `{"view":"to-send","key":["posting"],"on":{"PostingOrdered":{"rows":{"posting":{"$":"event.posting"}},"set":{"amount":{"$":"event.amount"}}},
		  "PostingSent":{"rows":{"posting":{"$":"event.posting"}},"remove":true}}}`},
	}
	ledgerDefinitions = [][2]string{
		{"$RuleDefined", `{"rule":"post","on":"PostJournal","id":"journal","find":{"last":[{"__eventType":"JournalPosted"}]},
		  "record":[{"__eventType":"JournalPosted","journal":{"$":"event.journal"},"balance":{"$add":[{"$default":[{"$":"last.balance"},0]},{"$":"event.amount"}]}}]}`},
		{"$RuleDefined", `{"rule":"answered","on":"AnswerSent","id":"journal"}`},
		{"$ViewDefined", `{"view":"to-answer","key":["journal"],"on":{"JournalPosted":{"rows":{"journal":{"$":"event.journal"}},"set":{"balance":{"$":"event.balance"}}},
		  "AnswerSent":{"rows":{"journal":{"$":"event.journal"}},"remove":true}}}`},
	}
)

func sendReaction(to string) string {
	return fmt.Sprintf(`{"reaction":"send","for":"to-send","save":{"__eventType":"PostJournal","journal":{"$":"row.posting"},"amount":{"$":"row.amount"}},
	  "to":%q,"then":{"__eventType":"PostingSent","posting":{"$":"row.posting"}}}`, to)
}

func answerReaction(to string) string {
	return fmt.Sprintf(`{"reaction":"answer","for":"to-answer","save":{"__eventType":"RecordAnswer","posting":{"$":"row.journal"},"balance":{"$":"row.balance"}},
	  "to":%q,"then":{"__eventType":"AnswerSent","journal":{"$":"row.journal"}}}`, to)
}

// Messages checks reactions that save to another boundary. Both boundaries must
// be empty.
func Messages(t *testing.T, store *orisun.OrisunServer, previews ReactionStore, bank, ledger string) {
	b, l := &viewClient{t: t, store: store, boundary: bank}, &viewClient{t: t, store: store, boundary: ledger}
	number := func(boundary, eventType string) int { return len(eventsOf(t, store, boundary, eventType)) }
	becomes := func(t *testing.T, want int, boundary, eventType string) {
		t.Helper()
		require.Eventually(t, func() bool { return number(boundary, eventType) == want }, 15*time.Second, 10*time.Millisecond, "%d %s", want, eventType)
	}
	for _, definition := range bankDefinitions {
		require.NoError(t, b.save(definition[0], definition[1]))
	}
	require.NoError(t, b.save("OrderPosting", `{"posting":"p1","amount":5}`))
	blocked := func(i int) (reason string) {
		var was struct{ Reason string }
		require.NoError(t, json.Unmarshal([]byte(eventsOf(t, store, bank, orisun.ReactionBlockedEventType)[i].Data), &was))
		return was.Reason
	}

	t.Run("waits for a boundary that can answer", func(t *testing.T) {
		_, err := b.read(coreeventstore.ViewRead{Name: "to-send"}, 0)
		require.NoError(t, err)
		_, err = previews.PreviewReaction(t.Context(), bank, sendReaction(ledger), 5)
		require.Equal(t, statuscode.FailedPrecondition, statuscode.CodeOf(err), "%v", err)
		require.ErrorContains(t, err, "a rule on PostJournal with an id is required")
		_, err = previews.PreviewReaction(t.Context(), bank, sendReaction("nowhere"), 5)
		require.Equal(t, statuscode.FailedPrecondition, statuscode.CodeOf(err), "%v", err)
		require.NoError(t, b.save(orisun.ReactionDefinedEventType, sendReaction(ledger)))
		becomes(t, 1, bank, orisun.ReactionBlockedEventType)
		require.Contains(t, blocked(0), "a rule on PostJournal with an id is required")
		require.Zero(t, number(ledger, "PostJournal"))

		for _, definition := range ledgerDefinitions {
			require.NoError(t, l.save(definition[0], definition[1]))
		}
		becomes(t, 1, bank, "PostingSent")
		require.Equal(t, 1, number(ledger, "JournalPosted"))
		fact := eventsOf(t, store, ledger, "JournalPosted")[0]
		require.Contains(t, strings.ReplaceAll(fact.Metadata, " ", ""), fmt.Sprintf(`"boundary":%q`, bank))
	})
	t.Run("gets an answer", func(t *testing.T) {
		_, err := l.read(coreeventstore.ViewRead{Name: "to-answer"}, 0)
		require.NoError(t, err)
		var preview views.ReactionPreview
		require.Eventually(t, func() bool { // the view follows the log
			preview, err = previews.PreviewReaction(t.Context(), ledger, answerReaction(bank), 5)
			return err != nil || preview.Due == 1
		}, 15*time.Second, 10*time.Millisecond)
		require.NoError(t, err)
		require.Equal(t, "RecordAnswer", preview.Requests[0].EventType)
		require.NoError(t, l.adopt(orisun.ReactionDefinedEventType, answerReaction(bank), preview.Definitions))
		becomes(t, 1, bank, "PostingDone")
		for i := 2; i <= 40; i++ {
			require.NoError(t, b.save("OrderPosting", fmt.Sprintf(`{"posting":"p%d","amount":5}`, i)))
		}
		becomes(t, 40, ledger, "AnswerSent")
		RequireEveryMessageOnce(t, store, bank, ledger, 40)
		require.Equal(t, 1, number(bank, orisun.ReactionBlockedEventType))
	})
	t.Run("a refusal of the other boundary blocks one row", func(t *testing.T) {
		// Another application takes the number of a posting.
		require.NoError(t, l.save("PostJournal", `{"journal":"p41","amount":1}`))
		require.NoError(t, b.save("OrderPosting", `{"posting":"p41","amount":5}`))
		require.NoError(t, b.save("OrderPosting", `{"posting":"p42","amount":5}`))
		becomes(t, 2, bank, orisun.ReactionBlockedEventType)
		becomes(t, 41, bank, "PostingSent")
	})
	t.Run("follows the rules of the other boundary", func(t *testing.T) {
		require.NoError(t, l.save("$RuleRetired", `{"rule":"post"}`), "a boundary does not depend on those that write to it")
		require.NoError(t, b.save("OrderPosting", `{"posting":"p43","amount":5}`))
		becomes(t, 3, bank, orisun.ReactionBlockedEventType)
		require.Equal(t, 42, number(ledger, "PostJournal"))
		require.NoError(t, l.save(ledgerDefinitions[0][0], ledgerDefinitions[0][1]))
		becomes(t, 42, bank, "PostingSent")
	})
	t.Run("stops when retired", func(t *testing.T) {
		require.NoError(t, b.save(orisun.ReactionRetiredEventType, `{"reaction":"send"}`))
		require.NoError(t, b.save("OrderPosting", `{"posting":"p44","amount":5}`))
		before := number(ledger, "PostJournal")
		time.Sleep(time.Second) // for requests that must not be sent
		require.Equal(t, before, number(ledger, "PostJournal"))
	})
}

// OpenMessages orders postings that the reactions of both boundaries then work
// on.
func OpenMessages(t *testing.T, store *orisun.OrisunServer, bank, ledger string, postings int) {
	t.Helper()
	b, l := &viewClient{t: t, store: store, boundary: bank}, &viewClient{t: t, store: store, boundary: ledger}
	for _, c := range []struct {
		*viewClient
		id          string
		definitions [][2]string
	}{{b, "posting", bankDefinitions}, {l, "journal", ledgerDefinitions}} {
		require.NoError(t, c.save(orisun.IndexDefinedEventType, fmt.Sprintf(`{"index":"by_id","fields":[{"key":%q,"type":"text"},{"key":"__eventType","type":"text"}]}`, c.id)))
		for _, definition := range c.definitions {
			require.NoError(t, c.save(definition[0], definition[1]))
		}
	}
	for i := 1; i <= postings; i++ {
		require.NoError(t, b.save("OrderPosting", fmt.Sprintf(`{"posting":"p%d","amount":5}`, i)))
	}
	require.NoError(t, l.save(orisun.ReactionDefinedEventType, answerReaction(bank)))
	require.NoError(t, b.save(orisun.ReactionDefinedEventType, sendReaction(ledger)))
}

// CountMessages returns how many messages either boundary has dealt with. Each
// posting is two.
func CountMessages(ctx context.Context, store *orisun.OrisunServer, bank, ledger string) (sent int, err error) {
	for boundary, eventType := range map[string]string{bank: "PostingSent", ledger: "AnswerSent"} {
		err := store.Query(ctx, coreeventstore.QueryRequest{Boundary: boundary, Query: coreeventstore.Query{Criteria: []coreeventstore.Criterion{where(orisun.EventTypeKey, "", eventType)}}},
			func(_ context.Context, response coreeventstore.QueryResponse) error {
				if response.Event != nil {
					sent++
				}
				return nil
			})
		if err != nil {
			return sent, err
		}
	}
	return sent, nil
}

// RequireEveryMessageOnce checks that each posting was posted once and has the
// answer of the ledger.
func RequireEveryMessageOnce(t *testing.T, store *orisun.OrisunServer, bank, ledger string, postings int) {
	t.Helper()
	balances := make(map[string]int)
	for i, event := range eventsOf(t, store, ledger, "JournalPosted") {
		var fact struct {
			Journal string
			Balance int
		}
		require.NoError(t, json.Unmarshal([]byte(event.Data), &fact))
		require.Equal(t, 5*(i+1), fact.Balance)
		balances[fact.Journal] = fact.Balance
	}
	require.Len(t, balances, postings)
	done := eventsOf(t, store, bank, "PostingDone")
	require.Len(t, done, postings)
	for _, event := range done {
		var fact struct {
			Posting string
			Balance int
		}
		require.NoError(t, json.Unmarshal([]byte(event.Data), &fact))
		require.Equal(t, balances[fact.Posting], fact.Balance, fact.Posting)
		delete(balances, fact.Posting)
	}
	require.Empty(t, balances)
}
