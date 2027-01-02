package sqlite

import (
	"fmt"
	"testing"

	eventstore "github.com/OrisunLabs/Orisun/orisun"
	"github.com/stretchr/testify/require"
	"zombiezen.com/go/sqlite"
)

// These rules are the Freeze and Unfreeze Customer Account commands of the Ipile
// core banking system. They record its events as it stores them: links to other
// events are fields of the root object whose names start with "scopes.".
var accountFreezeRules = []string{
	`{"rule":"freeze-account","on":"FreezeCustomerAccount","id":"customerAccountFrozenId","find":{
	    "account":[{"__eventType":"CustomerAccountOpened","customerAccountOpenedId":{"$":"event.customerAccountOpenedId"}}],
	    "change":[{"__eventType":["CustomerAccountFrozen","CustomerAccountUnfrozen"],
	               "scopes.customerAccountOpenedId":{"$":"event.customerAccountOpenedId"}}],
	    "closure":[{"__eventType":"CustomerAccountClosed","scopes.customerAccountOpenedId":{"$":"event.customerAccountOpenedId"}}]},
	  "require":[
	    {"effect is known":{"$any":[{"$equal":[{"$":"event.effect"},"debit_block"]},{"$equal":[{"$":"event.effect"},"full_block"]}]}},
	    {"account exists":{"$equal":[{"$":"account.customerAccountOpenedId"},{"$":"event.customerAccountOpenedId"}]}},
	    {"account is not closed":{"$not":{"$equal":[{"$":"closure.__eventType"},"CustomerAccountClosed"]}}},
	    {"account is not frozen":{"$not":{"$equal":[{"$":"change.__eventType"},"CustomerAccountFrozen"]}}}],
	  "record":[{"__eventType":"CustomerAccountFrozen","customerAccountFrozenId":{"$":"event.customerAccountFrozenId"},"effect":{"$":"event.effect"},
	    "reason":{"$":"event.reason"},"frozenBy":{"$":"event.staff"},"frozenAt":{"$":"event.__dateCreated"},"scopes.customerAccountOpenedId":{"$":"event.customerAccountOpenedId"}}]}`,
	`{"rule":"unfreeze-account","on":"UnfreezeCustomerAccount","id":"customerAccountUnfrozenId","find":{
	    "freeze":[{"__eventType":"CustomerAccountFrozen","customerAccountFrozenId":{"$":"event.customerAccountFrozenId"}}],
	    "ended":[{"__eventType":"CustomerAccountUnfrozen","scopes.customerAccountFrozenId":{"$":"event.customerAccountFrozenId"}}]},
	  "require":[{"freeze has not ended":{"$not":{"$equal":[{"$":"ended.scopes.customerAccountFrozenId"},{"$":"event.customerAccountFrozenId"}]}}}],
	  "record":[{"__eventType":"CustomerAccountUnfrozen","customerAccountUnfrozenId":{"$":"event.customerAccountUnfrozenId"},"reason":{"$":"event.reason"},"unfrozenBy":{"$":"event.staff"},
	    "scopes.customerAccountFrozenId":{"$":"event.customerAccountFrozenId"},"scopes.customerAccountOpenedId":{"$":"freeze.scopes.customerAccountOpenedId"}}]}`,
}

func TestAccountFreezeApplication(t *testing.T) {
	const account, other = "019b0000-0000-7000-8000-00000000000a", "019b0000-0000-7000-8000-00000000000b"
	h := newRuleHarness(t)
	for _, rule := range accountFreezeRules {
		h.accept(defineRule(rule))
	}
	opened := func(id string) eventstore.PreparedEvent {
		return ruleEvent("CustomerAccountOpened", fmt.Sprintf(`{"customerAccountOpenedId":%q}`, id))
	}
	freeze := func(id, account, effect string) eventstore.PreparedEvent {
		return ruleEvent("FreezeCustomerAccount", fmt.Sprintf(`{"customerAccountFrozenId":%q,"effect":%q,"reason":"court order","staff":"s1","customerAccountOpenedId":%q}`, id, effect, account))
	}
	unfreeze := func(id, frozen string) eventstore.PreparedEvent {
		return ruleEvent("UnfreezeCustomerAccount", fmt.Sprintf(`{"customerAccountUnfrozenId":%q,"reason":"order lifted","staff":"s1","customerAccountFrozenId":%q}`, id, frozen))
	}
	h.accept(opened(account))
	h.accept(opened(other))

	h.rejected(h.save(freeze("f1", "unknown", "full_block")), "account exists")
	h.rejected(h.save(freeze("f1", account, "no_block")), "effect is known")
	h.accept(freeze("f1", account, "debit_block"))
	stored := h.count()
	h.accept(freeze("f1", account, "debit_block"))
	require.Equal(t, stored, h.count(), "a repeated request stores nothing")
	h.rows("SELECT date_created, data ->> 'frozenAt' FROM orisun_es_event WHERE event_type = 'CustomerAccountFrozen'", func(stmt *sqlite.Stmt) {
		require.Equal(t, stmt.ColumnText(0), stmt.ColumnText(1))
	})
	h.rejected(h.save(freeze("f1", other, "debit_block")), "already used by a different save")
	h.rejected(h.save(freeze("f2", account, "full_block")), "account is not frozen")
	h.accept(freeze("f3", other, "full_block"))

	h.rejected(h.save(unfreeze("u1", "unknown")), `no earlier event matches "freeze"`)
	h.accept(unfreeze("u1", "f1"))
	h.rows("SELECT data ->> '$.\"scopes.customerAccountOpenedId\"' FROM orisun_es_event WHERE event_type = 'CustomerAccountUnfrozen'", func(stmt *sqlite.Stmt) {
		require.Equal(t, account, stmt.ColumnText(0))
	})
	h.rejected(h.save(unfreeze("u2", "f1")), `rule "unfreeze-account"`)
	h.accept(freeze("f4", account, "full_block"))

	h.accept(ruleEvent("CustomerAccountClosed", fmt.Sprintf(`{"customerAccountClosedId":"c1","scopes.customerAccountOpenedId":%q}`, other)))
	h.rejected(h.save(freeze("f5", other, "full_block")), "account is not closed")
	// An account can be closed while frozen, and unfrozen after that.
	h.accept(unfreeze("u3", "f3"))
	h.rejected(h.save(freeze("f5", other, "full_block")), "account is not closed")
	for _, rule := range accountFreezeRules {
		require.Empty(t, h.dryRun(rule, 10).Violations)
	}
}
