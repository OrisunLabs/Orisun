package sqlite

import (
	"fmt"
	"testing"

	eventstore "github.com/OrisunLabs/Orisun/orisun"
	"github.com/stretchr/testify/require"
	"zombiezen.com/go/sqlite"
)

// These rules decide what the Freeze and Unfreeze Customer Account commands of
// the Ipile core banking system decide, on its events as it stores them: links
// to other events are fields of the root object whose names start with "scopes.".
var accountFreezeRules = []string{
	`{"rule":"freeze-account","on":"CustomerAccountFrozen","latest":{
	    "same":[{"__eventType":"CustomerAccountFrozen","customerAccountFrozenId":{"$event":"customerAccountFrozenId"}}],
	    "account":[{"__eventType":"CustomerAccountOpened","customerAccountOpenedId":{"$event":"scopes.customerAccountOpenedId"}}],
	    "change":[{"__eventType":["CustomerAccountFrozen","CustomerAccountUnfrozen","CustomerAccountClosed"],
	               "scopes.customerAccountOpenedId":{"$event":"scopes.customerAccountOpenedId"}}]},
	  "require":[
	    {"$any":[{"$equal":[{"$event":"effect"},"debit_block"]},{"$equal":[{"$event":"effect"},"full_block"]}]},
	    {"$not":{"$equal":[{"$latest":"same.customerAccountFrozenId"},{"$event":"customerAccountFrozenId"}]}},
	    {"$equal":[{"$latest":"account.customerAccountOpenedId"},{"$event":"scopes.customerAccountOpenedId"}]},
	    {"$not":{"$equal":[{"$latest":"change.__eventType"},"CustomerAccountClosed"]}},
	    {"$not":{"$equal":[{"$latest":"change.__eventType"},"CustomerAccountFrozen"]}}]}`,
	`{"rule":"unfreeze-account","on":"CustomerAccountUnfrozen","latest":{
	    "freeze":[{"__eventType":"CustomerAccountFrozen","customerAccountFrozenId":{"$event":"scopes.customerAccountFrozenId"}}],
	    "ended":[{"__eventType":"CustomerAccountUnfrozen","scopes.customerAccountFrozenId":{"$event":"scopes.customerAccountFrozenId"}}]},
	  "compute":{"scopes.customerAccountOpenedId":{"$latest":"freeze.scopes.customerAccountOpenedId"}},
	  "require":[{"$not":{"$equal":[{"$latest":"ended.scopes.customerAccountFrozenId"},{"$event":"scopes.customerAccountFrozenId"}]}}]}`,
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
		return ruleEvent("CustomerAccountFrozen", fmt.Sprintf(`{"customerAccountFrozenId":%q,"effect":%q,"reason":"court order","frozenBy":"staff","scopes.customerAccountOpenedId":%q}`, id, effect, account))
	}
	unfreeze := func(id, frozen string) eventstore.PreparedEvent {
		return ruleEvent("CustomerAccountUnfrozen", fmt.Sprintf(`{"customerAccountUnfrozenId":%q,"reason":"order lifted","unfrozenBy":"staff","scopes.customerAccountFrozenId":%q}`, id, frozen))
	}
	h.accept(opened(account))
	h.accept(opened(other))

	h.rejected(h.save(freeze("f1", "unknown", "full_block")), "requirement 3")
	h.rejected(h.save(freeze("f1", account, "no_block")), "requirement 1")
	h.accept(freeze("f1", account, "debit_block"))
	h.rejected(h.save(freeze("f1", other, "debit_block")), "requirement 2")
	h.rejected(h.save(freeze("f2", account, "full_block")), "requirement 5")
	h.accept(freeze("f3", other, "full_block"))

	h.rejected(h.save(unfreeze("u1", "unknown")), `no earlier event matches "freeze"`)
	h.accept(unfreeze("u1", "f1"))
	h.rows("SELECT data ->> '$.\"scopes.customerAccountOpenedId\"' FROM orisun_es_event WHERE event_type = 'CustomerAccountUnfrozen'", func(stmt *sqlite.Stmt) {
		require.Equal(t, account, stmt.ColumnText(0))
	})
	h.rejected(h.save(unfreeze("u2", "f1")), `rule "unfreeze-account"`)
	h.accept(freeze("f4", account, "full_block"))

	h.accept(ruleEvent("CustomerAccountClosed", fmt.Sprintf(`{"customerAccountClosedId":"c1","scopes.customerAccountOpenedId":%q}`, other)))
	h.rejected(h.save(freeze("f5", other, "full_block")), "requirement 4")
	for _, rule := range accountFreezeRules {
		require.Empty(t, h.dryRun(rule, 10).Violations)
	}
}
