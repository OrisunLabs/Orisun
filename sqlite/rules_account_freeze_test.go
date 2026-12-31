package sqlite

import (
	"fmt"
	"testing"

	"github.com/OrisunLabs/Orisun/internal/statuscode"
	eventstore "github.com/OrisunLabs/Orisun/orisun"
	"github.com/stretchr/testify/require"
)

// These rules guard the Customer Account Frozen and Customer Account Unfrozen
// events of the Ipile core banking system, as it stores them: links to other
// events are fields of the root object whose names start with "scopes.".
var accountFreezeRules = []string{
	`{"rule":"freeze-account","on":"CustomerAccountFrozen","find":{
	    "account":[{"__eventType":"CustomerAccountOpened","customerAccountOpenedId":{"$":"event.scopes.customerAccountOpenedId"}}],
	    "change":[{"__eventType":["CustomerAccountFrozen","CustomerAccountUnfrozen"],"scopes.customerAccountOpenedId":{"$":"event.scopes.customerAccountOpenedId"}}],
	    "closure":[{"__eventType":"CustomerAccountClosed","scopes.customerAccountOpenedId":{"$":"event.scopes.customerAccountOpenedId"}}]},
	  "require":{
	    "effect is known":{"$any":[{"$equal":[{"$":"event.effect"},"debit_block"]},{"$equal":[{"$":"event.effect"},"full_block"]}]},
	    "account exists":{"$equal":[{"$":"account.customerAccountOpenedId"},{"$":"event.scopes.customerAccountOpenedId"}]},
	    "account is not closed":{"$not":{"$equal":[{"$":"closure.__eventType"},"CustomerAccountClosed"]}},
	    "account is not frozen":{"$not":{"$equal":[{"$":"change.__eventType"},"CustomerAccountFrozen"]}}}}`,
	`{"rule":"unfreeze-account","on":"CustomerAccountUnfrozen","find":{
	    "freeze":[{"__eventType":"CustomerAccountFrozen","customerAccountFrozenId":{"$":"event.scopes.customerAccountFrozenId"}}],
	    "ended":[{"__eventType":"CustomerAccountUnfrozen","scopes.customerAccountFrozenId":{"$":"event.scopes.customerAccountFrozenId"}}]},
	  "require":{
	    "freeze is of this account":{"$equal":[{"$":"freeze.scopes.customerAccountOpenedId"},{"$":"event.scopes.customerAccountOpenedId"}]},
	    "freeze has not ended":{"$not":{"$equal":[{"$":"ended.scopes.customerAccountFrozenId"},{"$":"event.scopes.customerAccountFrozenId"}]}}}}`,
}

func (h ruleHarness) rejected(err error, reason string) {
	h.Helper()
	require.Equal(h, statuscode.FailedPrecondition, statuscode.CodeOf(err), "%v", err)
	require.ErrorContains(h, err, reason)
}

func TestAccountFreezeRules(t *testing.T) {
	const account, other = "019b0000-0000-7000-8000-00000000000a", "019b0000-0000-7000-8000-00000000000b"
	h := newRuleHarness(t)
	for _, rule := range accountFreezeRules {
		h.accept(defineRule(rule))
	}
	opened := func(id string) eventstore.PreparedEvent {
		return ruleEvent("CustomerAccountOpened", fmt.Sprintf(`{"customerAccountOpenedId":%q}`, id))
	}
	freeze := func(id, account, effect string) eventstore.PreparedEvent {
		return ruleEvent("CustomerAccountFrozen", fmt.Sprintf(`{"customerAccountFrozenId":%q,"effect":%q,"reason":"court order","frozenBy":"s1","scopes.customerAccountOpenedId":%q}`, id, effect, account))
	}
	unfreeze := func(id, frozen, account string) eventstore.PreparedEvent {
		return ruleEvent("CustomerAccountUnfrozen", fmt.Sprintf(`{"customerAccountUnfrozenId":%q,"reason":"order lifted","unfrozenBy":"s1","scopes.customerAccountFrozenId":%q,"scopes.customerAccountOpenedId":%q}`, id, frozen, account))
	}
	h.accept(opened(account))
	h.accept(opened(other))

	h.rejected(h.save(freeze("f1", "unknown", "full_block")), "account exists")
	h.rejected(h.save(freeze("f1", account, "no_block")), "effect is known")
	h.accept(freeze("f1", account, "debit_block"))
	h.rejected(h.save(freeze("f2", account, "full_block")), "account is not frozen")
	h.accept(freeze("f3", other, "full_block"))

	h.rejected(h.save(unfreeze("u1", "unknown", account)), `no earlier event matches "freeze"`)
	h.rejected(h.save(unfreeze("u1", "f3", account)), "freeze is of this account")
	h.accept(unfreeze("u1", "f1", account))
	h.rejected(h.save(unfreeze("u2", "f1", account)), "freeze has not ended")
	h.accept(freeze("f4", account, "full_block"))

	h.accept(ruleEvent("CustomerAccountClosed", fmt.Sprintf(`{"customerAccountClosedId":"c1","scopes.customerAccountOpenedId":%q}`, other)))
	h.rejected(h.save(freeze("f5", other, "full_block")), "account is not closed")
	// An account can be closed while frozen, and unfrozen after that.
	h.accept(unfreeze("u3", "f3", other))
	h.rejected(h.save(freeze("f5", other, "full_block")), "account is not closed")
	for _, rule := range accountFreezeRules {
		require.Empty(t, h.dryRun(rule, 10).Violations)
	}
}
