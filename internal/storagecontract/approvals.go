package storagecontract

import (
	"fmt"
	"strings"
	"testing"

	"github.com/OrisunLabs/Orisun/internal/statuscode"
	"github.com/OrisunLabs/Orisun/orisun"
	"github.com/stretchr/testify/require"
)

// ApprovalRules let nobody change a rule without a second person.
var ApprovalRules = []string{
	`{"rule":"propose-change","on":"ProposeChange","id":"change",
	  "record":[{"__eventType":"ChangeProposed","change":{"$":"event.change"},"by":{"$":"event.by"},"do":{"$":"event.do"},"definition":{"$":"event.definition"}}]}`,
	approvalRule("define-rule", "define", "$RuleDefined", "true"),
	approvalRule("retire-rule", "retire", "$RuleRetired", "true"),
}

func approvalRule(name, do, records, also string) string {
	return fmt.Sprintf(`{"rule":%q,"on":"ApproveChange","id":"change",
	  "find":{"proposal":[{"__eventType":"ChangeProposed","change":{"$":"event.change"}}]},
	  "when":{"$equal":[{"$":"proposal.do"},%q]},
	  "require":[{"a second person approves":{"$not":{"$equal":[{"$":"proposal.by"},{"$":"event.by"}]}}},{"also":{"$equal":[true,%s]}}],
	  "record":[{"__eventType":%q,"$fields":{"$":"proposal.definition"}}],"takes_over":[%q]}`, name, do, also, records, records)
}

// ProposeChange and ApproveChange are what callers save instead of definitions.
func ProposeChange(change, by, do, definition string) orisun.PreparedEvent {
	return orisun.PreparedEvent{EventType: "ProposeChange", MetadataJSON: "{}", DataJSON: fmt.Sprintf(`{"change":%q,"by":%q,"do":%q,"definition":%s}`, change, by, do, definition)}
}

func ApproveChange(change, by string) orisun.PreparedEvent {
	return orisun.PreparedEvent{EventType: "ApproveChange", MetadataJSON: `{"user":"` + by + `"}`, DataJSON: fmt.Sprintf(`{"change":%q,"by":%q}`, change, by)}
}

// LimitRule refuses payments above a limit.
func LimitRule(limit int) string {
	return fmt.Sprintf(`{"rule":"limit","on":"Pay","require":[{"within the limit":{"$at_most":[{"$":"event.amount"},%d]}}]}`, limit)
}

// Payment is what LimitRule judges.
func Payment(amount int) orisun.PreparedEvent {
	return orisun.PreparedEvent{EventType: "Pay", MetadataJSON: "{}", DataJSON: fmt.Sprintf(`{"amount":%d}`, amount)}
}

// Approvals checks rules that record definitions. The boundary must be empty.
func Approvals(t *testing.T, saver orisun.EventsSaver, reader orisun.EventsRetriever, boundary string, _ int64) {
	t.Helper()
	save := func(events ...orisun.PreparedEvent) error {
		_, _, err := saver.SavePrepared(t.Context(), events, boundary, nil)
		return err
	}
	define := func(data string) orisun.PreparedEvent {
		return orisun.PreparedEvent{EventType: orisun.RuleDefinedEventType, DataJSON: data, MetadataJSON: "{}"}
	}
	refused := func(err error, reason string) {
		t.Helper()
		require.Equal(t, statuscode.FailedPrecondition, statuscode.CodeOf(err), "%v", err)
		require.ErrorContains(t, err, reason)
	}
	err := save(define(strings.Replace(ApprovalRules[1], `,"takes_over":["$RuleDefined"]`, "", 1)))
	require.Equal(t, statuscode.InvalidArgument, statuscode.CodeOf(err), "%v", err)
	require.ErrorContains(t, err, "takes_over has to name it")
	// Both in one save, because afterwards it is too late.
	require.NoError(t, save(define(ApprovalRules[0]), define(ApprovalRules[1]), define(ApprovalRules[2])))

	refused(save(define(LimitRule(10))), "callers cannot save this type")
	refused(save(orisun.PreparedEvent{EventType: orisun.RuleRetiredEventType, DataJSON: `{"rule":"define-rule"}`, MetadataJSON: "{}"}), "callers cannot save this type")
	require.NoError(t, save(ProposeChange("c1", "ada", "define", LimitRule(10))))
	require.NoError(t, save(Payment(11)))
	refused(save(ApproveChange("c1", "ada")), "a second person approves")
	require.NoError(t, save(ApproveChange("c1", "bob"), Payment(11)), "it applies to later saves")
	refused(save(Payment(11)), "within the limit")
	require.NoError(t, save(Payment(10)))
	require.NoError(t, save(ApproveChange("c1", "bob"), Payment(11)), "a repeated approval changes nothing")

	events, err := reader.GetBatch(t.Context(), &orisun.GetEventsRequest{Boundary: boundary, Count: 1, Direction: orisun.Direction_DESC,
		Query: &orisun.Query{Criteria: []*orisun.Criterion{{Tags: []*orisun.Tag{{Key: orisun.EventTypeKey, Value: orisun.RuleDefinedEventType}, {Key: "rule", Value: "limit"}}}}}})
	require.NoError(t, err)
	require.Len(t, events, 1)
	require.JSONEq(t, LimitRule(10), events[0].Data)
	require.Contains(t, strings.ReplaceAll(events[0].Metadata, " ", ""), `"rule":"define-rule"`)
	require.Contains(t, strings.ReplaceAll(events[0].Metadata, " ", ""), `"user":"bob"`)

	// What is approved has to be a definition that fits the others.
	require.NoError(t, save(ProposeChange("c2", "ada", "define", `{"rule":"broken"}`), ProposeChange("c3", "ada", "define", `"text"`),
		ProposeChange("c4", "ada", "retire", `{"rule":"retire-rule"}`), ProposeChange("c5", "ada", "retire", `{"rule":"limit"}`),
		ProposeChange("c6", "ada", "define", approvalRule("define-rule", "define", "$RuleDefined", `{"$equal":[{"$":"event.by"},"eve"]}`)),
		ProposeChange("c7", "ada", "define", LimitRule(5))))
	refused(save(ApproveChange("c2", "bob")), "on is required")
	refused(save(ApproveChange("c3", "bob")), "must give an object")
	refused(save(ApproveChange("c4", "bob")), "no rule would record $RuleRetired any more")
	refused(save(Payment(11)), "within the limit")
	require.NoError(t, save(ApproveChange("c5", "bob")))
	require.NoError(t, save(Payment(11)))

	// The rule that approves changes like any other.
	require.NoError(t, save(ApproveChange("c6", "bob")))
	refused(save(ApproveChange("c7", "bob")), `"also" does not hold`)
	require.NoError(t, save(ApproveChange("c7", "eve")))
	refused(save(Payment(6)), "within the limit")
}

// ApprovalFlush is one flush in which an approval changes what follows. The
// result of each save is whether it is refused.
func ApprovalFlush() (saves []orisun.PreparedEventBatch, refused []bool) {
	first := make(orisun.PreparedEventBatch, len(ApprovalRules))
	for i, rule := range ApprovalRules {
		first[i] = orisun.PreparedEvent{EventType: orisun.RuleDefinedEventType, DataJSON: rule, MetadataJSON: "{}"}
	}
	for _, step := range []struct {
		refused bool
		events  orisun.PreparedEventBatch
	}{
		{false, first},
		{true, orisun.PreparedEventBatch{first[0]}},
		{false, orisun.PreparedEventBatch{ProposeChange("c1", "ada", "define", LimitRule(10)), ProposeChange("c2", "ada", "retire", `{"rule":"limit"}`)}},
		{false, orisun.PreparedEventBatch{Payment(11)}},
		{true, orisun.PreparedEventBatch{ApproveChange("c1", "ada")}},
		{false, orisun.PreparedEventBatch{Payment(11)}},
		{false, orisun.PreparedEventBatch{ApproveChange("c1", "bob")}},
		{true, orisun.PreparedEventBatch{Payment(11)}},
		{false, orisun.PreparedEventBatch{Payment(10)}},
		{false, orisun.PreparedEventBatch{ApproveChange("c2", "bob")}},
		{false, orisun.PreparedEventBatch{Payment(11)}},
	} {
		saves, refused = append(saves, step.events), append(refused, step.refused)
	}
	return saves, refused
}
