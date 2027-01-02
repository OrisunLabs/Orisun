package storagecontract

import (
	"testing"

	"github.com/OrisunLabs/Orisun/internal/statuscode"
	"github.com/OrisunLabs/Orisun/orisun"
	"github.com/stretchr/testify/require"
)

// NeedsRule verifies that a request is refused, and not stored, while no rule
// answers it, and that the conditions of a stored rule keep their order. The
// boundary must have no rules for Ask.
func NeedsRule(t *testing.T, saver orisun.EventsSaver, reader orisun.EventsRetriever, boundary string) {
	t.Helper()
	save := func(events ...orisun.PreparedEvent) error {
		_, _, err := saver.SavePrepared(t.Context(), events, boundary, nil)
		return err
	}
	ask := orisun.PreparedEvent{EventType: "Ask", DataJSON: `{"first":1,"n":1}`, MetadataJSON: `{}`, NeedsRule: true}
	other := orisun.PreparedEvent{EventType: "AskOther", DataJSON: `{}`, MetadataJSON: `{}`}
	stored := func() int {
		events, err := reader.GetBatch(t.Context(), &orisun.GetEventsRequest{Boundary: boundary, Count: 100, Direction: orisun.Direction_ASC,
			Query: &orisun.Query{Criteria: []*orisun.Criterion{{Tags: []*orisun.Tag{{Key: "__eventType", Value: "Ask"}}}, {Tags: []*orisun.Tag{{Key: "__eventType", Value: "AskOther"}}}}}})
		require.NoError(t, err)
		return len(events)
	}
	refused := func(err error, reason string) map[string]string {
		t.Helper()
		var refusal interface {
			Reason() string
			Metadata() map[string]string
		}
		require.ErrorAs(t, err, &refusal)
		require.Equal(t, statuscode.FailedPrecondition, statuscode.CodeOf(err))
		require.Equal(t, reason, refusal.Reason())
		return refusal.Metadata()
	}
	require.Equal(t, map[string]string{"event_type": "Ask"}, refused(save(other, ask), statuscode.ReasonRuleMissing))
	require.Zero(t, stored(), "the whole save is refused")

	// As fields of one object, PostgreSQL would return the shorter name first.
	require.NoError(t, save(orisun.PreparedEvent{EventType: orisun.RuleDefinedEventType, MetadataJSON: `{}`,
		DataJSON: `{"rule":"ask","on":"Ask","require":[{"the longer name is first":{"$equal":[{"$":"event.first"},1]}},{"b":{"$equal":[{"$":"event.n"},1]}}]}`}))
	wrong := ask
	wrong.DataJSON = `{"first":2,"n":2}`
	require.Equal(t, "the longer name is first", refused(save(wrong), statuscode.ReasonRuleViolation)["requirement"])
	require.NoError(t, save(ask, other))
	require.Equal(t, 2, stored())

	require.NoError(t, save(orisun.PreparedEvent{EventType: orisun.RuleRetiredEventType, DataJSON: `{"rule":"ask"}`, MetadataJSON: `{}`}))
	refused(save(ask), statuscode.ReasonRuleMissing)
	require.Equal(t, 2, stored())
}
