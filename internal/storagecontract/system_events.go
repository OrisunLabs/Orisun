package storagecontract

import (
	"strings"
	"testing"

	"github.com/OrisunLabs/Orisun/internal/statuscode"
	"github.com/OrisunLabs/Orisun/orisun"
	"github.com/stretchr/testify/require"
)

// SystemEvents verifies that rule events are visible only to queries that name
// their type, identically in reads, latest lookups, and consistency checks. The
// boundary must be empty.
func SystemEvents(t *testing.T, saver orisun.EventsSaver, reader orisun.EventsRetriever, boundary string) {
	t.Helper()
	ctx := t.Context()
	save := func(checks []orisun.ConsistencyCheck, eventType, data string) error {
		_, _, err := saver.SavePrepared(ctx, orisun.PreparedEventBatch{{EventType: eventType, DataJSON: data, MetadataJSON: `{}`}}, boundary, checks)
		return err
	}
	// Application events share the fields of rule events on purpose.
	require.NoError(t, save(nil, "Note", `{"rule":"r","n":1}`))
	require.NoError(t, save(nil, orisun.RuleDefinedEventType, `{"rule":"r","on":"Other","id":"key","find":{"found":[{"a":"1"}]},"require":[{"allowed":{"$not":{"$equal":[{"$":"found.b"},"2"]}}}]}`))
	for _, eventType := range otherSystemEventTypes() {
		require.NoError(t, save(nil, eventType, systemEventData(eventType, `"rule":"r","on":"Other"`, "Other")), eventType)
	}
	require.NoError(t, save(nil, "Note", `{"rule":"r","n":2}`))
	require.NoError(t, save(nil, orisun.RuleRetiredEventType, `{"rule":"r"}`))

	const note, defined, retired = "Note", orisun.RuleDefinedEventType, orisun.RuleRetiredEventType
	tag := func(key, operator, value string) orisun.ReadTag {
		return orisun.ReadTag{Key: key, Operator: operator, Value: value}
	}
	all, err := reader.GetBatch(ctx, &orisun.GetEventsRequest{Boundary: boundary, Count: 10, Direction: orisun.Direction_ASC})
	require.NoError(t, err)
	require.Len(t, all, 2, "a query without criteria matches no system event")
	for _, direction := range []orisun.Direction{orisun.Direction_ASC, orisun.Direction_DESC} {
		page, err := reader.GetBatch(ctx, &orisun.GetEventsRequest{Boundary: boundary, Count: 2, Direction: direction})
		require.NoError(t, err)
		require.Len(t, page, 2, "hidden events do not use up a page")
	}
	for name, tc := range map[string]struct {
		criteria []orisun.ReadCriterion
		want     []string
	}{
		"shared field":          {[]orisun.ReadCriterion{{Tags: []orisun.ReadTag{tag("rule", "", "r")}}}, []string{note, note}},
		"field of rules only":   {[]orisun.ReadCriterion{{Tags: []orisun.ReadTag{tag("on", "", "Other")}}}, nil},
		"range on type":         {[]orisun.ReadCriterion{{Tags: []orisun.ReadTag{tag("__eventType", "gte", "$")}}}, []string{note, note}},
		"other than a type":     {[]orisun.ReadCriterion{{Tags: []orisun.ReadTag{tag("__eventType", "ne", note), tag("rule", "", "r")}}}, nil},
		"named":                 {[]orisun.ReadCriterion{{Tags: []orisun.ReadTag{tag("__eventType", "", defined)}}}, []string{defined}},
		"named with a range":    {[]orisun.ReadCriterion{{Tags: []orisun.ReadTag{tag("__eventType", "eq", retired), tag("__eventType", "gte", "$")}}}, []string{retired}},
		"named beside superset": {[]orisun.ReadCriterion{{Tags: []orisun.ReadTag{tag("rule", "", "r")}}, {Tags: []orisun.ReadTag{tag("rule", "", "r"), tag("__eventType", "", retired)}}}, []string{note, note, retired}},
	} {
		t.Run(name, func(t *testing.T) {
			query := &orisun.Query{}
			for _, criterion := range tc.criteria {
				converted := &orisun.Criterion{}
				for _, item := range criterion.Tags {
					converted.Tags = append(converted.Tags, &orisun.Tag{Key: item.Key, Operator: item.Operator, Value: item.Value})
				}
				query.Criteria = append(query.Criteria, converted)
			}
			first := orisun.FirstPosition()
			for _, from := range []*orisun.Position{nil, &first} {
				events, err := reader.GetBatch(ctx, &orisun.GetEventsRequest{Boundary: boundary, Query: query, FromPosition: from, Count: 10, Direction: orisun.Direction_ASC})
				require.NoError(t, err)
				var got []string
				for _, event := range events {
					got = append(got, event.EventType)
				}
				require.Equal(t, tc.want, got)
			}
			latest, err := reader.GetLatestByCriteria(ctx, orisun.LatestByCriteriaQuery{Boundary: boundary, Criteria: tc.criteria})
			require.NoError(t, err)
			observed := orisun.Position{CommitPosition: latest.ContextCommitPosition, PreparePosition: latest.ContextPreparePosition}
			require.Equal(t, len(tc.want) > 0, observed != orisun.NotExistsPosition())

			// A check accepts exactly the position that reads reported.
			wrong := orisun.Position{CommitPosition: 1 << 40, PreparePosition: 1 << 40}
			require.Equal(t, statuscode.AlreadyExists, statuscode.CodeOf(save([]orisun.ConsistencyCheck{{Criteria: tc.criteria, Position: wrong}}, "!Probe", `{}`)))
			require.NoError(t, save([]orisun.ConsistencyCheck{{Criteria: tc.criteria, Position: observed}}, "!Probe", `{}`))
		})
	}
}

// otherSystemEventTypes lists all but those of rules, in an order in which they
// can be saved: what depends on another is defined after it, and retired before.
func otherSystemEventTypes() []string {
	var defining, retiring []string
	for _, eventType := range orisun.SystemEventTypes() {
		switch {
		case eventType == orisun.RuleDefinedEventType || eventType == orisun.RuleRetiredEventType:
		case strings.HasSuffix(eventType, "Retired"):
			retiring = append([]string{eventType}, retiring...)
		default:
			defining = append(defining, eventType)
		}
	}
	return append(defining, retiring...)
}

// systemEventData adds what an event of this type cannot do without. A rule
// with the id "key" must answer events of the type request.
func systemEventData(eventType, fields, request string) string {
	switch eventType {
	case orisun.FunctionDefinedEventType: // which has no room for other fields
		return `{"function":"f","of":[],"is":1}`
	case orisun.FunctionRetiredEventType:
		return `{"function":"f",` + fields + `}`
	case orisun.TypeDefinedEventType: // nor has this one
		return `{"type":"T","fields":{}}`
	case orisun.ViewDefinedEventType: // nor this
		return `{"view":"v","key":["k"],"on":{"E":{"rows":{"k":{"$":"event.k"}},"set":{}}}}`
	case orisun.ReactionDefinedEventType: // nor this, which needs the view above
		return `{"reaction":"r","for":"v","save":{"__eventType":"` + request + `","key":{"$":"row.k"}}}`
	case orisun.ReactionRetiredEventType:
		return `{"reaction":"r",` + fields + `}`
	case orisun.ViewRetiredEventType:
		return `{"view":"v",` + fields + `}`
	case orisun.TypeRetiredEventType:
		return `{"type":"T",` + fields + `}`
	}
	return `{` + fields + `}`
}

// SystemEventsWithinSave verifies that rules, too, see a rule event only when
// they name its type, even one that precedes the judged event in the same save.
// The boundary must have no rules.
func SystemEventsWithinSave(t *testing.T, saver orisun.EventsSaver, boundary string) {
	t.Helper()
	save := func(events ...orisun.PreparedEvent) error {
		_, _, err := saver.SavePrepared(t.Context(), events, boundary, nil)
		return err
	}
	event := func(eventType, data string) orisun.PreparedEvent {
		return orisun.PreparedEvent{EventType: eventType, DataJSON: data, MetadataJSON: `{}`}
	}
	idle := event(orisun.RuleDefinedEventType, `{"rule":"idle","on":"Idle","id":"key","find":{"found":[{"a":"1"}]},"require":[{"allowed":{"$not":{"$equal":[{"$":"found.b"},"2"]}}}]}`)
	require.NoError(t, save(
		event(orisun.RuleDefinedEventType, `{"rule":"unnamed","on":"Unnamed","find":{"found":[{"on":"Idle"}]},"require":[{"allowed":{"$not":{"$equal":[{"$":"found.on"},"Idle"]}}}]}`),
		event(orisun.RuleDefinedEventType, `{"rule":"named","on":"Named","find":{"found":[{"__eventType":"$RuleDefined","on":"Idle"}]},"require":[{"allowed":{"$not":{"$equal":[{"$":"found.on"},"Idle"]}}}]}`),
	))
	require.NoError(t, save(event("Named", `{}`)))
	require.NoError(t, save(idle, event("Unnamed", `{}`)))
	require.NoError(t, save(event("Unnamed", `{}`)))
	for _, eventType := range otherSystemEventTypes() {
		require.NoError(t, save(event(eventType, systemEventData(eventType, `"on":"Idle"`, "Idle")), event("Unnamed", `{}`)), eventType)
	}
	require.Equal(t, statuscode.FailedPrecondition, statuscode.CodeOf(save(idle, event("Named", `{}`))))
	require.NoError(t, save(event("Idle", `{"on":"Idle","key":"1"}`)))
	require.Equal(t, statuscode.FailedPrecondition, statuscode.CodeOf(save(event("Unnamed", `{}`))))
}
