package sqlite

import (
	"fmt"
	"testing"

	eventstore "github.com/OrisunLabs/Orisun/orisun"
	"github.com/stretchr/testify/require"
)

func textFields(keys ...string) (fields []eventstore.BoundaryIndexField) {
	for _, key := range keys {
		fields = append(fields, eventstore.BoundaryIndexField{JsonKey: key, ValueType: "text"})
	}
	return fields
}

// Advice is only useful if following it works: creating exactly the advised
// indexes must leave nothing to advise.
func TestFollowingIndexAdviceSettlesIt(t *testing.T) {
	for name, tc := range map[string]struct {
		definition string
		want       [][]eventstore.BoundaryIndexField
	}{
		"one index serves both event types": {usernameRule, [][]eventstore.BoundaryIndexField{textFields("username", "__eventType")}},
		"event type alone": {
			`{"rule":"r","on":"A","find":{"found":[{"__eventType":"A"},{"__eventType":"B"}]},"require":[{"allowed":{"$not":{"$equal":[{"$":"found.__eventType"},"A"]}}}]}`, nil},
		"several lookups": {
			`{"rule":"r","on":"A","find":{"found":[{"__eventType":"A","x":{"$":"event.x"},"y":{"$":"event.y"}},{"z":{"$":"event.z"}}]},"require":[{"allowed":{"$not":{"$equal":[{"$":"found.done"},true]}}}]}`,
			[][]eventstore.BoundaryIndexField{textFields("x", "y", "__eventType"), textFields("z")}},
		"literal": {
			`{"rule":"r","on":"A","find":{"found":[{"__eventType":"B","status":"open"}]},"require":[{"allowed":{"$equal":[{"$":"found.x"},1]}}]}`,
			[][]eventstore.BoundaryIndexField{textFields("status", "__eventType")}},
	} {
		t.Run(name, func(t *testing.T) {
			h := newRuleHarness(t)
			missing := h.dryRun(tc.definition, 0).MissingIndexes
			require.Equal(t, tc.want, missing)
			admin := NewSqliteAdminDB(map[string]*BoundaryPools{gcBoundary: h.pool}, gcBoundary, h.saver.logger)
			for i, fields := range missing {
				require.NoError(t, admin.CreateBoundaryIndex(t.Context(), gcBoundary, fmt.Sprintf("advised_%d", i), fields, nil, ""))
			}
			require.Empty(t, h.dryRun(tc.definition, 0).MissingIndexes)
		})
	}
}

func TestIndexAdviceJudgesExistingIndexes(t *testing.T) {
	condition := func(key, value string) eventstore.BoundaryIndexCondition {
		return eventstore.BoundaryIndexCondition{Key: key, Operator: "=", Value: value}
	}
	for name, tc := range map[string]struct {
		fields     []eventstore.BoundaryIndexField
		conditions []eventstore.BoundaryIndexCondition
		serves     bool
	}{
		"plain":   {textFields("username"), nil, true},
		"advised": {textFields("username", "__eventType"), nil, true},
		// SQLite prefers the event-type index here, so every lookup scans.
		"passed over by planner": {textFields("username", "email"), nil, false},
		"username not reachable": {textFields("email", "username"), nil, false},
		"other field":            {textFields("email"), nil, false},
		"unusable value type":    {[]eventstore.BoundaryIndexField{{JsonKey: "username", ValueType: "numeric"}}, nil, false},
		"one event type only":    {textFields("username"), []eventstore.BoundaryIndexCondition{condition("__eventType", "UserRegistered")}, false},
	} {
		t.Run(name, func(t *testing.T) {
			h := newRuleHarness(t)
			admin := NewSqliteAdminDB(map[string]*BoundaryPools{gcBoundary: h.pool}, gcBoundary, h.saver.logger)
			require.NoError(t, admin.CreateBoundaryIndex(t.Context(), gcBoundary, "existing", tc.fields, tc.conditions, ""))
			require.Equal(t, tc.serves, len(h.dryRun(usernameRule, 0).MissingIndexes) == 0)
		})
	}
	t.Run("one partial index per event type", func(t *testing.T) {
		h := newRuleHarness(t)
		admin := NewSqliteAdminDB(map[string]*BoundaryPools{gcBoundary: h.pool}, gcBoundary, h.saver.logger)
		for _, eventType := range []string{"UserRegistered", "UserDeregistered"} {
			require.NoError(t, admin.CreateBoundaryIndex(t.Context(), gcBoundary, eventType, textFields("username"), []eventstore.BoundaryIndexCondition{condition("__eventType", eventType)}, ""))
		}
		require.Empty(t, h.dryRun(usernameRule, 0).MissingIndexes)
	})
}
