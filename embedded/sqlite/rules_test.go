package sqlite

import (
	"context"
	"testing"
	"time"

	boundarymodel "github.com/OrisunLabs/Orisun/boundary"
	c "github.com/OrisunLabs/Orisun/config"
	"github.com/OrisunLabs/Orisun/eventstore"
	"github.com/OrisunLabs/Orisun/internal/statuscode"
	"github.com/OrisunLabs/Orisun/orisun"
	"github.com/goccy/go-json"
	"github.com/stretchr/testify/require"
)

// An application proposes a rule, inspects its history, adds the advised index,
// and enables the rule, all through the embedded API.
func TestEmbeddedDryRunThenEnableRule(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	cfg := c.InitializeConfig()
	cfg.Backend.Type = "sqlite"
	cfg.Sqlite.Dir = t.TempDir()
	cfg.Nats.Port = -1
	cfg.Nats.StoreDir = t.TempDir()
	cfg.Nats.Cluster.Enabled = false
	cfg.Nats.Cluster.Timeout = 5 * time.Second
	store, err := Start(ctx, cfg, testLogger{})
	require.NoError(t, err)
	defer store.Close()

	rule := map[string]any{
		"rule": "username-registered-once", "on": "UserRegistered",
		"find":    map[string]any{"username": []any{map[string]any{"__eventType": "UserRegistered", "username": map[string]any{"$": "event.username"}}}},
		"require": []any{map[string]any{"username is free": map[string]any{"$not": map[string]any{"$equal": []any{map[string]any{"$": "username.__eventType"}, "UserRegistered"}}}}},
	}
	definition, err := json.Marshal(rule)
	require.NoError(t, err)
	_, err = store.DryRunRule(ctx, "users", string(definition), 10)
	require.Equal(t, statuscode.FailedPrecondition, statuscode.CodeOf(err), "the boundary is not active: %v", err)

	_, err = store.CreateBoundary(ctx, boundarymodel.Definition{
		Name: "users", Description: "Users", Placement: boundarymodel.Placement{Backend: "sqlite", Namespace: "users"},
	})
	require.NoError(t, err)
	require.Eventually(t, func() bool { return store.RequireBoundaryActive("users") == nil }, 15*time.Second, 20*time.Millisecond)

	save := func(eventType string, data map[string]any) error {
		_, err := store.SaveEventsV2(ctx, []orisun.EventWithMapTags{{EventType: eventType, Data: data}}, "users", nil)
		return err
	}
	_, err = store.SaveEventsV2(ctx, []orisun.EventWithMapTags{{EventType: "UserRegistered", Data: map[string]any{}, NeedsRule: true}}, "users", nil)
	require.ErrorContains(t, err, "UserRegistered needs a rule")
	ada := map[string]any{"username": "ada"}
	require.NoError(t, save("UserRegistered", ada))
	require.NoError(t, save("UserRegistered", ada))

	result, err := store.DryRunRule(ctx, "users", string(definition), 10)
	require.NoError(t, err)
	require.Equal(t, 2, result.Evaluated)
	require.Equal(t, 1, result.Rejected)
	require.Len(t, result.Violations, 1)
	require.Len(t, result.MissingIndexes, 1)
	require.NoError(t, store.CreateBoundaryIndex(ctx, "users", "rule_lookup", result.MissingIndexes[0], nil, ""))
	result, err = store.DryRunRule(ctx, "users", string(definition), 10)
	require.NoError(t, err)
	require.Empty(t, result.MissingIndexes)

	require.NoError(t, save("UserRegistered", ada), "a dry run enables nothing")
	require.NoError(t, save("$RuleDefined", rule))
	require.Equal(t, statuscode.FailedPrecondition, statuscode.CodeOf(save("UserRegistered", ada)))
}

// A caller sends one event and reads the state that rules derived from it. There
// is no other application code.
func TestEmbeddedApplicationInRules(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	cfg := c.InitializeConfig()
	cfg.Backend.Type = "sqlite"
	cfg.Sqlite.Dir = t.TempDir()
	cfg.Nats.Port = -1
	cfg.Nats.StoreDir = t.TempDir()
	cfg.Nats.Cluster.Enabled = false
	cfg.Nats.Cluster.Timeout = 5 * time.Second
	store, err := Start(ctx, cfg, testLogger{})
	require.NoError(t, err)
	defer store.Close()

	_, err = store.CreateBoundary(ctx, boundarymodel.Definition{
		Name: "users", Description: "Users", Placement: boundarymodel.Placement{Backend: "sqlite", Namespace: "users"},
	})
	require.NoError(t, err)
	require.Eventually(t, func() bool { return store.RequireBoundaryActive("users") == nil }, 15*time.Second, 20*time.Millisecond)

	save := func(eventType, data string) error {
		var fields map[string]any
		require.NoError(t, json.Unmarshal([]byte(data), &fields))
		_, err := store.SaveEventsV2(ctx, []orisun.EventWithMapTags{{EventType: eventType, Data: fields}}, "users", nil)
		return err
	}
	account := func(field string) string {
		return `"` + field + `":[{"__eventType":["Opened","Debited","Credited"],"account":{"$":"event.` + field + `"}}]`
	}
	for _, rule := range []string{
		`{"rule":"open","on":"Open","id":"account","record":[{"__eventType":"Opened","account":{"$":"event.account"},"balance":{"$":"event.balance"}}]}`,
		`{"rule":"transfer","on":"Transfer","find":{` + account("from") + `,` + account("to") + `},
		  "require":[{"amount is positive":{"$less_than":[0,{"$":"event.amount"}]}},{"accounts differ":{"$not":{"$equal":[{"$":"event.from"},{"$":"event.to"}]}}},
		    {"enough money":{"$at_most":[{"$":"event.amount"},{"$":"from.balance"}]}}],
		  "record":[{"__eventType":"Debited","account":{"$":"event.from"},"balance":{"$subtract":[{"$":"from.balance"},{"$":"event.amount"}]}},
		    {"__eventType":"Credited","account":{"$":"event.to"},"balance":{"$add":[{"$":"to.balance"},{"$":"event.amount"}]}}]}`,
	} {
		require.NoError(t, save("$RuleDefined", rule))
	}
	require.NoError(t, save("Open", `{"account":"a","balance":100}`))
	require.NoError(t, save("Open", `{"account":"b","balance":0}`))

	// A follower sees requests and facts in order, like any others.
	followCtx, stop := context.WithCancel(ctx)
	defer stop()
	followed := make(chan eventstore.ReadEvent, 16)
	done := make(chan error, 1)
	go func() {
		done <- store.Query(followCtx, eventstore.QueryRequest{Boundary: "users", Follow: true}, func(_ context.Context, response eventstore.QueryResponse) error {
			if response.Event != nil {
				followed <- *response.Event
			}
			return nil
		})
	}()
	require.NoError(t, save("Transfer", `{"from":"a","to":"b","amount":30}`))
	require.Equal(t, statuscode.FailedPrecondition, statuscode.CodeOf(save("Transfer", `{"from":"a","to":"b","amount":71}`)))
	require.NoError(t, save("Transfer", `{"from":"b","to":"a","amount":10}`))

	var events []eventstore.ReadEvent
	for _, eventType := range []string{"Open", "Opened", "Open", "Opened", "Transfer", "Debited", "Credited", "Transfer", "Debited", "Credited"} {
		select {
		case event := <-followed:
			require.Equal(t, eventType, event.EventType)
			events = append(events, event)
		case <-ctx.Done():
			t.Fatal("follower did not receive ", eventType)
		}
	}
	stop()
	require.ErrorIs(t, <-done, context.Canceled)
	require.JSONEq(t, `{"account":"a","balance":80}`, string(events[9].Data))
	require.JSONEq(t, `{"account":"b","balance":20}`, string(events[8].Data))
	require.Equal(t, events[7].Position.CommitPosition, events[9].Position.CommitPosition, "one save has one commit position")
}
