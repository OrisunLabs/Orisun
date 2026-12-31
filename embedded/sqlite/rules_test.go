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
		"require": map[string]any{"username is free": map[string]any{"$not": map[string]any{"$equal": []any{map[string]any{"$": "username.__eventType"}, "UserRegistered"}}}},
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

// Rules guard events that a caller saves together, and a follower receives the
// accepted ones in order.
func TestEmbeddedFollowerSeesRuledSaves(t *testing.T) {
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

	event := func(eventType, data string) orisun.EventWithMapTags {
		var fields map[string]any
		require.NoError(t, json.Unmarshal([]byte(data), &fields))
		return orisun.EventWithMapTags{EventType: eventType, Data: fields}
	}
	save := func(events ...orisun.EventWithMapTags) error {
		_, err := store.SaveEventsV2(ctx, events, "users", nil)
		return err
	}
	const account = `"find":{"account":[{"__eventType":["Opened","Debited","Credited"],"account":{"$":"event.account"}}]}`
	for _, rule := range []string{
		`{"rule":"open","on":"Opened",` + account + `,"require":{"account is new":{"$not":{"$equal":[{"$":"account.account"},{"$":"event.account"}]}}}}`,
		`{"rule":"debit","on":"Debited",` + account + `,"require":{"enough money":{"$at_most":[0,{"$":"event.balance"}]},
		  "balance is right":{"$equal":[{"$":"event.balance"},{"$subtract":[{"$":"account.balance"},{"$":"event.amount"}]}]}}}`,
		`{"rule":"credit","on":"Credited",` + account + `,"require":{"balance is right":{"$equal":[{"$":"event.balance"},{"$add":[{"$":"account.balance"},{"$":"event.amount"}]}]}}}`,
	} {
		require.NoError(t, save(event("$RuleDefined", rule)))
	}
	require.NoError(t, save(event("Opened", `{"account":"a","balance":100}`)))
	require.NoError(t, save(event("Opened", `{"account":"b","balance":0}`)))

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
	require.NoError(t, save(event("Debited", `{"account":"a","amount":30,"balance":70}`), event("Credited", `{"account":"b","amount":30,"balance":30}`)))
	for _, balance := range []string{`-1`, `100`} {
		err := save(event("Debited", `{"account":"a","amount":71,"balance":`+balance+`}`), event("Credited", `{"account":"b","amount":71,"balance":101}`))
		require.Equal(t, statuscode.FailedPrecondition, statuscode.CodeOf(err))
	}
	require.NoError(t, save(event("Debited", `{"account":"b","amount":10,"balance":20}`), event("Credited", `{"account":"a","amount":10,"balance":80}`)))

	var events []eventstore.ReadEvent
	for _, eventType := range []string{"Opened", "Opened", "Debited", "Credited", "Debited", "Credited"} {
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
	require.JSONEq(t, `{"account":"a","amount":10,"balance":80}`, string(events[5].Data))
	require.JSONEq(t, `{"account":"b","amount":10,"balance":20}`, string(events[4].Data))
	require.Equal(t, events[4].Position.CommitPosition, events[5].Position.CommitPosition, "one save has one commit position")
}
