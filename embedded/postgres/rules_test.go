package postgres

import (
	"context"
	"testing"
	"time"

	boundarymodel "github.com/OrisunLabs/Orisun/boundary"
	c "github.com/OrisunLabs/Orisun/config"
	"github.com/OrisunLabs/Orisun/internal/postgrestest"
	"github.com/OrisunLabs/Orisun/internal/statuscode"
	"github.com/OrisunLabs/Orisun/logging"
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
	cfg.Backend.Type = "postgres"
	server, err := postgrestest.Start(ctx, postgrestest.Config{Image: "postgres:13", User: "test", Password: "test", Database: "testdb"})
	require.NoError(t, err)
	t.Cleanup(func() { _ = server.Terminate(context.Background()) })
	cfg.Postgres.Host, cfg.Postgres.Port, cfg.Postgres.SSLMode = server.Host, server.Port, "disable"
	cfg.Postgres.User, cfg.Postgres.Password, cfg.Postgres.Name = "test", "test", "testdb"
	logger, err := logging.ZapLogger("error")
	require.NoError(t, err)
	cfg.Nats.Port = -1
	cfg.Nats.StoreDir = t.TempDir()
	cfg.Nats.Cluster.Enabled = false
	cfg.Nats.Cluster.Timeout = 5 * time.Second
	store, err := Start(ctx, cfg, logger)
	require.NoError(t, err)
	defer store.Close(context.Background())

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
		Name: "users", Description: "Users", Placement: boundarymodel.Placement{Backend: "postgres", Namespace: "users"},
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
