package sqlite

import (
	"context"
	"strings"
	"testing"
	"time"

	boundarymodel "github.com/OrisunLabs/Orisun/boundary"
	c "github.com/OrisunLabs/Orisun/config"
	coreeventstore "github.com/OrisunLabs/Orisun/eventstore"
	"github.com/OrisunLabs/Orisun/logging"
	"github.com/OrisunLabs/Orisun/orisun"
	"github.com/goccy/go-json"
	"github.com/stretchr/testify/require"
)

func TestEmbeddedSQLiteSubscriptionUsesBackendOperators(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	cfg := c.InitializeConfig()
	cfg.Backend.Type = "sqlite"
	cfg.Sqlite.Dir = t.TempDir()
	cfg.SubscriptionIdleThreshold = time.Hour // Commits must wake the subscription.
	store, err := Start(ctx, cfg, testLogger(t))
	require.NoError(t, err)
	defer store.Close()
	_, err = store.CreateBoundary(ctx, boundarymodel.Definition{Name: "sales", Placement: boundarymodel.Placement{Backend: "sqlite", Namespace: "sales"}})
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		boundary, err := store.GetBoundary(ctx, "sales")
		return err == nil && boundary.Status == boundarymodel.StatusActive && store.RequireBoundaryActive("sales") == nil
	}, 5*time.Second, 10*time.Millisecond)

	query := coreeventstore.Query{Criteria: []coreeventstore.Criterion{
		{Tags: []coreeventstore.Tag{{Key: "__eventType", Value: "SaleAdded"}, {Key: "amount", Value: "10", Operator: "gte"}, {Key: "amount", Value: "20", Operator: "lt"}}},
		{Tags: []coreeventstore.Tag{{Key: "override", Value: "true", Operator: "eq"}}},
	}}
	received := make(chan coreeventstore.ReadEvent, 3)
	subCtx, stopSubscription := context.WithCancel(ctx)
	defer stopSubscription()
	result := make(chan error, 1)
	go func() {
		result <- store.SubscribeToEvents(subCtx, coreeventstore.SubscribeRequest{Boundary: "sales", SubscriberName: "native-query", AfterPosition: &coreeventstore.Position{}, Query: query}, func(_ context.Context, event coreeventstore.ReadEvent) error {
			select {
			case received <- event:
				return nil
			case <-subCtx.Done():
				return subCtx.Err()
			}
		})
	}()
	large := strings.Repeat("x", 2*1024*1024)
	_, err = store.SaveEventsV2(ctx, []orisun.EventWithMapTags{
		{EventType: "SaleAdded", Data: map[string]any{"probeId": "match-10", "amount": 10, "payload": large}},
		{EventType: "SaleAdded", Data: map[string]any{"probeId": "not-matching", "amount": 25}},
		{EventType: "SaleAdded", Data: map[string]any{"probeId": "match-19", "amount": 19}},
		{EventType: "Other", Data: map[string]any{"probeId": "override", "override": true}},
	}, "sales", nil)
	require.NoError(t, err)
	var previous coreeventstore.Position
	for _, id := range []string{"match-10", "match-19", "override"} {
		select {
		case event := <-received:
			var probe struct {
				ProbeID string `json:"probeId"`
			}
			require.NoError(t, json.Unmarshal([]byte(event.Data), &probe))
			require.Equal(t, id, probe.ProbeID)
			require.True(t, event.Position.After(previous))
			previous = event.Position
			if id == "match-10" {
				require.Contains(t, event.Data, large)
			}
		case <-ctx.Done():
			t.Fatal("a commit did not wake the subscription")
		}
	}
	stopSubscription()
	select {
	case err := <-result:
		require.ErrorIs(t, err, context.Canceled)
	case <-ctx.Done():
		t.Fatal("subscription did not stop")
	}
}

func TestStartRefusesClusterSettings(t *testing.T) {
	for name, configure := range map[string]func(*c.AppConfig){
		"clustering":    func(cfg *c.AppConfig) { cfg.Nats.Cluster.Enabled = true },
		"external NATS": func(cfg *c.AppConfig) { cfg.Nats.URL = "nats://localhost:4222" },
	} {
		t.Run(name, func(t *testing.T) {
			cfg := c.InitializeConfig()
			cfg.Sqlite.Dir = t.TempDir()
			configure(&cfg)
			_, err := Start(t.Context(), cfg, nil)
			require.ErrorContains(t, err, "embedded/postgrescluster")
		})
	}
}

func testLogger(t *testing.T) logging.Logger {
	t.Helper()
	logger, err := logging.ZapLogger("error")
	require.NoError(t, err)
	return logger
}
