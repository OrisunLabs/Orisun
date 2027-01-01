package postgres

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	boundarymodel "github.com/OrisunLabs/Orisun/boundary"
	c "github.com/OrisunLabs/Orisun/config"
	"github.com/OrisunLabs/Orisun/eventstore"
	"github.com/OrisunLabs/Orisun/internal/postgrestest"
	"github.com/OrisunLabs/Orisun/internal/statuscode"
	"github.com/OrisunLabs/Orisun/internal/storagecontract"
	"github.com/OrisunLabs/Orisun/logging"
	"github.com/OrisunLabs/Orisun/orisun"
	"github.com/stretchr/testify/require"
)

func TestViews(t *testing.T) {
	cfg := c.InitializeConfig()
	cfg.Backend.Type = "postgres"
	server, err := postgrestest.Start(t.Context(), postgrestest.Config{Image: "postgres:13", User: "test", Password: "test", Database: "testdb"})
	require.NoError(t, err)
	t.Cleanup(func() { _ = server.Terminate(context.Background()) })
	cfg.Postgres.Host, cfg.Postgres.Port, cfg.Postgres.SSLMode = server.Host, server.Port, "disable"
	cfg.Postgres.User, cfg.Postgres.Password, cfg.Postgres.Name = "test", "test", "testdb"
	cfg.Nats.Port = -1
	cfg.Nats.Cluster.Enabled = false
	cfg.Nats.Cluster.Timeout = 5 * time.Second
	logger, err := logging.ZapLogger("error")
	require.NoError(t, err)
	var store *Store
	start := func() {
		cfg.Nats.StoreDir = t.TempDir()
		store, err = Start(t.Context(), cfg, logger)
		require.NoError(t, err)
	}
	start()
	defer func() { store.Close(context.Background()) }()
	active := func(boundary string) {
		require.Eventually(t, func() bool { return store.RequireBoundaryActive(boundary) == nil }, 15*time.Second, 10*time.Millisecond)
	}
	create := func(boundary, schema string) {
		_, err := store.CreateBoundary(t.Context(), boundarymodel.Definition{
			Name: boundary, Description: "Views", Placement: boundarymodel.Placement{Backend: "postgres", Namespace: schema},
		})
		require.NoError(t, err)
		active(boundary)
	}
	save := func(boundary, eventType string, data map[string]any) eventstore.Position {
		t.Helper()
		saved, err := store.SaveEventsV2(t.Context(), []orisun.EventWithMapTags{{EventType: eventType, Data: data}}, boundary, nil)
		require.NoError(t, err)
		return eventstore.Position{CommitPosition: saved.CommitPosition, PreparePosition: saved.PreparePosition}
	}
	read := func(boundary, view string, reached eventstore.Position) (rows []string, err error) {
		ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
		defer cancel()
		err = store.Query(ctx, eventstore.QueryRequest{Boundary: boundary, View: &eventstore.ViewRead{Name: view, Reached: &reached}},
			func(_ context.Context, response eventstore.QueryResponse) error {
				if response.Row != nil {
					rows = append(rows, response.Row.Data)
				}
				return nil
			})
		return rows, err
	}
	notes := map[string]any{"view": "notes", "key": []any{"id"}, "indexes": []any{[]any{"text"}}, "on": map[string]any{
		"Noted": map[string]any{"rows": map[string]any{"id": map[string]any{"$": "event.id"}}, "set": map[string]any{"text": map[string]any{"$": "event.text"}}},
	}}
	note := func(id, text string) map[string]any { return map[string]any{"id": id, "text": text} }

	create("accounts", "shared")
	t.Run("contract", func(t *testing.T) { storagecontract.Views(t, store.OrisunServer, "accounts") })

	t.Run("boundaries share a schema", func(t *testing.T) {
		create("more", "shared")
		save("accounts", orisun.ViewDefinedEventType, notes)
		save("more", orisun.ViewDefinedEventType, notes)
		at := save("accounts", "Noted", note("a", "in accounts"))
		rows, err := read("accounts", "notes", at)
		require.NoError(t, err)
		require.Equal(t, []string{`{"id":"a","text":"in accounts"}`}, rows)
		rows, err = read("more", "notes", save("more", "Noted", note("b", "in more")))
		require.NoError(t, err)
		require.Equal(t, []string{`{"id":"b","text":"in more"}`}, rows)
	})
	t.Run("continues after a restart", func(t *testing.T) {
		store.Close(context.Background())
		start()
		active("more")
		rows, err := read("more", "notes", save("more", "Noted", note("c", "later")))
		require.NoError(t, err)
		require.Len(t, rows, 2)
		ready, err := store.GetEvents(t.Context(), &orisun.GetEventsRequest{Boundary: "more", Count: 10, Direction: orisun.Direction_ASC,
			Query: &orisun.Query{Criteria: []*orisun.Criterion{{Tags: []*orisun.Tag{{Key: orisun.EventTypeKey, Value: orisun.ViewReadyEventType}}}}}})
		require.NoError(t, err)
		require.Len(t, ready, 1, "a restart is no news")
	})
	t.Run("a row that an index cannot hold stops the view at its event", func(t *testing.T) {
		var long strings.Builder // PostgreSQL would compress a repetitive one
		for i := range 2000 {
			fmt.Fprintf(&long, "%x ", i*i*7919)
		}
		batch := []orisun.EventWithMapTags{{EventType: "Noted", Data: note("d", "short")}, {EventType: "Noted", Data: note("e", long.String())}, {EventType: "Noted", Data: note("f", "short")}}
		saved, err := store.SaveEventsV2(t.Context(), batch, "more", nil)
		require.NoError(t, err)
		_, err = read("more", "notes", eventstore.Position(*saved))
		require.Equal(t, statuscode.FailedPrecondition, statuscode.CodeOf(err), "%v", err)
		require.ErrorContains(t, err, fmt.Sprintf("Noted at position (%d, %d)", saved.CommitPosition, saved.PreparePosition-1))
	})
}
