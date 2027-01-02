package sqlite

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	boundarymodel "github.com/OrisunLabs/Orisun/boundary"
	c "github.com/OrisunLabs/Orisun/config"
	"github.com/OrisunLabs/Orisun/eventstore"
	"github.com/OrisunLabs/Orisun/internal/storagecontract"
	"github.com/OrisunLabs/Orisun/orisun"
	"github.com/stretchr/testify/require"
)

func viewConfig(t *testing.T, dir string) c.AppConfig {
	cfg := c.InitializeConfig()
	cfg.Backend.Type = "sqlite"
	cfg.Sqlite.Dir = dir
	cfg.Nats.Port = -1
	cfg.Nats.StoreDir = t.TempDir()
	cfg.Nats.Cluster.Enabled = false
	cfg.Nats.Cluster.Timeout = 5 * time.Second
	return cfg
}

func startWithBoundary(t *testing.T, cfg c.AppConfig, boundary string, options ...StartOption) *Store {
	t.Helper()
	store, err := Start(t.Context(), cfg, testLogger{}, options...)
	require.NoError(t, err)
	t.Cleanup(store.Close)
	openBoundary(t, store, boundary)
	return store
}

func openBoundary(t *testing.T, store *Store, boundary string) {
	t.Helper()
	if _, err := store.GetBoundary(t.Context(), boundary); err != nil {
		_, err = store.CreateBoundary(t.Context(), boundarymodel.Definition{
			Name: boundary, Description: "Views", Placement: boundarymodel.Placement{Backend: "sqlite", Namespace: boundary},
		})
		require.NoError(t, err)
	}
	require.Eventually(t, func() bool { return store.RequireBoundaryActive(boundary) == nil }, 15*time.Second, 10*time.Millisecond)
}

func TestViews(t *testing.T) {
	storagecontract.Views(t, startWithBoundary(t, viewConfig(t, t.TempDir()), "accounts").OrisunServer, "accounts")
}

func TestViewsInMemory(t *testing.T) {
	cfg := viewConfig(t, "")
	cfg.Sqlite.InMemory = true
	storagecontract.Views(t, startWithBoundary(t, cfg, "accounts").OrisunServer, "accounts")
}

func TestViewsAfterRestart(t *testing.T) {
	dir := t.TempDir()
	restart := func(store *Store) *Store {
		if store != nil {
			store.Close()
		}
		return startWithBoundary(t, viewConfig(t, dir), "notes")
	}
	save := func(store *Store, eventType string, data map[string]any) eventstore.Position {
		t.Helper()
		saved, err := store.SaveEventsV2(t.Context(), []orisun.EventWithMapTags{{EventType: eventType, Data: data}}, "notes", nil)
		require.NoError(t, err)
		return eventstore.Position{CommitPosition: saved.CommitPosition, PreparePosition: saved.PreparePosition}
	}
	rows := func(store *Store, reached eventstore.Position) (rows []string) {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
		defer cancel()
		require.NoError(t, store.Query(ctx, eventstore.QueryRequest{Boundary: "notes", View: &eventstore.ViewRead{Name: "notes", Reached: &reached}},
			func(_ context.Context, response eventstore.QueryResponse) error {
				if response.Row != nil {
					rows = append(rows, response.Row.Data)
				}
				return nil
			}))
		return rows
	}
	note := func(id string, n int) map[string]any { return map[string]any{"id": id, "text": fmt.Sprint("text ", n)} }
	copyLog := func(from, to string) {
		for _, suffix := range []string{"", "-wal", "-shm"} {
			_ = os.Remove(filepath.Join(to, "notes.db"+suffix))
			if data, err := os.ReadFile(filepath.Join(from, "notes.db"+suffix)); err == nil {
				require.NoError(t, os.WriteFile(filepath.Join(to, "notes.db"+suffix), data, 0o600))
			}
		}
	}

	store := restart(nil)
	_, err := os.Stat(filepath.Join(dir, "notes.views.db"))
	require.ErrorIs(t, err, os.ErrNotExist, "a boundary without views has no file for them")
	save(store, orisun.ViewDefinedEventType, map[string]any{"view": "notes", "key": []any{"id"}, "on": map[string]any{
		"Noted": map[string]any{"rows": map[string]any{"id": map[string]any{"$": "event.id"}}, "set": map[string]any{"text": map[string]any{"$": "event.text"}}},
	}})
	at := save(store, "Noted", note("a", 1))
	require.Len(t, rows(store, at), 1)

	store = restart(store)
	at = save(store, "Noted", note("b", 2))
	require.Equal(t, []string{`{"id":"a","text":"text 1"}`, `{"id":"b","text":"text 2"}`}, rows(store, at))
	ready := func() (n int) {
		require.NoError(t, store.Query(t.Context(), eventstore.QueryRequest{Boundary: "notes", Query: eventstore.Query{Criteria: []eventstore.Criterion{
			{Tags: []eventstore.Tag{{Key: orisun.EventTypeKey, Value: orisun.ViewReadyEventType}}}}}},
			func(_ context.Context, response eventstore.QueryResponse) error {
				if response.Event != nil {
					n++
				}
				return nil
			}))
		return n
	}
	require.Equal(t, 1, ready(), "a restart is no news")

	// The file of a view is only a copy.
	store.Close()
	require.NoError(t, os.Remove(filepath.Join(dir, "notes.views.db")))
	backup := t.TempDir()
	copyLog(dir, backup)
	store = restart(nil)
	require.Len(t, rows(store, at), 2)
	save(store, "Noted", note("c", 3))
	at = save(store, "Noted", note("d", 4))
	require.Len(t, rows(store, at), 4)

	// An older log is restored, and has grown past the view by the time it starts.
	store.Close()
	copyLog(backup, dir)
	views := filepath.Join(dir, "notes.views.db")
	require.NoError(t, os.Rename(views, views+".kept"))
	store = restart(nil)
	for n := range 6 {
		at = save(store, "Noted", note("e", n))
	}
	store.Close()
	for _, suffix := range []string{"", "-wal", "-shm"} {
		_ = os.Remove(views + suffix)
	}
	require.NoError(t, os.Rename(views+".kept", views))
	store = restart(nil)
	require.Eventually(t, func() bool {
		got := 0
		err := store.Query(t.Context(), eventstore.QueryRequest{Boundary: "notes", View: &eventstore.ViewRead{Name: "notes"}}, func(_ context.Context, r eventstore.QueryResponse) error {
			if r.Row != nil {
				got++
			}
			return nil
		})
		return err == nil && got == 3
	}, 15*time.Second, 10*time.Millisecond, "the rows of events that the log does not have are gone")
	require.Equal(t, []string{`{"id":"a","text":"text 1"}`, `{"id":"b","text":"text 2"}`, `{"id":"e","text":"text 5"}`}, rows(store, at))
}
