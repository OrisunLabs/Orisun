package postgres

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"testing"

	"github.com/OrisunLabs/Orisun/config"
	coreeventstore "github.com/OrisunLabs/Orisun/eventstore"
	"github.com/OrisunLabs/Orisun/orisun"
	"github.com/OrisunLabs/Orisun/rules"
	"github.com/OrisunLabs/Orisun/views"
	"github.com/stretchr/testify/require"
)

func viewTest(t *testing.T, definition string) (*viewStorage, *rules.View, views.Build) {
	t.Helper()
	container, err := setupTestContainer(t)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, container.container.Terminate(context.Background())) })
	migrated, err := setupTestDatabase(t, container)
	require.NoError(t, err)
	require.NoError(t, migrated.Close())
	db, err := sql.Open("pgx", fmt.Sprintf("host=%s port=%s user=test password=test dbname=testdb sslmode=disable", container.host, container.port))
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	storage := &viewStorage{write: db, read: db, registry: NewBoundaryRegistry(map[string]config.BoundaryToPostgresSchemaMapping{"test_boundary": {Boundary: "test_boundary", Schema: "public"}})}
	view, err := rules.ParseView(definition)
	require.NoError(t, err)
	build, err := storage.Create(t.Context(), "test_boundary", views.Build{View: "v", Definition: definition, Through: views.Mark{Position: orisun.NotExistsPosition()}}, view.Indexes())
	require.NoError(t, err)
	return storage, view, build
}

func addedAt(position int64, id string, amount int) rules.FoundEvent {
	return rules.FoundEvent{
		Position: orisun.Position{CommitPosition: position + 1, PreparePosition: position}, EventType: "Added",
		Data: fmt.Sprintf(`{"id":%q,"amount":%d}`, id, amount), DateCreated: "2026-01-01T00:00:00Z",
	}
}

// A server that has lost its lease without noticing must not apply events again.
func TestViewsApplyEventsOnce(t *testing.T) {
	storage, view, build := viewTest(t, `{"view":"v","key":["id"],"on":{"Opened":{"rows":{"id":{"$":"event.id"}},"set":{"n":0}},"Added":{"rows":{"id":{"$":"event.id"}},"set":{"n":{"$add":[{"$":"row.n"},{"$":"event.amount"}]}}}}}`)
	opened := addedAt(1, "a", 0)
	opened.EventType = "Opened"
	require.NoError(t, storage.Apply(t.Context(), "test_boundary", build.ID, view, []rules.FoundEvent{opened}))
	batch := []rules.FoundEvent{addedAt(2, "a", 5), addedAt(3, "a", 7)}
	results := make(chan error, 4)
	for range cap(results) {
		go func() { results <- storage.Apply(t.Context(), "test_boundary", build.ID, view, batch) }()
	}
	applied := 0
	for range cap(results) {
		if <-results == nil {
			applied++
		}
	}
	require.Equal(t, 1, applied)
	require.NoError(t, storage.Serve(t.Context(), "test_boundary", build.ID))
	result, err := storage.Read(t.Context(), "test_boundary", views.Plan{View: "v"})
	require.NoError(t, err)
	require.Equal(t, `{"id":"a","n":12}`, result.Rows[0].Data)
	require.Equal(t, int64(3), result.Build.Through.PreparePosition)

	require.NoError(t, storage.Remove(t.Context(), "test_boundary", build.ID))
	require.ErrorIs(t, storage.Apply(t.Context(), "test_boundary", build.ID, view, []rules.FoundEvent{addedAt(4, "a", 1)}), errBuildGone)
}

func TestViewReadsUseTheirIndex(t *testing.T) {
	storage, _, build := viewTest(t, `{"view":"v","key":["id"],"indexes":[["group","n"]],"on":{"Added":{"rows":{"id":{"$":"event.id"}},"set":{"n":{"$":"event.amount"}}}}}`)
	queries := viewSQL("public", build.ID)
	_, err := storage.write.Exec("INSERT INTO " + queries.Table + ` SELECT g::TEXT, '{}', json_build_object('group', 's' || g % 500, 'n', 'n' || g) FROM generate_series(1, 20000) AS g`)
	require.NoError(t, err)
	require.NoError(t, storage.Serve(t.Context(), "test_boundary", build.ID))
	statement, args := queries.Page(views.Plan{
		Where: views.Filter{{{Field: "group", Texts: []string{"s7"}}}}, Limit: 25,
		Order: []coreeventstore.ViewOrder{{Field: "n", Descending: true}}, After: []string{"n5", "9"},
	})
	rows, err := storage.read.Query("EXPLAIN "+statement, once(args...)...)
	require.NoError(t, err)
	defer rows.Close()
	var plan strings.Builder
	for rows.Next() {
		var line string
		require.NoError(t, rows.Scan(&line))
		plan.WriteString(line + "\n")
	}
	require.Contains(t, plan.String(), fmt.Sprintf("orisun_view_%d_1", build.ID))
}
