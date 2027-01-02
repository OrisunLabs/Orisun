package postgres

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"
)

// Cluster nodes may start together against an empty database, and PostgreSQL's
// IF NOT EXISTS and OR REPLACE do not serialize concurrent creators.
func TestRunDbScriptsToleratesConcurrentNodes(t *testing.T) {
	container, err := setupTestContainer(t)
	require.NoError(t, err)
	t.Cleanup(func() { _ = container.container.Terminate(context.Background()) })
	db, err := setupTestDatabase(t, container)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	for round := range 10 {
		schema := fmt.Sprintf("fresh_%d", round)
		var nodes errgroup.Group
		for range 5 {
			nodes.Go(func() error { return RunDbScripts(db, "orders", schema, t.Context()) })
		}
		require.NoError(t, nodes.Wait())
	}
}
