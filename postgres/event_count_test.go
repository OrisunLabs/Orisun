package postgres

import (
	"context"
	"testing"

	"github.com/OrisunLabs/Orisun/config"
	"github.com/OrisunLabs/Orisun/internal/storagecontract"
	"github.com/OrisunLabs/Orisun/logging"
	"github.com/stretchr/testify/require"
)

func TestEventCountContract(t *testing.T) {
	container, err := setupTestContainer(t)
	require.NoError(t, err)
	t.Cleanup(func() { _ = container.container.Terminate(context.Background()) })
	db, err := setupTestDatabase(t, container)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	logger, _ := logging.ZapLogger("error")
	mapping := map[string]config.BoundaryToPostgresSchemaMapping{"test_boundary": {Boundary: "test_boundary", Schema: "public"}}
	saver := NewPostgresSaveEvents(t.Context(), db, logger, mapping)
	defer saver.close()
	admin := NewPostgresAdminDB(db, logger, "public", "test_boundary", mapping)
	storagecontract.EventCount(t, saver, NewPostgresGetEvents(db, logger, mapping), admin, "test_boundary")
}
