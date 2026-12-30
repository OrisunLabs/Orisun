package sqlite

import (
	"testing"

	"github.com/OrisunLabs/Orisun/config"
	"github.com/OrisunLabs/Orisun/internal/storagecontract"
	"github.com/OrisunLabs/Orisun/logging"
	"github.com/OrisunLabs/Orisun/orisun"
	"github.com/stretchr/testify/require"
	"zombiezen.com/go/sqlite/sqlitex"
)

func TestEventCountContract(t *testing.T) {
	dir := t.TempDir()
	events, err := OpenBoundaryPools(t.Context(), dir, "test")
	require.NoError(t, err)
	defer events.Close()
	metadata, err := OpenMetadataPoolsWithConfig(t.Context(), config.SqliteConfig{Dir: dir}, "test")
	require.NoError(t, err)
	defer metadata.Close()
	pools := map[string]*BoundaryPools{"test": events}
	logger, _ := logging.ZapLogger("error")
	saver := NewSqliteSaveEvents(pools, logger)
	defer saver.close()
	admin := NewSqliteAdminDBWithMetadata(pools, map[string]*BoundaryPools{"test": metadata}, "test", logger)
	storagecontract.EventCount(t, saver, NewSqliteGetEvents(pools, logger), admin, "test")

	// Upgrading discards an inflated count; the next event restores an exact one.
	conn, err := metadata.Write.Take(t.Context())
	require.NoError(t, err)
	require.NoError(t, sqlitex.ExecuteScript(conn, "UPDATE events_count SET event_count = 7; PRAGMA user_version = 2;", nil))
	require.NoError(t, applyMetadataMigrations(conn))
	metadata.Write.Put(conn)
	count, err := admin.GetEventsCount(t.Context(), "test")
	require.NoError(t, err)
	require.Equal(t, 6, count)

	tx, gid, err := saver.SavePrepared(t.Context(), orisun.PreparedEventBatch{{EventType: "Counted", DataJSON: `{}`, MetadataJSON: `{}`}}, "test", nil)
	require.NoError(t, err)
	count, advanced, err := admin.AdvanceEventCount(t.Context(), "test", "Event_Count_Projection__test", &orisun.Position{CommitPosition: parseTxID(tx), PreparePosition: gid})
	require.NoError(t, err)
	require.True(t, advanced)
	require.Equal(t, 7, count)
}
