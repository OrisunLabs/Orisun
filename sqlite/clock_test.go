package sqlite

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	boundarymodel "github.com/OrisunLabs/Orisun/boundary"
	"github.com/OrisunLabs/Orisun/config"
	"github.com/OrisunLabs/Orisun/logging"
	eventstore "github.com/OrisunLabs/Orisun/orisun"
	"github.com/stretchr/testify/require"
	"zombiezen.com/go/sqlite"
	"zombiezen.com/go/sqlite/sqlitex"
)

// Every event of the store is dated by the supplied clock: those that start a
// log, those that callers save, and those that rules record.
func TestSuppliedClockDatesEveryEvent(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	logger, err := logging.ZapLogger("error")
	require.NoError(t, err)
	var moment atomic.Pointer[time.Time]
	set := func(at time.Time) { moment.Store(&at) }
	start := time.Date(2020, 1, 2, 3, 4, 5, 123456789, time.FixedZone("Lagos", 3600))
	set(start)
	dir := t.TempDir()
	runtime, err := InitializeSqliteDatabaseRuntimeWithLockProvider(ctx, config.SqliteConfig{Dir: dir},
		config.AdminConfig{Boundary: "admin"}, provisioningTestLock{}, logger, WithClock(func() time.Time { return *moment.Load() }))
	require.NoError(t, err)
	definition := boundarymodel.Definition{Name: "bank", Placement: boundarymodel.Placement{Backend: "sqlite", Namespace: "bank"}}
	require.NoError(t, runtime.ProvisionBoundary(ctx, definition))
	require.NoError(t, runtime.InstallBoundary(ctx, definition))

	save := func(event eventstore.PreparedEvent) {
		_, _, err := runtime.SaveEvents.SavePrepared(ctx, eventstore.PreparedEventBatch{event}, "bank", nil)
		require.NoError(t, err)
	}
	save(defineRule(`{"rule":"open","on":"Open","record":[{"__eventType":"Opened","at":{"$":"event.__dateCreated"}}]}`))
	set(start.Add(-time.Hour)) // a clock may move backwards
	save(ruleEvent("Open", `{}`))
	cancel()
	<-runtime.Closed

	for _, boundary := range []string{"admin", "bank"} {
		conn, err := sqlite.OpenConn(dir+"/"+boundary+".db", sqlite.OpenReadOnly)
		require.NoError(t, err)
		counts := map[string]int{}
		require.NoError(t, sqlitex.ExecuteTransient(conn, "SELECT date_created, event_type, data ->> 'at' FROM orisun_es_event", &sqlitex.ExecOptions{
			ResultFunc: func(stmt *sqlite.Stmt) error {
				counts[stmt.ColumnText(0)]++
				if stmt.ColumnText(1) == "Opened" {
					require.Equal(t, stmt.ColumnText(0), stmt.ColumnText(2))
				}
				return nil
			},
		}))
		require.NoError(t, conn.Close())
		first, second := "2020-01-02T02:04:05.123456789Z", "2020-01-02T01:04:05.123456789Z"
		require.Positive(t, counts[first])
		delete(counts, first)
		if boundary == "bank" {
			require.Equal(t, map[string]int{second: 2}, counts)
		} else {
			require.Empty(t, counts)
		}
	}
}
