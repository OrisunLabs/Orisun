package sqlite

import (
	"context"
	"testing"

	"github.com/OrisunLabs/Orisun/config"
	"github.com/OrisunLabs/Orisun/logging"
	eventstore "github.com/OrisunLabs/Orisun/orisun"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"zombiezen.com/go/sqlite"
)

// A pooled connection must come back without an open transaction however the
// snapshot read ends. One read connection makes every later read reuse it; in
// memory mode the writer shares that connection too.
func TestGetLatestByCriteria_CanceledReadReleasesSnapshot(t *testing.T) {
	for _, mode := range []struct {
		name string
		cfg  config.SqliteConfig
	}{
		{name: "file", cfg: config.SqliteConfig{ReadPoolSize: 1}},
		{name: "memory", cfg: config.SqliteConfig{InMemory: true}},
	} {
		t.Run(mode.name, func(t *testing.T) {
			mode.cfg.Dir = t.TempDir()
			pool, err := OpenBoundaryPoolsWithConfig(t.Context(), mode.cfg, "test")
			require.NoError(t, err)
			defer pool.Close()
			pools := map[string]*BoundaryPools{"test": pool}
			logger, err := logging.ZapLogger("error")
			require.NoError(t, err)
			saver := NewSqliteSaveEvents(pools, logger)
			defer saver.close()
			getter := NewSqliteGetEvents(pools, logger)

			save := func(amount int) error {
				_, _, err := saver.Save(t.Context(), []eventstore.EventWithMapTags{
					mustEvent(t, "Amount", map[string]any{"amount": amount}, nil),
				}, "test", nil)
				return err
			}
			require.NoError(t, save(1))

			// The range criterion calls orisun_compare_number while its SELECT is
			// running, so replacing it cancels at a known point inside the read.
			onReadConn := func(use func(*sqlite.Conn) error) {
				conn, err := pool.Read.Take(t.Context())
				require.NoError(t, err)
				defer pool.Read.Put(conn)
				require.NoError(t, use(conn))
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			onReadConn(func(conn *sqlite.Conn) error {
				return conn.CreateFunction("orisun_compare_number", &sqlite.FunctionImpl{
					NArgs: 2, Deterministic: true,
					Scalar: func(sqlite.Context, []sqlite.Value) (sqlite.Value, error) {
						cancel()
						return sqlite.IntegerValue(1), nil
					},
				})
			})
			query := eventstore.LatestByCriteriaQuery{
				Boundary: "test",
				Criteria: []eventstore.ReadCriterion{{Tags: []eventstore.ReadTag{
					{Key: "amount", Value: "0", Operator: "gt"},
				}}},
			}
			_, err = getter.GetLatestByCriteria(ctx, query)
			require.Error(t, err)
			require.ErrorIs(t, ctx.Err(), context.Canceled, "the read must be canceled while running")
			onReadConn(registerTagComparison)

			// Assert, not require: each symptom of a leaked transaction is separate.
			assert.NoError(t, save(2))
			events, err := getter.GetBatch(t.Context(), &eventstore.GetEventsRequest{
				Boundary: "test", Direction: eventstore.Direction_ASC, Count: 10,
			})
			assert.NoError(t, err)
			assert.Len(t, events, 2, "plain reads must see events saved after the canceled read")
			latest, err := getter.GetLatestByCriteria(t.Context(), query)
			if assert.NoError(t, err) {
				assert.True(t, latest.Matches[0].Found)
				assert.JSONEq(t, `{"amount":2}`, latest.Matches[0].Event.Data)
			}
		})
	}
}
