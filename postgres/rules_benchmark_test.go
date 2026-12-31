package postgres

import (
	"context"
	"fmt"
	"testing"

	"github.com/OrisunLabs/Orisun/config"
	"github.com/OrisunLabs/Orisun/logging"
	"github.com/OrisunLabs/Orisun/orisun"
	"github.com/stretchr/testify/require"
)

func BenchmarkPostgres_Rules(b *testing.B) {
	for _, batch := range []int{1, 128} {
		for _, count := range []int{0, 1, 5} {
			b.Run(fmt.Sprintf("batch=%d/rules=%d", batch, count), func(b *testing.B) {
				t := &testing.T{}
				container, err := setupTestContainer(t)
				require.NoError(b, err)
				defer func() { _ = container.container.Terminate(context.Background()) }()
				db, err := setupTestDatabase(t, container)
				require.NoError(b, err)
				defer db.Close()
				logger, err := logging.ZapLogger("error")
				require.NoError(b, err)
				saver := NewPostgresSaveEvents(b.Context(), db, logger, map[string]config.BoundaryToPostgresSchemaMapping{
					"test_boundary": {Boundary: "test_boundary", Schema: "public"},
				})
				defer saver.close()
				_, err = db.Exec(`CREATE INDEX username ON public.test_boundary_orisun_es_event ((data ->> 'username'), event_type, global_id DESC)`)
				require.NoError(b, err)
				next := 0
				flush := func(size int) {
					saves := make([]preparedPostgresSave, size)
					for i := range saves {
						saves[i], err = saver.prepareSave(orisun.PreparedEventBatch{{
							EventType: "UserRegistered", DataJSON: fmt.Sprintf(`{"username":"user-%d"}`, next), MetadataJSON: "{}",
						}}, nil)
						require.NoError(b, err)
						next++
					}
					outcomes, err := saver.executeBatch(b.Context(), "test_boundary", saves)
					require.NoError(b, err)
					for _, outcome := range outcomes {
						require.NoError(b, outcome.err)
					}
				}
				for range 20 {
					flush(500)
				}
				for i := range count {
					_, _, err := saver.SavePrepared(b.Context(), orisun.PreparedEventBatch{{EventType: "$RuleDefined", MetadataJSON: "{}", DataJSON: fmt.Sprintf(`{"rule":"r%d","on":"UserRegistered",
 "find":{"found":[{"__eventType":"UserRegistered","username":{"$":"event.username"}}]},
 "require":{"allowed":{"$not":{"$equal":[{"$":"found.__eventType"},"UserRegistered"]}}}}`, i)}}, "test_boundary", nil)
					require.NoError(b, err)
				}
				_, err = db.Exec(`ANALYZE public.test_boundary_orisun_es_event`)
				require.NoError(b, err)
				flush(batch)
				b.ResetTimer()
				for range b.N {
					flush(batch)
				}
				b.ReportMetric(float64(b.Elapsed().Microseconds())/float64(b.N*batch), "us/save")
			})
		}
	}
}
