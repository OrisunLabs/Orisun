package sqlite

import (
	"context"
	"fmt"
	natsgo "github.com/nats-io/nats.go"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"

	common "github.com/OrisunLabs/Orisun/admin/slices/common"
	"github.com/OrisunLabs/Orisun/config"
	"github.com/OrisunLabs/Orisun/logging"
	"github.com/OrisunLabs/Orisun/orisun"
)

const (
	benchBoundary        = "bench_boundary"
	benchNumStreams      = 500
	benchEventsPerStream = 20
)

// setupBenchmarkPools opens a single-boundary pool set against a temp directory
// using SQLite's durable FULL synchronous mode.
// Returns the SqliteSaveEvents/SqliteAdminDB and a teardown closure.
func setupBenchmarkPools(b testing.TB) (*SqliteSaveEvents, *SqliteGetEvents, *SqliteAdminDB, func()) {
	return setupBenchmarkPoolsWithSynchronous(b, "FULL")
}

func setupBenchmarkPoolsWithSynchronous(b testing.TB, synchronous string) (*SqliteSaveEvents, *SqliteGetEvents, *SqliteAdminDB, func()) {
	b.Helper()
	dir := b.TempDir()
	logger, err := logging.ZapLogger("warn")
	require.NoError(b, err)

	bp, err := OpenBoundaryPoolsWithConfig(context.Background(), config.SqliteConfig{
		Dir:         dir,
		Synchronous: synchronous,
	}, benchBoundary)
	require.NoError(b, err, "open pools")
	pools := map[string]*BoundaryPools{benchBoundary: bp}

	saver := NewSqliteSaveEvents(pools, logger)
	getter := NewSqliteGetEvents(pools, logger)
	admin := NewSqliteAdminDB(pools, benchBoundary, logger)

	return saver, getter, admin, func() {
		saver.close()
		_ = bp.Close()
	}
}

type benchFakeJetStream struct {
	jetstream.JetStream
}

func BenchmarkSqlite_GroupCommitBatchSize(b *testing.B) {
	for _, batchSize := range []int{1, 128, 512, 1024} {
		for _, conc := range []int{1, 16, 100, 1024} {
			b.Run(fmt.Sprintf("batch=%d/workers=%d", batchSize, conc), func(b *testing.B) {
				saver, _, _, teardown := setupBenchmarkPools(b)
				defer teardown()
				configureGCTest(saver, func(cfg *config.SqliteGroupCommitConfig) { cfg.MaxBatchRequests = batchSize })
				save := saver.Save

				ctx := context.Background()
				b.ResetTimer()

				var done int64
				var wg sync.WaitGroup
				startCh := make(chan struct{})
				start := time.Now()
				for w := 0; w < conc; w++ {
					wg.Add(1)
					go func() {
						defer wg.Done()
						<-startCh
						for {
							i := atomic.AddInt64(&done, 1)
							if i > int64(b.N) {
								return
							}
							_, _, err := save(ctx, []orisun.EventWithMapTags{{
								EventType: "Bench",
								Data:      `{"k":"v"}`,
								Metadata:  `{}`,
							}}, benchBoundary, nil)
							if err != nil {
								b.Errorf("save failed: %v", err)
								return
							}
						}
					}()
				}
				close(startCh)
				wg.Wait()
				b.ReportMetric(float64(b.N)/time.Since(start).Seconds(), "events/sec")
			})
		}
	}
}

// BenchmarkSqlite_GroupCommitDelay sweeps gcMaxDelay to show its throughput /
// latency trade: a nonzero delay makes the worker wait to fill batches, which
// can help sustained high concurrency but directly taxes the lone writer —
// every solo save waits out the full delay before its flush.
func BenchmarkSqlite_GroupCommitDelay(b *testing.B) {
	for _, delay := range []time.Duration{0, time.Millisecond, 10 * time.Millisecond} {
		for _, conc := range []int{1, 100} {
			b.Run(fmt.Sprintf("delay=%s/workers=%d", delay, conc), func(b *testing.B) {
				saver, _, _, teardown := setupBenchmarkPools(b)
				defer teardown()
				configureGCTest(saver, func(cfg *config.SqliteGroupCommitConfig) { cfg.MaxDelay = delay })

				ctx := context.Background()
				b.ResetTimer()

				var done int64
				var wg sync.WaitGroup
				startCh := make(chan struct{})
				start := time.Now()
				for w := 0; w < conc; w++ {
					wg.Add(1)
					go func() {
						defer wg.Done()
						<-startCh
						for {
							i := atomic.AddInt64(&done, 1)
							if i > int64(b.N) {
								return
							}
							_, _, err := saver.Save(ctx, []orisun.EventWithMapTags{{
								EventType: "Bench",
								Data:      `{"k":"v"}`,
								Metadata:  `{}`,
							}}, benchBoundary, nil)
							if err != nil {
								b.Errorf("save failed: %v", err)
								return
							}
						}
					}()
				}
				close(startCh)
				wg.Wait()
				b.ReportMetric(float64(b.N)/time.Since(start).Seconds(), "events/sec")
			})
		}
	}
}

// BenchmarkSqlite_GroupCommitBatchSize_CCC compares flush sizes for CCC saves.
// Use a fixed -benchtime=Nx for comparable table sizes across configurations.
func BenchmarkSqlite_GroupCommitBatchSize_CCC(b *testing.B) {
	benchmarkSqliteGroupCommitCCC(b, false)
}

func BenchmarkSqlite_GroupCommitBatchSize_GeneralCCC(b *testing.B) {
	benchmarkSqliteGroupCommitCCC(b, true)
}

func benchmarkSqliteGroupCommitCCC(b *testing.B, general bool) {
	for _, batchSize := range []int{1, sqliteGroupCommitMaxBatchRequests} {
		for _, conc := range []int{16, 32, 64, 100} {
			b.Run(fmt.Sprintf("batch=%d/workers=%d", batchSize, conc), func(b *testing.B) {
				saver, _, admin, teardown := setupBenchmarkPools(b)
				defer teardown()
				configureGCTest(saver, func(cfg *config.SqliteGroupCommitConfig) { cfg.MaxBatchRequests = batchSize })
				save := saver.Save

				ctx := context.Background()
				streamIds, positions := prepopulateStreams(b, ctx, saver, conc, 5)
				require.NoError(b, admin.CreateBoundaryIndex(ctx, benchBoundary, "stream_id",
					[]common.IndexField{{JsonKey: "stream_id", ValueType: "text"}}, nil, ""))

				// One goroutine per stream: within a stream saves are causally
				// ordered (each carries the previous position), across streams
				// they are independent and can share a flush.
				perWorker := b.N / conc
				if perWorker == 0 {
					perWorker = 1
				}
				b.ResetTimer()
				var wg sync.WaitGroup
				startCh := make(chan struct{})
				start := time.Now()
				for w := 0; w < conc; w++ {
					wg.Add(1)
					go func(w int) {
						defer wg.Done()
						<-startCh
						pos := positions[w]
						for i := 0; i < perWorker; i++ {
							data := fmt.Sprintf(`{"stream_id":"%s","sequence":%d}`, streamIds[w], 5+i)
							query := &orisun.Query{Criteria: []*orisun.Criterion{{
								Tags: []*orisun.Tag{{Key: "stream_id", Value: streamIds[w]}},
							}}}
							if general {
								// A second OR criterion keeps a single observed position while
								// exercising redundant AND/OR criteria in the CCC path.
								query.Criteria = append(query.Criteria, &orisun.Criterion{Tags: []*orisun.Tag{
									{Key: "stream_id", Value: streamIds[w]},
									{Key: "benchmark_shape", Value: "general"},
								}})
							}
							tranID, gid, err := save(ctx, []orisun.EventWithMapTags{{
								EventType: "OrderPlaced",
								Data:      data,
								Metadata:  `{}`,
							}}, benchBoundary, []*orisun.ConsistencyObservation{{Query: query, Position: pos}})
							if err != nil {
								b.Errorf("save failed: %v", err)
								return
							}
							pos = &orisun.Position{CommitPosition: parseTxID(tranID), PreparePosition: gid}
						}
					}(w)
				}
				close(startCh)
				wg.Wait()
				b.ReportMetric(float64(perWorker*conc)/time.Since(start).Seconds(), "events/sec")
			})
		}
	}
}

// BenchmarkSqlite_EventStoreBurst10000 exercises the EventStore save handler.
// Compare this with BenchmarkSqlite_Burst10000 to isolate handler overhead.
func BenchmarkSqlite_EventStoreBurst10000(b *testing.B) {
	const burst = 10000

	for i := 0; i < b.N; i++ {
		b.StopTimer()

		saver, getter, _, teardown := setupBenchmarkPools(b)
		logger, err := logging.ZapLogger("warn")
		require.NoError(b, err)
		server := orisun.NewEventStoreServer(
			benchFakeJetStream{},
			saver,
			getter,
			nil,
			nil,
			logger,
		)

		events := make([]*orisun.EventToSave, burst)
		for j := 0; j < burst; j++ {
			events[j] = &orisun.EventToSave{
				EventType: "BurstEvent",
				Data:      `{"k":"v"}`,
				Metadata:  `{}`,
			}
		}

		ctx := context.Background()
		var wg sync.WaitGroup
		var ok, fail int64
		startCh := make(chan struct{})
		wg.Add(burst)
		for j := 0; j < burst; j++ {
			ev := events[j]
			go func() {
				defer wg.Done()
				<-startCh
				if _, err := server.SaveEventsV2(ctx, &orisun.SaveEventsV2Request{
					Boundary: benchBoundary,
					Events:   []*orisun.EventToSave{ev},
				}); err != nil {
					atomic.AddInt64(&fail, 1)
					return
				}
				atomic.AddInt64(&ok, 1)
			}()
		}

		b.StartTimer()
		startTime := time.Now()
		close(startCh)
		wg.Wait()
		elapsed := time.Since(startTime)
		b.StopTimer()

		if fail > 0 {
			b.Errorf("burst had %d failures", fail)
		}
		b.ReportMetric(float64(ok)/elapsed.Seconds(), "events/sec")
		b.ReportMetric(float64(elapsed.Milliseconds()), "ms/burst")
		teardown()
	}
}

func parseTxID(s string) int64 {
	n, _ := strconv.ParseInt(s, 10, 64)
	return n
}

// prepopulateStreams creates events for `numStreams` streams with `eventsPerStream` each,
// returning the stream IDs and final positions per stream.
func prepopulateStreams(
	b *testing.B,
	ctx context.Context,
	saver *SqliteSaveEvents,
	numStreams, eventsPerStream int,
) ([]string, []*orisun.Position) {
	streamIds := make([]string, numStreams)
	positions := make([]*orisun.Position, numStreams)

	for i := 0; i < numStreams; i++ {
		id, err := uuid.NewV7()
		require.NoError(b, err)
		streamIds[i] = id.String()
	}

	for sIdx := 0; sIdx < numStreams; sIdx++ {
		streamID := streamIds[sIdx]
		pos := orisun.NotExistsPosition()

		for e := 0; e < eventsPerStream; e++ {

			data := fmt.Sprintf(`{"stream_id":"%s","sequence":%d}`, streamID, e)
			meta := fmt.Sprintf(`{"timestamp":"%s"}`, time.Now().Format(time.RFC3339))

			tranID, gid, err := saver.Save(ctx, []orisun.EventWithMapTags{{
				EventType: "OrderPlaced",
				Data:      data,
				Metadata:  meta,
			}}, benchBoundary, nil)
			require.NoError(b, err, "prepopulate stream=%d event=%d", sIdx, e)

			pos = orisun.Position{
				CommitPosition:  parseTxID(tranID),
				PreparePosition: gid,
			}
		}

		positions[sIdx] = &orisun.Position{
			CommitPosition:  pos.CommitPosition,
			PreparePosition: pos.PreparePosition,
		}
	}

	return streamIds, positions
}

// BenchmarkSqlite_ConsistencyCheck_NoIndex measures Save throughput with a CCC criterion
// against an unindexed table. Mirrors postgres/postgres_benchmark_test.go for direct comparison.
func BenchmarkSqlite_ConsistencyCheck_NoIndex(b *testing.B) {
	saver, _, _, teardown := setupBenchmarkPools(b)
	defer teardown()

	ctx := context.Background()
	streamIds, positions := prepopulateStreams(b, ctx, saver, benchNumStreams, benchEventsPerStream)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		sIdx := i % benchNumStreams
		streamID := streamIds[sIdx]

		data := fmt.Sprintf(`{"stream_id":"%s","sequence":%d}`, streamID, benchEventsPerStream+i)
		meta := fmt.Sprintf(`{"timestamp":"%s"}`, time.Now().Format(time.RFC3339))

		query := &orisun.Query{
			Criteria: []*orisun.Criterion{{
				Tags: []*orisun.Tag{{Key: "stream_id", Value: streamID}},
			}},
		}

		pos := positions[sIdx]
		tranID, gid, err := saver.Save(ctx, []orisun.EventWithMapTags{{
			EventType: "OrderPlaced",
			Data:      data,
			Metadata:  meta,
		}}, benchBoundary, []*orisun.ConsistencyObservation{{Query: query, Position: pos}})
		require.NoError(b, err, "iteration %d", i)

		newPos := orisun.Position{CommitPosition: parseTxID(tranID), PreparePosition: gid}
		positions[sIdx] = &newPos
	}
	b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "saves/sec")
}

// BenchmarkSqlite_ConsistencyCheck_WithIndex creates a JSON-expression partial index
// on stream_id before measuring, isolating the index-vs-scan delta on the CCC path.
func BenchmarkSqlite_ConsistencyCheck_WithIndex(b *testing.B) {
	saver, _, admin, teardown := setupBenchmarkPools(b)
	defer teardown()

	ctx := context.Background()
	streamIds, positions := prepopulateStreams(b, ctx, saver, benchNumStreams, benchEventsPerStream)

	require.NoError(b, admin.CreateBoundaryIndex(ctx, benchBoundary, "stream_id",
		[]common.IndexField{{JsonKey: "stream_id", ValueType: "text"}}, nil, ""))

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		sIdx := i % benchNumStreams
		streamID := streamIds[sIdx]

		data := fmt.Sprintf(`{"stream_id":"%s","sequence":%d}`, streamID, benchEventsPerStream+i)
		meta := fmt.Sprintf(`{"timestamp":"%s"}`, time.Now().Format(time.RFC3339))

		query := &orisun.Query{
			Criteria: []*orisun.Criterion{{
				Tags: []*orisun.Tag{{Key: "stream_id", Value: streamID}},
			}},
		}

		pos := positions[sIdx]
		tranID, gid, err := saver.Save(ctx, []orisun.EventWithMapTags{{
			EventType: "OrderPlaced",
			Data:      data,
			Metadata:  meta,
		}}, benchBoundary, []*orisun.ConsistencyObservation{{Query: query, Position: pos}})
		require.NoError(b, err, "iteration %d", i)

		positions[sIdx] = &orisun.Position{CommitPosition: parseTxID(tranID), PreparePosition: gid}
	}
	b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "saves/sec")
}

// BenchmarkSqlite_SerialSave_NoCriteria measures the bare insert path: no CCC,
// single-event batches, serial.
func BenchmarkSqlite_SerialSave_NoCriteria(b *testing.B) {
	saver, _, _, teardown := setupBenchmarkPools(b)
	defer teardown()

	ctx := context.Background()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, _, err := saver.Save(ctx, []orisun.EventWithMapTags{{
			EventType: "Bench",
			Data:      `{"k":"v"}`,
			Metadata:  `{}`,
		}}, benchBoundary, nil)
		require.NoError(b, err)
	}
	b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "saves/sec")
}

// BenchmarkSqlite_BatchSave varies events-per-call to show amortization across batch sizes.
func BenchmarkSqlite_BatchSave(b *testing.B) {
	for _, batchSize := range []int{1, 10, 100} {
		b.Run(fmt.Sprintf("batch=%d", batchSize), func(b *testing.B) {
			saver, _, _, teardown := setupBenchmarkPools(b)
			defer teardown()

			ctx := context.Background()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				events := make([]orisun.EventWithMapTags, batchSize)
				for j := 0; j < batchSize; j++ {
					events[j] = orisun.EventWithMapTags{
						EventType: "Bench",
						Data:      `{"k":"v"}`,
						Metadata:  `{}`,
					}
				}
				_, _, err := saver.Save(ctx, events, benchBoundary, nil)
				require.NoError(b, err)
			}
			b.ReportMetric(float64(b.N*batchSize)/b.Elapsed().Seconds(), "events/sec")
		})
	}
}

// BenchmarkSqlite_ConcurrentSave saturates the write pool with N goroutines.
// Reports events/sec — the metric to watch for v2 writer-coalescing wins.
func BenchmarkSqlite_ConcurrentSave(b *testing.B) {
	for _, conc := range []int{1, 4, 16, 64} {
		b.Run(fmt.Sprintf("workers=%d", conc), func(b *testing.B) {
			saver, _, _, teardown := setupBenchmarkPools(b)
			defer teardown()

			ctx := context.Background()
			b.ResetTimer()

			var done int64
			var wg sync.WaitGroup
			startCh := make(chan struct{})
			start := time.Now()

			for w := 0; w < conc; w++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					<-startCh
					for {
						i := atomic.AddInt64(&done, 1)
						if i > int64(b.N) {
							return
						}
						_, _, err := saver.Save(ctx, []orisun.EventWithMapTags{{
							EventType: "Bench",
							Data:      `{"k":"v"}`,
							Metadata:  `{}`,
						}}, benchBoundary, nil)
						if err != nil {
							b.Errorf("save failed: %v", err)
							return
						}
					}
				}()
			}
			close(startCh)
			wg.Wait()
			elapsed := time.Since(start)

			b.ReportMetric(float64(b.N)/elapsed.Seconds(), "events/sec")
		})
	}
}

// BenchmarkSqlite_Burst5000 fires 5000 goroutines simultaneously, each issuing exactly
// one Save. Measures the queue-up + drain pattern at the boundary's write pool — the
// realistic worst-case shape for v1 (sequential through write pool size 1).
//
// Reports total wall time and events/sec across the burst. b.N controls how many bursts
// (`-benchtime=Nx` to run a fixed number).
func BenchmarkSqlite_Burst10000(b *testing.B) {
	const burst = 10000

	for _, synchronous := range []string{"FULL", "NORMAL"} {
		b.Run("sync="+synchronous, func(b *testing.B) {
			var totalOK int64
			var totalElapsed time.Duration

			for i := 0; i < b.N; i++ {
				b.StopTimer()

				// Fresh DB per burst — avoids cross-iteration contamination on b.N>1.
				saver, _, _, teardown := setupBenchmarkPoolsWithSynchronous(b, synchronous)

				// Pre-build events so allocation isn't in the hot path.
				events := make([]orisun.EventWithMapTags, burst)
				for j := 0; j < burst; j++ {
					events[j] = orisun.EventWithMapTags{
						EventType: "BurstEvent",
						Data:      `{"k":"v"}`,
						Metadata:  `{}`,
					}
				}

				ctx := context.Background()
				var wg sync.WaitGroup
				var ok, fail int64
				startCh := make(chan struct{})
				wg.Add(burst)
				for j := 0; j < burst; j++ {
					ev := events[j]
					go func() {
						defer wg.Done()
						<-startCh
						if _, _, err := saver.Save(ctx, []orisun.EventWithMapTags{ev}, benchBoundary, nil); err != nil {
							atomic.AddInt64(&fail, 1)
							return
						}
						atomic.AddInt64(&ok, 1)
					}()
				}

				b.StartTimer()
				startTime := time.Now()
				close(startCh)
				wg.Wait()
				elapsed := time.Since(startTime)
				b.StopTimer()

				if fail > 0 {
					b.Errorf("burst had %d failures", fail)
				}
				totalOK += ok
				totalElapsed += elapsed

				teardown()
			}

			b.ReportMetric(float64(totalOK)/totalElapsed.Seconds(), "events/sec")
			b.ReportMetric(float64(totalElapsed.Milliseconds())/float64(b.N), "ms/burst")
		})
	}
}

// BenchmarkSqlite_GetEvents measures point-in-time read throughput with
// criteria filter, including materialization at the API boundary.
func BenchmarkSqlite_GetEvents(b *testing.B) {
	saver, getter, _, teardown := setupBenchmarkPools(b)
	defer teardown()

	ctx := context.Background()
	streamIds, _ := prepopulateStreams(b, ctx, saver, 100, 20)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		streamID := streamIds[i%len(streamIds)]
		batch, err := getter.GetBatch(ctx, &orisun.GetEventsRequest{
			Boundary:  benchBoundary,
			Direction: orisun.Direction_ASC,
			Count:     50,
			Query: &orisun.Query{
				Criteria: []*orisun.Criterion{{
					Tags: []*orisun.Tag{{Key: "stream_id", Value: streamID}},
				}},
			},
		})
		require.NoError(b, err)
		_ = batch.Response()
	}
	b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "gets/sec")
}

// BenchmarkSqlite_GetEventsPacked measures the backend-to-internal-consumer
// path without API materialization.
func BenchmarkSqlite_GetEventsPacked(b *testing.B) {
	saver, getter, _, teardown := setupBenchmarkPools(b)
	defer teardown()

	ctx := context.Background()
	streamIds, _ := prepopulateStreams(b, ctx, saver, 100, 20)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		streamID := streamIds[i%len(streamIds)]
		_, err := getter.GetBatch(ctx, &orisun.GetEventsRequest{
			Boundary:  benchBoundary,
			Direction: orisun.Direction_ASC,
			Count:     50,
			Query: &orisun.Query{
				Criteria: []*orisun.Criterion{{
					Tags: []*orisun.Tag{{Key: "stream_id", Value: streamID}},
				}},
			},
		})
		require.NoError(b, err)
	}
	b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "gets/sec")
}

func (benchFakeJetStream) Conn() *natsgo.Conn { return nil }
