package postgres

import (
	"context"
	"database/sql"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/OrisunLabs/Orisun/config"
	"github.com/OrisunLabs/Orisun/internal/storagecontract"
	"github.com/OrisunLabs/Orisun/logging"
	"github.com/OrisunLabs/Orisun/orisun"
	"github.com/OrisunLabs/Orisun/rules"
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

// delayedAddress forwards connections to a database, adding delay to each
// direction as a network would: without limiting how much is in flight.
func delayedAddress(b *testing.B, target string, delay time.Duration) (host, port string) {
	b.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(b, err)
	b.Cleanup(func() { _ = listener.Close() })
	type chunk struct {
		due  time.Time
		data []byte
	}
	forward := func(from, to net.Conn) {
		chunks := make(chan chunk, 1024)
		go func() {
			defer to.Close()
			for c := range chunks {
				time.Sleep(time.Until(c.due))
				if _, err := to.Write(c.data); err != nil {
					break
				}
			}
			for range chunks {
			}
		}()
		defer close(chunks)
		for {
			data := make([]byte, 32<<10)
			n, err := from.Read(data)
			if n > 0 {
				chunks <- chunk{time.Now().Add(delay), data[:n]}
			}
			if err != nil {
				if err != io.EOF {
					_ = from.Close()
				}
				return
			}
		}
	}
	go func() {
		for {
			client, err := listener.Accept()
			if err != nil {
				return
			}
			server, err := net.Dial("tcp", target)
			if err != nil {
				_ = client.Close()
				continue
			}
			go forward(client, server)
			go forward(server, client)
		}
	}()
	host, port, err = net.SplitHostPort(listener.Addr().String())
	require.NoError(b, err)
	return host, port
}

// BenchmarkPostgres_ConcurrentSaves runs 256 callers, spread over nodes, that
// each wait for one save before sending the next.
func BenchmarkPostgres_ConcurrentSaves(b *testing.B) {
	const callers = 256
	for _, roundTrip := range []time.Duration{0, time.Millisecond} {
		for _, nodes := range []int{1, 2} {
			for _, ruled := range []bool{false, true} {
				b.Run(fmt.Sprintf("network=%s/nodes=%d/ledger=%v", roundTrip, nodes, ruled), func(b *testing.B) {
					t := &testing.T{}
					container, err := setupTestContainer(t)
					require.NoError(b, err)
					defer func() { _ = container.container.Terminate(context.Background()) }()
					db, err := setupTestDatabase(t, container)
					require.NoError(b, err)
					defer db.Close()
					logger, err := logging.ZapLogger("error")
					require.NoError(b, err)
					host, port := delayedAddress(b, net.JoinHostPort(container.host, container.port), roundTrip/2)
					var savers []*PostgresSaveEvents
					for range nodes {
						nodeDB, err := sql.Open("pgx", fmt.Sprintf("host=%s port=%s user=test password=test dbname=testdb sslmode=disable", host, port))
						require.NoError(b, err)
						defer nodeDB.Close()
						saver := NewPostgresSaveEvents(b.Context(), nodeDB, logger, map[string]config.BoundaryToPostgresSchemaMapping{"test_boundary": {Boundary: "test_boundary", Schema: "public"}})
						defer saver.close()
						savers = append(savers, saver)
					}
					_, err = db.Exec(`CREATE INDEX account ON public.test_boundary_orisun_es_event ((data ->> 'account'), event_type, global_id DESC);
						CREATE INDEX journal ON public.test_boundary_orisun_es_event ((data ->> 'journal'), event_type, global_id DESC)`)
					require.NoError(b, err)
					if ruled {
						var first orisun.PreparedEventBatch
						for _, rule := range storagecontract.LedgerRules {
							first = append(first, ruleTestEvent(rules.DefinedEventType, rule))
						}
						_, _, err := savers[0].SavePrepared(b.Context(), first, "test_boundary", nil)
						require.NoError(b, err)
					}
					// Each caller moves money between two accounts of its own, so that
					// it always knows their balances.
					first, bank := orisun.PreparedEventBatch{storagecontract.OpenAccount("bank")}, storagecontract.Bank{}
					books := make([]storagecontract.Bank, callers)
					for caller := range callers {
						from, to := fmt.Sprint(caller), fmt.Sprint(caller, "-other")
						var events orisun.PreparedEventBatch
						events, bank = bank.Move(fmt.Sprint("start-", caller), "bank", from, 1<<40)
						first = append(append(first, storagecontract.OpenAccount(from), storagecontract.OpenAccount(to)), events...)
						books[caller] = storagecontract.Bank{from: 1 << 40, to: 0}
					}
					_, _, err = savers[0].SavePrepared(b.Context(), first, "test_boundary", nil)
					require.NoError(b, err)
					var next atomic.Int64
					run := func(until int64) {
						var wg sync.WaitGroup
						for caller := range callers {
							wg.Go(func() {
								for i := next.Add(1); i <= until; i = next.Add(1) {
									var events orisun.PreparedEventBatch
									events, books[caller] = books[caller].Move(fmt.Sprint(i), fmt.Sprint(caller), fmt.Sprint(caller, "-other"), 1)
									if _, _, err := savers[caller%nodes].SavePrepared(context.Background(), events, "test_boundary", nil); err != nil {
										b.Error(err)
										return
									}
								}
							})
						}
						wg.Wait()
						next.Store(until)
					}
					run(5000)
					_, err = db.Exec(`ANALYZE public.test_boundary_orisun_es_event`)
					require.NoError(b, err)
					b.ResetTimer()
					run(5000 + int64(b.N))
					b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "saves/s")
				})
			}
		}
	}
}
