package sqlite

import (
	"context"
	"strconv"
	"sync"
	"testing"
	"time"

	"zombiezen.com/go/sqlite"
	"zombiezen.com/go/sqlite/sqlitex"

	config "github.com/OrisunLabs/Orisun/config"
	"github.com/OrisunLabs/Orisun/internal/statuscode"
	"github.com/OrisunLabs/Orisun/logging"
	eventstore "github.com/OrisunLabs/Orisun/orisun"
)

const gcBoundary = "test"

func newGCTestSaver(t *testing.T) (*SqliteSaveEvents, *BoundaryPools, func()) {
	t.Helper()
	dir := t.TempDir()
	bp, err := OpenBoundaryPools(context.Background(), dir, gcBoundary)
	if err != nil {
		t.Fatalf("open pools: %v", err)
	}
	logger, _ := logging.ZapLogger("error")
	saver := NewSqliteSaveEvents(map[string]*BoundaryPools{gcBoundary: bp}, logger)
	return saver, bp, func() {
		saver.close()
		_ = bp.Close()
	}
}

func waitUntil(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(time.Millisecond)
	}
}

// holdWriteConn checks out the boundary's single write connection so the
// worker stalls in its next flush, letting tests queue requests behind it.
func holdWriteConn(t *testing.T, bp *BoundaryPools) func() {
	t.Helper()
	conn, err := bp.Write.Take(context.Background())
	if err != nil {
		t.Fatalf("hold write conn: %v", err)
	}
	return func() { bp.Write.Put(conn) }
}

func readSeqNextID(t *testing.T, bp *BoundaryPools) int64 {
	t.Helper()
	conn, err := bp.Read.Take(context.Background())
	if err != nil {
		t.Fatalf("take read conn: %v", err)
	}
	defer bp.Read.Put(conn)
	var next int64
	next, err = nextGlobalID(conn)
	if err != nil {
		t.Fatalf("read next global id: %v", err)
	}
	return next
}

func countEventsMatching(t *testing.T, bp *BoundaryPools, criteria map[string]any) int {
	t.Helper()
	where, err := buildCriteriaSQL([]map[string]any{criteria})
	if err != nil {
		t.Fatalf("build criteria SQL: %v", err)
	}
	conn, err := bp.Read.Take(context.Background())
	if err != nil {
		t.Fatalf("take read conn: %v", err)
	}
	defer bp.Read.Put(conn)

	var count int
	if err := sqlitex.ExecuteTransient(conn,
		"SELECT COUNT(*) FROM orisun_es_event WHERE "+where,
		&sqlitex.ExecOptions{
			ResultFunc: func(stmt *sqlite.Stmt) error {
				count = int(stmt.ColumnInt64(0))
				return nil
			},
		}); err != nil {
		t.Fatalf("count events: %v", err)
	}
	return count
}

type saveOutcome struct {
	tx  string
	gid int64
	err error
}

// blockWorkerThenQueue occupies the worker with one blocking save, runs
// enqueue() to queue requests behind it, then releases the connection. It
// guarantees the queued requests are drained into a single batch (up to the
// saver's limits) once the blocker's flush completes.
func blockWorkerThenQueue(t *testing.T, saver *SqliteSaveEvents, bp *BoundaryPools, queued int, enqueue func()) {
	t.Helper()
	release := holdWriteConn(t, bp)
	singlesBeforeBlocker := saver.gcSingleFlushes.Load()

	blockerDone := make(chan error, 1)
	go func() {
		_, _, err := saver.Save(context.Background(), []eventstore.EventWithMapTags{
			mustEvent(t, "Blocker", map[string]any{"role": "blocker"}, map[string]any{}),
		}, gcBoundary, nil)
		blockerDone <- err
	}()
	// The blocker is inside its (stalled) flush once the single-flush counter ticks.
	waitUntil(t, "worker to pick up blocker", func() bool {
		return saver.gcSingleFlushes.Load() > singlesBeforeBlocker
	})

	enqueue()
	waitUntil(t, "requests to queue behind blocker", func() bool {
		return saver.gc.Pending(gcBoundary) >= queued
	})

	release()
	if err := <-blockerDone; err != nil {
		t.Fatalf("blocker save: %v", err)
	}
}

func TestGroupCommit_ConfigPlumbing(t *testing.T) {
	dir := t.TempDir()
	bp, err := OpenBoundaryPools(context.Background(), dir, gcBoundary)
	if err != nil {
		t.Fatalf("open pools: %v", err)
	}
	defer bp.Close()
	pools := map[string]*BoundaryPools{gcBoundary: bp}
	logger, _ := logging.ZapLogger("error")

	custom, err := NewSqliteSaveEventsWithConfig(pools, logger, config.SqliteGroupCommitConfig{
		MaxBatchRequests: 7,
		MaxBatchEvents:   11,
		MaxDelay:         3 * time.Millisecond,
		MaxPending:       13,
		FlushTimeout:     17 * time.Second,
	})
	if err != nil {
		t.Fatalf("custom config: %v", err)
	}
	defer custom.close()
	if custom.gc.Config().MaxBatchRequests != 7 || custom.gc.Config().MaxBatchEvents != 11 ||
		custom.gc.Config().MaxDelay != 3*time.Millisecond || custom.gc.Config().FlushTimeout != 17*time.Second {
		t.Fatalf("custom values not applied: %+v", custom)
	}
	if custom.gc.Config().MaxPending != 13 {
		t.Fatalf("expected queue cap 13, got %d", custom.gc.Config().MaxPending)
	}

	// Zero values fall back to package defaults.
	defaulted, err := NewSqliteSaveEventsWithConfig(pools, logger, config.SqliteGroupCommitConfig{})
	if err != nil {
		t.Fatalf("default config: %v", err)
	}
	defer defaulted.close()
	if defaulted.gc.Config().MaxBatchRequests != sqliteGroupCommitMaxBatchRequests ||
		defaulted.gc.Config().MaxBatchEvents != sqliteGroupCommitMaxBatchEvents ||
		defaulted.gc.Config().MaxDelay != sqliteGroupCommitMaxDelay ||
		defaulted.gc.Config().FlushTimeout != sqliteGroupCommitFlushTimeout ||
		defaulted.gc.Config().MaxPending != sqliteGroupCommitMaxPending {
		t.Fatalf("defaults not applied: %+v", defaulted)
	}

	// Negatives rejected.
	if _, err := NewSqliteSaveEventsWithConfig(pools, logger, config.SqliteGroupCommitConfig{
		MaxBatchRequests: -1,
	}); err == nil {
		t.Fatal("expected error for negative maxBatchRequests")
	}
	if _, err := NewSqliteSaveEventsWithConfig(pools, logger, config.SqliteGroupCommitConfig{
		MaxDelay: -time.Millisecond,
	}); err == nil {
		t.Fatal("expected error for negative maxDelay")
	}
}

func TestGroupCommit_CoalescesConcurrentSavesIntoOneFlush(t *testing.T) {
	saver, bp, cleanup := newGCTestSaver(t)
	defer cleanup()

	const n = 5
	outcomes := make([]saveOutcome, n)
	var wg sync.WaitGroup

	blockWorkerThenQueue(t, saver, bp, n, func() {
		for i := 0; i < n; i++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				tx, gid, err := saver.Save(context.Background(), []eventstore.EventWithMapTags{
					mustEvent(t, "Coalesced", map[string]any{"idx": strconv.Itoa(i)}, map[string]any{}),
				}, gcBoundary, nil)
				outcomes[i] = saveOutcome{tx, gid, err}
			}(i)
		}
	})
	wg.Wait()

	if got := saver.gcMultiFlushes.Load(); got != 1 {
		t.Fatalf("expected exactly 1 multi-request flush, got %d", got)
	}
	seenGids := make(map[int64]bool, n)
	for i, o := range outcomes {
		if o.err != nil {
			t.Fatalf("save %d: %v", i, o.err)
		}
		if o.tx != strconv.FormatInt(o.gid, 10) {
			t.Errorf("save %d: single-event request should have tx == gid, got tx=%s gid=%d", i, o.tx, o.gid)
		}
		if seenGids[o.gid] {
			t.Errorf("duplicate global id %d", o.gid)
		}
		seenGids[o.gid] = true
	}
	// Blocker took gid 1; the batch owns 2..n+1, gap-free.
	for gid := int64(2); gid <= int64(n+1); gid++ {
		if !seenGids[gid] {
			t.Errorf("missing global id %d in batch results", gid)
		}
	}
	if next := readSeqNextID(t, bp); next != int64(n+2) {
		t.Errorf("expected seq next_id %d, got %d", n+2, next)
	}
}

func TestGroupCommit_ResultsRouteToTheRightCallers(t *testing.T) {
	saver, bp, cleanup := newGCTestSaver(t)
	defer cleanup()
	logger, _ := logging.ZapLogger("error")
	getter := NewSqliteGetEvents(map[string]*BoundaryPools{gcBoundary: bp}, logger)

	const n = 8
	outcomes := make([]saveOutcome, n)
	var wg sync.WaitGroup
	blockWorkerThenQueue(t, saver, bp, n, func() {
		for i := 0; i < n; i++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				tx, gid, err := saver.Save(context.Background(), []eventstore.EventWithMapTags{
					mustEvent(t, "Routed", map[string]any{"router_key": strconv.Itoa(i)}, map[string]any{}),
				}, gcBoundary, nil)
				outcomes[i] = saveOutcome{tx, gid, err}
			}(i)
		}
	})
	wg.Wait()

	// Each caller's returned position must be the position of its own event.
	for i, o := range outcomes {
		if o.err != nil {
			t.Fatalf("save %d: %v", i, o.err)
		}
		resp, err := getter.GetBatch(context.Background(), &eventstore.GetEventsRequest{
			Boundary:  gcBoundary,
			Direction: eventstore.Direction_ASC,
			Count:     10,
			Query: &eventstore.Query{Criteria: []*eventstore.Criterion{
				{Tags: []*eventstore.Tag{{Key: "router_key", Value: strconv.Itoa(i)}}},
			}},
		})
		if err != nil {
			t.Fatalf("get %d: %v", i, err)
		}
		if len(resp) != 1 {
			t.Fatalf("save %d: expected 1 event, got %d", i, len(resp))
		}
		if resp[0].PreparePosition != o.gid {
			t.Errorf("save %d: returned gid %d but stored event has gid %d",
				i, o.gid, resp[0].PreparePosition)
		}
	}
}

func TestGroupCommit_InBatchConflictEarlierWinsLaterAlreadyExists(t *testing.T) {
	saver, bp, cleanup := newGCTestSaver(t)
	defer cleanup()

	criteria := &eventstore.Query{Criteria: []*eventstore.Criterion{
		{Tags: []*eventstore.Tag{{Key: "agg", Value: "conflict-1"}}},
	}}

	var errB, errC error
	var wg sync.WaitGroup
	blockWorkerThenQueue(t, saver, bp, 2, func() {
		wg.Add(2)
		go func() {
			defer wg.Done()
			_, _, errB = saver.Save(context.Background(), []eventstore.EventWithMapTags{
				mustEvent(t, "B", map[string]any{"agg": "conflict-1"}, map[string]any{}),
			}, gcBoundary, []*eventstore.ConsistencyObservation{{Query: criteria, Position: &eventstore.Position{CommitPosition: -1, PreparePosition: -1}}},
			) // expects not-exists
		}()
		go func() {
			defer wg.Done()
			_, _, errC = saver.Save(context.Background(), []eventstore.EventWithMapTags{
				mustEvent(t, "C", map[string]any{"agg": "conflict-1"}, map[string]any{}),
			}, gcBoundary, []*eventstore.ConsistencyObservation{{Query: criteria, Position: &eventstore.Position{CommitPosition: -1, PreparePosition: -1}}},
			) // expects not-exists
		}()
	})
	wg.Wait()

	if saver.gcMultiFlushes.Load() != 1 {
		t.Fatalf("expected the conflicting saves to share one flush, got %d", saver.gcMultiFlushes.Load())
	}
	succeeded, rejected := 0, 0
	for _, err := range []error{errB, errC} {
		switch statuscode.CodeOf(err) {
		case statuscode.OK:
			succeeded++
		case statuscode.AlreadyExists:
			rejected++
		default:
			t.Fatalf("unexpected error: %v", err)
		}
	}
	if succeeded != 1 || rejected != 1 {
		t.Fatalf("expected exactly one success and one ALREADY_EXISTS, got %d/%d (errB=%v errC=%v)",
			succeeded, rejected, errB, errC)
	}
	// Rejected savepoint rolled back its seq update: blocker + winner = 2 events.
	if next := readSeqNextID(t, bp); next != 3 {
		t.Errorf("expected gap-free seq next_id 3, got %d", next)
	}
}

func TestGroupCommit_InBatchSameExpectedPositionOnlyOneWins(t *testing.T) {
	saver, bp, cleanup := newGCTestSaver(t)
	defer cleanup()

	criteria := &eventstore.Query{Criteria: []*eventstore.Criterion{
		{Tags: []*eventstore.Tag{{Key: "agg", Value: "same-expected-in-batch"}}},
	}}
	_, gid, err := saver.Save(context.Background(), []eventstore.EventWithMapTags{
		mustEvent(t, "Seed", map[string]any{"agg": "same-expected-in-batch"}, map[string]any{}),
	}, gcBoundary, []*eventstore.ConsistencyObservation{{Query: criteria, Position: &eventstore.Position{CommitPosition: -1, PreparePosition: -1}}},
	)
	if err != nil {
		t.Fatalf("seed save: %v", err)
	}
	expected := &eventstore.Position{CommitPosition: gid, PreparePosition: gid}

	var errB, errC error
	var wg sync.WaitGroup
	blockWorkerThenQueue(t, saver, bp, 2, func() {
		wg.Add(2)
		go func() {
			defer wg.Done()
			_, _, errB = saver.Save(context.Background(), []eventstore.EventWithMapTags{
				mustEvent(t, "B", map[string]any{"agg": "same-expected-in-batch"}, map[string]any{}),
			}, gcBoundary, []*eventstore.ConsistencyObservation{{Query: criteria, Position: expected}})
		}()
		go func() {
			defer wg.Done()
			_, _, errC = saver.Save(context.Background(), []eventstore.EventWithMapTags{
				mustEvent(t, "C", map[string]any{"agg": "same-expected-in-batch"}, map[string]any{}),
			}, gcBoundary, []*eventstore.ConsistencyObservation{{Query: criteria, Position: expected}})
		}()
	})
	wg.Wait()

	succeeded, rejected := 0, 0
	for _, err := range []error{errB, errC} {
		switch statuscode.CodeOf(err) {
		case statuscode.OK:
			succeeded++
		case statuscode.AlreadyExists:
			rejected++
		default:
			t.Fatalf("unexpected error: %v", err)
		}
	}
	if succeeded != 1 || rejected != 1 {
		t.Fatalf("expected exactly one success and one ALREADY_EXISTS, got %d/%d (errB=%v errC=%v)",
			succeeded, rejected, errB, errC)
	}
	if count := countEventsMatching(t, bp, map[string]any{"agg": "same-expected-in-batch"}); count != 2 {
		t.Fatalf("expected seed plus one winning update, got %d matching events", count)
	}
	// Seed + blocker + winner. The losing savepoint must not consume an ID.
	if next := readSeqNextID(t, bp); next != 4 {
		t.Errorf("expected gap-free seq next_id 4, got %d", next)
	}
}

func TestGroupCommit_CancelledWhileQueuedIsDroppedWithoutAllocatingIDs(t *testing.T) {
	saver, bp, cleanup := newGCTestSaver(t)
	defer cleanup()

	ctxB, cancelB := context.WithCancel(context.Background())
	var errB, errC error
	bDone := make(chan struct{})
	var wg sync.WaitGroup

	blockWorkerThenQueue(t, saver, bp, 2, func() {
		go func() {
			_, _, errB = saver.Save(ctxB, []eventstore.EventWithMapTags{
				mustEvent(t, "B", map[string]any{"who": "b"}, map[string]any{}),
			}, gcBoundary, nil)
			close(bDone)
		}()
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, _, errC = saver.Save(context.Background(), []eventstore.EventWithMapTags{
				mustEvent(t, "C", map[string]any{"who": "c"}, map[string]any{}),
			}, gcBoundary, nil)
		}()
		// Cancel B only after both requests are queued behind the blocker.
		waitUntil(t, "both requests queued", func() bool { return saver.gc.Pending(gcBoundary) == 2 })
		cancelB()
		<-bDone
	})
	wg.Wait()

	if statuscode.CodeOf(errB) != statuscode.Canceled {
		t.Fatalf("expected Canceled for the cancelled save, got %v", errB)
	}
	if errC != nil {
		t.Fatalf("unrelated save should succeed, got %v", errC)
	}
	// Blocker + C committed; the cancelled B never allocated an ID.
	if next := readSeqNextID(t, bp); next != 3 {
		t.Errorf("expected seq next_id 3, got %d", next)
	}
}

func TestGroupCommit_BatchLimitsAreRespected(t *testing.T) {
	saver, bp, cleanup := newGCTestSaver(t)
	defer cleanup()
	configureGCTest(saver, func(cfg *config.SqliteGroupCommitConfig) { cfg.MaxBatchRequests = 2 })

	const n = 3
	errs := make([]error, n)
	var wg sync.WaitGroup
	blockWorkerThenQueue(t, saver, bp, n, func() {
		for i := 0; i < n; i++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				_, _, errs[i] = saver.Save(context.Background(), []eventstore.EventWithMapTags{
					mustEvent(t, "Limited", map[string]any{"idx": strconv.Itoa(i)}, map[string]any{}),
				}, gcBoundary, nil)
			}(i)
		}
	})
	wg.Wait()

	for i, err := range errs {
		if err != nil {
			t.Fatalf("save %d: %v", i, err)
		}
	}
	// 3 queued requests with a 2-request cap: one batch of 2, then a leftover
	// single-request flush (blocker was a single flush too).
	if multi := saver.gcMultiFlushes.Load(); multi != 1 {
		t.Errorf("expected 1 multi-request flush, got %d", multi)
	}
	if single := saver.gcSingleFlushes.Load(); single != 2 {
		t.Errorf("expected 2 single-request flushes (blocker + leftover), got %d", single)
	}
}

func TestGroupCommit_EventBatchLimitCarriesOverflowToNextFlush(t *testing.T) {
	saver, bp, cleanup := newGCTestSaver(t)
	defer cleanup()
	configureGCTest(saver, func(cfg *config.SqliteGroupCommitConfig) { cfg.MaxBatchRequests = 10 })
	configureGCTest(saver, func(cfg *config.SqliteGroupCommitConfig) { cfg.MaxBatchEvents = 2 })

	const n = 3
	errs := make([]error, n)
	var wg sync.WaitGroup
	blockWorkerThenQueue(t, saver, bp, n, func() {
		for i := 0; i < n; i++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				_, _, errs[i] = saver.Save(context.Background(), []eventstore.EventWithMapTags{
					mustEvent(t, "EventLimited", map[string]any{"idx": strconv.Itoa(i)}, map[string]any{}),
				}, gcBoundary, nil)
			}(i)
		}
	})
	wg.Wait()

	for i, err := range errs {
		if err != nil {
			t.Fatalf("save %d: %v", i, err)
		}
	}
	if multi := saver.gcMultiFlushes.Load(); multi != 1 {
		t.Errorf("expected 1 two-event multi-request flush, got %d", multi)
	}
	if single := saver.gcSingleFlushes.Load(); single != 2 {
		t.Errorf("expected 2 single-request flushes (blocker + overflow), got %d", single)
	}
}

func TestGroupCommit_PanicDuringFlushReturnsInternalAndWorkerSurvives(t *testing.T) {
	saver, bp, cleanup := newGCTestSaver(t)
	defer cleanup()
	// Panic only in multi-request flushes so the blocker's single flush survives.
	saver.gcTestFlushHook = func(batchSize int) {
		if batchSize > 1 {
			panic("boom")
		}
	}

	var errB, errC error
	var wg sync.WaitGroup
	blockWorkerThenQueue(t, saver, bp, 2, func() {
		wg.Add(2)
		go func() {
			defer wg.Done()
			_, _, errB = saver.Save(context.Background(), []eventstore.EventWithMapTags{
				mustEvent(t, "B", map[string]any{"who": "b"}, map[string]any{}),
			}, gcBoundary, nil)
		}()
		go func() {
			defer wg.Done()
			_, _, errC = saver.Save(context.Background(), []eventstore.EventWithMapTags{
				mustEvent(t, "C", map[string]any{"who": "c"}, map[string]any{}),
			}, gcBoundary, nil)
		}()
	})
	wg.Wait()

	for _, err := range []error{errB, errC} {
		if statuscode.CodeOf(err) != statuscode.Internal {
			t.Fatalf("expected Internal for panicked flush, got %v", err)
		}
	}

	// Worker must keep serving: a follow-up save (no hook) works.
	saver.gcTestFlushHook = nil
	if _, _, err := saver.Save(context.Background(), []eventstore.EventWithMapTags{
		mustEvent(t, "After", map[string]any{"who": "after"}, map[string]any{}),
	}, gcBoundary, nil); err != nil {
		t.Fatalf("save after panic: %v", err)
	}
	// Only blocker + follow-up persisted; the panicked batch allocated nothing.
	if next := readSeqNextID(t, bp); next != 3 {
		t.Errorf("expected seq next_id 3, got %d", next)
	}
}

func TestGroupCommit_NotifierFiresAfterBatchedCommit(t *testing.T) {
	saver, bp, cleanup := newGCTestSaver(t)
	defer cleanup()
	// Hour-long tick interval: Wait below only returns via an actual Notify.
	notifier := eventstore.NewCommitNotifier(0)
	saver.notifier = notifier
	signal := notifier.Signal(gcBoundary)
	defer signal.Stop()

	var wg sync.WaitGroup
	blockWorkerThenQueue(t, saver, bp, 2, func() {
		for i := 0; i < 2; i++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				if _, _, err := saver.Save(context.Background(), []eventstore.EventWithMapTags{
					mustEvent(t, "Notify", map[string]any{"idx": strconv.Itoa(i)}, map[string]any{}),
				}, gcBoundary, nil); err != nil {
					t.Errorf("save %d: %v", i, err)
				}
			}(i)
		}
	})
	wg.Wait()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := signal.Wait(ctx); err != nil {
		t.Fatalf("expected notify after batched commit, got %v", err)
	}
}

func TestGroupCommit_ShutdownFailsQueuedRequestsAndRejectsNewOnes(t *testing.T) {
	saver, bp, cleanup := newGCTestSaver(t)
	defer cleanup()

	var errB, errC error
	var wg sync.WaitGroup
	closeDone := make(chan struct{})
	blockWorkerThenQueue(t, saver, bp, 2, func() {
		wg.Add(2)
		go func() {
			defer wg.Done()
			_, _, errB = saver.Save(context.Background(), []eventstore.EventWithMapTags{
				mustEvent(t, "B", map[string]any{"who": "b"}, map[string]any{}),
			}, gcBoundary, nil)
		}()
		go func() {
			defer wg.Done()
			_, _, errC = saver.Save(context.Background(), []eventstore.EventWithMapTags{
				mustEvent(t, "C", map[string]any{"who": "c"}, map[string]any{}),
			}, gcBoundary, nil)
		}()
		waitUntil(t, "both requests queued", func() bool { return saver.gc.Pending(gcBoundary) == 2 })
		go func() {
			saver.close()
			close(closeDone)
		}()
		waitUntil(t, "saver to close", saver.gc.Closed)
	})
	<-closeDone
	wg.Wait()

	// The blocker's in-progress flush finished; the queued-but-unflushed
	// requests fail with Unavailable.
	for _, err := range []error{errB, errC} {
		if statuscode.CodeOf(err) != statuscode.Unavailable {
			t.Fatalf("expected Unavailable for queued request after close, got %v", err)
		}
	}
	if _, _, err := saver.Save(context.Background(), []eventstore.EventWithMapTags{
		mustEvent(t, "D", map[string]any{"who": "d"}, map[string]any{}),
	}, gcBoundary, nil); statuscode.CodeOf(err) != statuscode.Unavailable {
		t.Fatalf("expected Unavailable for new save after close, got %v", err)
	}
	if next := readSeqNextID(t, bp); next != 2 {
		t.Errorf("only the blocker should have committed, seq next_id = %d", next)
	}
}

func TestGroupCommit_ClosedPoolFailsCleanlyWithoutHangingTheWorker(t *testing.T) {
	saver, bp, _ := newGCTestSaver(t)
	_ = bp.Close()

	for i := 0; i < 2; i++ {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_, _, err := saver.Save(ctx, []eventstore.EventWithMapTags{
			mustEvent(t, "X", map[string]any{"i": strconv.Itoa(i)}, map[string]any{}),
		}, gcBoundary, nil)
		cancel()
		if statuscode.CodeOf(err) != statuscode.Internal {
			t.Fatalf("save %d: expected Internal on closed pool, got %v", i, err)
		}
	}
	saver.close()
}

func TestGroupCommit_SequentialResultsAndPositions(t *testing.T) {
	type saveFn func(ctx context.Context, events []eventstore.EventWithMapTags, boundary string, observations []*eventstore.ConsistencyObservation) (string, int64, error)

	runSequence := func(save saveFn) []saveOutcome {
		criteria := func(agg string) *eventstore.Query {
			return &eventstore.Query{Criteria: []*eventstore.Criterion{
				{Tags: []*eventstore.Tag{{Key: "agg", Value: agg}}},
			}}
		}
		var out []saveOutcome
		// 1: plain save, 2: CCC first write, 3: stale CCC (conflict), 4: multi-event batch.
		tx, gid, err := save(context.Background(), []eventstore.EventWithMapTags{
			mustEvent(t, "Plain", map[string]any{"k": "v"}, map[string]any{}),
		}, gcBoundary, nil)
		out = append(out, saveOutcome{tx, gid, err})
		tx, gid, err = save(context.Background(), []eventstore.EventWithMapTags{
			mustEvent(t, "First", map[string]any{"agg": "a1"}, map[string]any{}),
		}, gcBoundary, []*eventstore.ConsistencyObservation{{Query: criteria("a1"), Position: &eventstore.Position{CommitPosition: -1, PreparePosition: -1}}},
		)
		out = append(out, saveOutcome{tx, gid, err})
		tx, gid, err = save(context.Background(), []eventstore.EventWithMapTags{
			mustEvent(t, "Stale", map[string]any{"agg": "a1"}, map[string]any{}),
		}, gcBoundary, []*eventstore.ConsistencyObservation{{Query: criteria("a1"), Position: &eventstore.Position{CommitPosition: -1, PreparePosition: -1}}},
		)
		out = append(out, saveOutcome{tx, gid, err})
		tx, gid, err = save(context.Background(), []eventstore.EventWithMapTags{
			mustEvent(t, "M1", map[string]any{"m": "1"}, map[string]any{}),
			mustEvent(t, "M2", map[string]any{"m": "2"}, map[string]any{}),
		}, gcBoundary, nil)
		out = append(out, saveOutcome{tx, gid, err})
		return out
	}

	saver, _, cleanup := newGCTestSaver(t)
	defer cleanup()
	outcomes := runSequence(saver.Save)
	for i, expected := range []saveOutcome{{tx: "1", gid: 1}, {tx: "2", gid: 2}, {}, {tx: "4", gid: 4}} {
		if i == 2 {
			if statuscode.CodeOf(outcomes[i].err) != statuscode.AlreadyExists {
				t.Fatalf("stale CCC save: %v", outcomes[i].err)
			}
			continue
		}
		if outcomes[i].err != nil || outcomes[i].tx != expected.tx || outcomes[i].gid != expected.gid {
			t.Errorf("step %d: got %+v, want %+v", i, outcomes[i], expected)
		}
	}

}

func TestGroupCommit_ConcurrentBurstAllCommitGapFree(t *testing.T) {
	saver, bp, cleanup := newGCTestSaver(t)
	defer cleanup()

	const n = 50
	errs := make([]error, n)
	gids := make([]int64, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			_, gid, err := saver.Save(context.Background(), []eventstore.EventWithMapTags{
				mustEvent(t, "Burst", map[string]any{"idx": strconv.Itoa(i)}, map[string]any{}),
			}, gcBoundary, nil)
			errs[i], gids[i] = err, gid
		}(i)
	}
	wg.Wait()

	seen := make(map[int64]bool, n)
	for i := 0; i < n; i++ {
		if errs[i] != nil {
			t.Fatalf("save %d: %v", i, errs[i])
		}
		if seen[gids[i]] {
			t.Fatalf("duplicate gid %d", gids[i])
		}
		seen[gids[i]] = true
	}
	for gid := int64(1); gid <= n; gid++ {
		if !seen[gid] {
			t.Errorf("missing gid %d", gid)
		}
	}
	if next := readSeqNextID(t, bp); next != n+1 {
		t.Errorf("expected seq next_id %d, got %d", n+1, next)
	}
}

func TestGroupCommit_ConcurrentSameExpectedPositionAcrossFlushesOnlyOneWins(t *testing.T) {
	saver, bp, cleanup := newGCTestSaver(t)
	defer cleanup()
	configureGCTest(saver, func(cfg *config.SqliteGroupCommitConfig) { cfg.MaxBatchRequests = 1 })

	criteria := &eventstore.Query{Criteria: []*eventstore.Criterion{
		{Tags: []*eventstore.Tag{{Key: "agg", Value: "same-expected-across-flushes"}}},
	}}
	_, gid, err := saver.Save(context.Background(), []eventstore.EventWithMapTags{
		mustEvent(t, "Seed", map[string]any{"agg": "same-expected-across-flushes"}, map[string]any{}),
	}, gcBoundary, []*eventstore.ConsistencyObservation{{Query: criteria, Position: &eventstore.Position{CommitPosition: -1, PreparePosition: -1}}},
	)
	if err != nil {
		t.Fatalf("seed save: %v", err)
	}
	expected := &eventstore.Position{CommitPosition: gid, PreparePosition: gid}
	_, guardGID, err := saver.Save(context.Background(), []eventstore.EventWithMapTags{
		mustEvent(t, "Guard", map[string]any{"guard": "stable"}, map[string]any{}),
	}, gcBoundary, nil)
	if err != nil {
		t.Fatalf("guard save: %v", err)
	}
	guardPosition := eventstore.Position{CommitPosition: guardGID, PreparePosition: guardGID}
	checks := []eventstore.ConsistencyCheck{
		{
			Criteria: []eventstore.ReadCriterion{{Tags: []eventstore.ReadTag{{Key: "agg", Value: "same-expected-across-flushes"}}}},
			Position: *expected,
		},
		{
			Criteria: []eventstore.ReadCriterion{{Tags: []eventstore.ReadTag{{Key: "guard", Value: "stable"}}}},
			Position: guardPosition,
		},
	}

	const n = 20
	start := make(chan struct{})
	errs := make([]error, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			prepared, prepareErr := eventstore.PrepareEventsForSave([]eventstore.EventWithMapTags{
				mustEvent(t, "Raced", map[string]any{
					"agg":    "same-expected-across-flushes",
					"worker": strconv.Itoa(i),
				}, map[string]any{}),
			})
			if prepareErr != nil {
				errs[i] = prepareErr
				return
			}
			_, _, errs[i] = saver.SavePrepared(context.Background(), prepared, gcBoundary, checks)
		}(i)
	}
	close(start)
	wg.Wait()

	succeeded, rejected := 0, 0
	for i, err := range errs {
		switch statuscode.CodeOf(err) {
		case statuscode.OK:
			succeeded++
		case statuscode.AlreadyExists:
			rejected++
		default:
			t.Fatalf("save %d: unexpected error %v", i, err)
		}
	}
	if succeeded != 1 || rejected != n-1 {
		t.Fatalf("expected exactly one success and %d ALREADY_EXISTS, got %d/%d",
			n-1, succeeded, rejected)
	}
	if count := countEventsMatching(t, bp, map[string]any{"agg": "same-expected-across-flushes"}); count != 2 {
		t.Fatalf("expected seed plus one winning update, got %d matching events", count)
	}
	if next := readSeqNextID(t, bp); next != 4 {
		t.Errorf("expected only seed, guard, and winner to allocate IDs, seq next_id got %d", next)
	}
}
