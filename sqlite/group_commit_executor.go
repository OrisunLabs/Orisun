package sqlite

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"time"

	"github.com/OrisunLabs/Orisun/internal/statuscode"
	eventstore "github.com/OrisunLabs/Orisun/orisun"
	"github.com/OrisunLabs/Orisun/rules"
	"zombiezen.com/go/sqlite"
	"zombiezen.com/go/sqlite/sqlitex"
)

// executeBatch owns the connection and committed outcomes, never caller delivery.
func (s *SqliteSaveEvents) executeBatch(ctx context.Context, boundary string, live []preparedSQLiteSave) ([]sqliteSaveResult, error) {
	pool, ok := s.registry.eventPool(boundary)
	if !ok {
		return nil, statuscode.Errorf(statuscode.InvalidArgument, "unknown boundary: %s", boundary)
	}
	if len(live) == 0 {
		return nil, nil
	}
	if len(live) == 1 {
		s.gcSingleFlushes.Add(1)
	} else {
		s.gcMultiFlushes.Add(1)
	}
	conn, err := pool.Write.Take(ctx)
	if err != nil {
		return nil, fmt.Errorf("take write conn: %w", err)
	}
	defer pool.Write.Put(conn)
	if s.gcTestFlushHook != nil {
		s.gcTestFlushHook(len(live))
	}
	start := time.Now()
	outcomes, active, err := s.executeTransaction(conn, pool.activeRules, live)
	if err != nil {
		return nil, err
	}
	// Published only after commit: a failed flush leaves the rules of the log.
	pool.activeRules = active
	accepted := 0
	for _, outcome := range outcomes {
		if outcome.err == nil {
			accepted++
		}
	}
	// executeTransaction returns only after its deferred commit succeeds.
	if accepted > 0 && s.notifier != nil {
		s.notifier.Notify(boundary)
	}
	if s.logger.IsDebugEnabled() {
		s.logger.Debugf("sqlite group commit: boundary=%s requests=%d accepted=%d rejected=%d duration=%s", boundary, len(live), accepted, len(live)-accepted, time.Since(start))
	}
	return outcomes, nil
}

// executeTransaction keeps all CCC reads and mutations under BEGIN IMMEDIATE.
// Savepoints isolate request failures. A transaction failure invalidates every
// provisional outcome; no caller is completed before the deferred commit. The
// returned rules are those in force after the flush, loaded first if active is nil.
func (s *SqliteSaveEvents) executeTransaction(
	conn *sqlite.Conn,
	active *rules.Set,
	live []preparedSQLiteSave,
) (outcomes []sqliteSaveResult, next *rules.Set, flushErr error) {
	endFn, beginErr := sqlitex.ImmediateTransaction(conn)
	if beginErr != nil {
		return nil, nil, beginErr
	}
	defer endFn(&flushErr)

	// The stored positions are the sequence: no counter row to rewrite on every
	// commit. Rolled-back requests leave no rows and so allocate nothing.
	nextID, err := nextGlobalID(conn)
	if err != nil {
		return nil, nil, err
	}
	if active == nil {
		if active, err = loadActiveRules(conn); err != nil {
			return nil, nil, err
		}
	}
	outcomes = make([]sqliteSaveResult, len(live))
	for i := range live {
		req := &live[i]
		if ctxErr := req.ctx.Err(); ctxErr != nil {
			outcomes[i].err = statuscode.FromContextError(ctxErr)
			continue
		}
		original, err := originalSave(conn, req, active)
		if err != nil {
			outcomes[i].err = err
			continue
		}
		if original != nil {
			// The caller learns where the save already is. Nothing is stored.
			last := original.CommitPosition
			outcomes[i] = sqliteSaveResult{transactionID: strconv.FormatInt(last, 10), globalID: last}
			continue
		}
		txID, gid, changes, err := s.saveSavepointed(conn, req, nextID, active)
		if err != nil {
			outcomes[i].err = err
			continue
		}
		nextID = gid + 1
		// A rule applies to saves after the one that defines it.
		if len(changes) > 0 {
			active = active.With(changes...)
		}
		outcomes[i] = sqliteSaveResult{transactionID: txID, globalID: gid}
	}
	return outcomes, active, nil
}

// nextGlobalIDSQL continues after the highest position ever recorded. Each write
// row keeps its save's last position, so removing event rows alone cannot make a
// position that readers already passed available again. Both lookups seek the
// last rowid.
const nextGlobalIDSQL = `SELECT MAX(
 COALESCE((SELECT MAX(global_id) FROM orisun_es_event), 0),
 COALESCE((SELECT MAX(write_id) FROM orisun_es_write), 0)) + 1`

func nextGlobalID(conn *sqlite.Conn) (int64, error) {
	var nextID int64
	err := sqlitex.Execute(conn, nextGlobalIDSQL, &sqlitex.ExecOptions{
		ResultFunc: func(stmt *sqlite.Stmt) error { nextID = stmt.ColumnInt64(0); return nil },
	})
	return nextID, err
}

// originalSave finds the save that this one repeats, or nil. A save that cannot
// be prepared repeats nothing, and is refused later in the usual order.
func originalSave(conn *sqlite.Conn, req *preparedSQLiteSave, active *rules.Set) (*eventstore.Position, error) {
	if !slices.ContainsFunc(req.inserts, func(event preparedEventRow) bool { return active.HasIdentity(event.eventType) }) {
		return nil, nil
	}
	requests, err := requestsOf(req.inserts)
	if err != nil {
		return nil, nil
	}
	return active.Original(requests, findForRules(conn), savedEvents(conn))
}

// saveSavepointed checks CCC under the flush's IMMEDIATE transaction, which
// retains the single-writer lock across both checks and writes. Read-only
// rejections need no savepoint; every insertion remains protected by one.
func (s *SqliteSaveEvents) saveSavepointed(
	conn *sqlite.Conn,
	req *preparedSQLiteSave,
	firstID int64,
	active *rules.Set,
) (transactionID string, globalID int64, changes []rules.Change, err error) {
	for _, check := range req.preparedChecks {
		if check.err != nil {
			return "", 0, nil, statuscode.Errorf(statuscode.InvalidArgument, "invalid consistency criteria: %v", check.err)
		}
		latestTx, latestGid, checkErr := latestPreparedCriteriaPosition(conn, check.queries)
		if checkErr != nil {
			return "", 0, nil, checkErr
		}
		if latestTx != check.position.CommitPosition || latestGid != check.position.PreparePosition {
			return "", 0, nil, statuscode.Errorf(statuscode.AlreadyExists,
				"OptimisticConcurrencyException:StreamVersionConflict: Expected (%d, %d), Actual (%d, %d)",
				check.position.CommitPosition, check.position.PreparePosition, latestTx, latestGid)
		}
	}

	releaseFn := sqlitex.Save(conn)
	defer releaseFn(&err)
	return s.saveEventsOnConn(conn, req.inserts, req.consistencyJSON, firstID, active)
}
