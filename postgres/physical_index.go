package postgres

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"time"

	"github.com/OrisunLabs/Orisun/indexing"
	"github.com/OrisunLabs/Orisun/logging"
	eventstore "github.com/OrisunLabs/Orisun/orisun"
	"github.com/lib/pq"
)

// physicalIndexes makes boundary tables hold the indexes that their events
// define. Changes run CONCURRENTLY, outside any transaction, so saves and reads
// continue. An interrupted change can leave an invalid index behind, which the
// next attempt removes.
type physicalIndexes struct {
	db       *sql.DB
	registry *BoundaryRegistry
	logger   logging.Logger
}

var _ indexing.Physical = physicalIndexes{}

func (p physicalIndexes) CheckIndex(boundary string, definition indexing.Definition) error {
	_, err := newIndexTarget("", boundary, definition)
	return err
}

// indexLockClass separates this lock from the write lock, which has one 64-bit
// key. Sharing it would make a build block every save for its whole duration.
const indexLockClass = 0x4f524958

// Hold takes a session lock on its own connection, so that it survives the
// separate statements of a concurrent build and ends with the connection. It
// never waits: a session blocked on a lock holds a snapshot, which CREATE INDEX
// CONCURRENTLY in the holding session would wait for in turn.
func (p physicalIndexes) Hold(ctx context.Context, boundary string) (indexing.Held, error) {
	entry, ok := p.registry.lookup(boundary)
	if !ok {
		return nil, fmt.Errorf("unknown boundary: %s", boundary)
	}
	conn, err := p.db.Conn(ctx)
	if err != nil {
		return nil, err
	}
	held := &heldIndexes{conn: conn, schema: entry.mapping.Schema, boundary: boundary, logger: p.logger}
	var locked bool
	if err := conn.QueryRowContext(ctx, "SELECT pg_try_advisory_lock($1, hashtext($2))", indexLockClass, held.lockName()).Scan(&locked); err != nil {
		held.discard()
		return nil, err
	}
	if !locked {
		_ = conn.Close()
		return nil, indexing.ErrHeld
	}
	return held, nil
}

type heldIndexes struct {
	conn             *sql.Conn
	schema, boundary string
	logger           logging.Logger
}

func (h *heldIndexes) lockName() string { return h.schema + "." + h.boundary }

const indexCleanupTimeout = 10 * time.Second

func (h *heldIndexes) Release() {
	ctx, cancel := context.WithTimeout(context.Background(), indexCleanupTimeout)
	defer cancel()
	if _, err := h.conn.ExecContext(ctx, "SELECT pg_advisory_unlock($1, hashtext($2))", indexLockClass, h.lockName()); err != nil {
		h.discard()
		return
	}
	_ = h.conn.Close()
}

// discard closes the connection itself, which releases its session lock,
// instead of returning it to the pool.
func (h *heldIndexes) discard() {
	_ = h.conn.Raw(func(any) error { return driver.ErrBadConn })
	_ = h.conn.Close()
}

func (h *heldIndexes) HasIndex(ctx context.Context, definition indexing.Definition) (bool, error) {
	target, err := newIndexTarget(h.schema, h.boundary, definition)
	if err != nil {
		return false, nil
	}
	stored, err := inspectIndex(ctx, h.conn, target)
	if err != nil || !stored.valid || !stored.ours {
		return false, err
	}
	return h.matches(ctx, stored, definition)
}

func (h *heldIndexes) EnsureIndex(ctx context.Context, definition indexing.Definition, earlier []indexing.Definition) error {
	target, err := newIndexTarget(h.schema, h.boundary, definition)
	if err != nil {
		return fmt.Errorf("%w: %v", indexing.ErrUnbuildable, err)
	}
	stored, err := inspectIndex(ctx, h.conn, target)
	if err != nil {
		return err
	}
	if stored.occupied {
		same, err := false, error(nil)
		if stored.ours {
			if same, err = h.matches(ctx, stored, definition); err != nil {
				return err
			}
			if same && stored.valid {
				return nil
			}
			if !same {
				if same, err = h.matches(ctx, stored, earlier...); err != nil {
					return err
				}
			}
		}
		if !same {
			return fmt.Errorf("%w: the database already has a different relation named %s that Orisun did not create", indexing.ErrUnbuildable, target.name)
		}
		if err := h.drop(ctx, target); err != nil {
			return err
		}
	}
	_, err = h.conn.ExecContext(ctx, "CREATE INDEX CONCURRENTLY "+pq.QuoteIdentifier(target.name)+" ON "+target.table()+
		" USING btree ("+target.expressions+")"+target.predicate)
	if err == nil {
		if stored, err = inspectIndex(ctx, h.conn, target); err == nil && !stored.valid {
			err = errors.New("the created index is not valid")
		}
		return err
	}
	if !refusedByDatabase(err) {
		return err
	}
	// Bad data or a bad expression fails the same way every time. Leave nothing
	// behind: saves would keep maintaining an invalid index.
	if stored, inspectErr := inspectIndex(ctx, h.conn, target); inspectErr != nil {
		return inspectErr
	} else if stored.occupied && stored.ours && !stored.valid {
		if dropErr := h.drop(ctx, target); dropErr != nil {
			return dropErr
		}
	}
	return fmt.Errorf("%w: %v", indexing.ErrUnbuildable, err)
}

func (h *heldIndexes) RemoveIndex(ctx context.Context, index string, definitions []indexing.Definition) error {
	target := indexTarget{schema: h.schema, boundary: h.boundary, name: h.boundary + "_" + index + "_idx"}
	stored, err := inspectIndex(ctx, h.conn, target)
	if err != nil || !stored.ours {
		return err
	}
	same, err := h.matches(ctx, stored, definitions...)
	if err != nil || !same {
		return err
	}
	return h.drop(ctx, target)
}

func (h *heldIndexes) drop(ctx context.Context, target indexTarget) error {
	_, err := h.conn.ExecContext(ctx, "DROP INDEX CONCURRENTLY IF EXISTS "+target.qualifiedName())
	if err == nil {
		h.logger.Infof("Dropped PostgreSQL index %s", target.qualifiedName())
	}
	return err
}

// matches compares a stored index with definitions. PostgreSQL deparses both
// sides, so harmless differences in spelling do not matter.
func (h *heldIndexes) matches(ctx context.Context, stored storedIndex, definitions ...indexing.Definition) (bool, error) {
	seen := make(map[string]bool)
	for _, definition := range definitions {
		target, err := newIndexTarget(h.schema, h.boundary, definition)
		if err != nil || seen[target.expressions+target.predicate] {
			continue
		}
		seen[target.expressions+target.predicate] = true
		tx, err := h.conn.BeginTx(ctx, nil)
		if err != nil {
			return false, err
		}
		expected, err := expectedPostgresIndexDefinition(ctx, tx, target.expressions, target.predicate)
		_ = tx.Rollback()
		if refusedByDatabase(err) {
			continue // it cannot be what the database holds
		}
		if err != nil {
			return false, err
		}
		if expected == stored.definition {
			return true, nil
		}
	}
	return false, nil
}

// indexTarget is a definition compiled for one boundary table.
type indexTarget struct {
	schema, boundary, name string
	expressions, predicate string
}

func newIndexTarget(schema, boundary string, definition indexing.Definition) (indexTarget, error) {
	target := indexTarget{schema: schema, boundary: boundary, name: boundary + "_" + definition.Index + "_idx"}
	if err := validateBoundaryName(definition.Index); err != nil {
		return target, fmt.Errorf("invalid index name %s: %w", definition.Index, err)
	}
	if len(target.name) > 63 {
		return target, errors.New("physical index name exceeds PostgreSQL's 63-byte limit")
	}
	fields := make([]eventstore.BoundaryIndexField, len(definition.Fields))
	for i, field := range definition.Fields {
		fields[i] = eventstore.BoundaryIndexField{JsonKey: field.Key, ValueType: field.Type}
	}
	conditions := make([]eventstore.BoundaryIndexCondition, len(definition.Conditions))
	for i, condition := range definition.Conditions {
		conditions[i] = eventstore.BoundaryIndexCondition(condition)
	}
	var err error
	target.expressions, target.predicate, err = boundaryIndexExpressions(fields, conditions, definition.Combinator)
	return target, err
}

func (t indexTarget) table() string { return postgresEventTable(t.schema, t.boundary) }
func (t indexTarget) qualifiedName() string {
	return pq.QuoteIdentifier(t.schema) + "." + pq.QuoteIdentifier(t.name)
}

// storedIndex describes what the database holds under an index's name.
type storedIndex struct {
	occupied   bool // some relation has the name
	ours       bool // it is an index of the boundary's event table
	valid      bool
	definition string
}

type rowQuerier interface {
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

func inspectIndex(ctx context.Context, db rowQuerier, target indexTarget) (storedIndex, error) {
	var stored storedIndex
	err := db.QueryRowContext(ctx, postgresIndexDefinitionSQL, target.qualifiedName(), target.table()).
		Scan(&stored.valid, &stored.ours, &stored.definition)
	if errors.Is(err, sql.ErrNoRows) {
		err = db.QueryRowContext(ctx, "SELECT to_regclass($1) IS NOT NULL", target.qualifiedName()).Scan(&stored.occupied)
		return stored, err
	}
	stored.occupied = true
	return stored, err
}

// refusedByDatabase separates statements that PostgreSQL will always refuse
// from conditions that can pass. SQLSTATE classes: 0A unsupported feature, 21
// and 22 bad data, 42 bad statement, 54 program limit such as an index entry
// that is too large.
func refusedByDatabase(err error) bool {
	var state interface{ SQLState() string }
	if !errors.As(err, &state) || len(state.SQLState()) != 5 {
		return false
	}
	switch state.SQLState()[:2] {
	case "0A", "21", "22", "54":
		return true
	case "42":
		return state.SQLState() != "42501" // privileges can be granted
	}
	return false
}
