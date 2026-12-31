package sqlite

import (
	"context"
	"fmt"

	"github.com/OrisunLabs/Orisun/indexing"
	eventstore "github.com/OrisunLabs/Orisun/orisun"
	"zombiezen.com/go/sqlite"
	"zombiezen.com/go/sqlite/sqlitex"
)

// physicalIndexes makes boundary files hold the indexes that their events
// define. Each change is one transaction on the boundary's only write
// connection, so saves wait for a build, and a crash leaves no partial index.
type physicalIndexes struct {
	registry *BoundaryRegistry
}

var _ indexing.Physical = physicalIndexes{}

func (p physicalIndexes) CheckIndex(_ string, definition indexing.Definition) error {
	_, err := physicalIndexDDL(definition)
	return err
}

// Hold needs no lock of its own: only one process can open the files, and it
// runs one controller for each boundary.
func (p physicalIndexes) Hold(_ context.Context, boundary string) (indexing.Held, error) {
	pool, ok := p.registry.eventPool(boundary)
	if !ok {
		return nil, fmt.Errorf("unknown boundary: %s", boundary)
	}
	return heldIndexes{pool}, nil
}

type heldIndexes struct{ pool *BoundaryPools }

func (heldIndexes) Release() {}

func (h heldIndexes) HasIndex(ctx context.Context, definition indexing.Definition) (bool, error) {
	ddl, err := physicalIndexDDL(definition)
	if err != nil {
		return false, nil
	}
	conn, err := h.pool.Read.Take(ctx)
	if err != nil {
		return false, err
	}
	defer h.pool.Read.Put(conn)
	stored, _, err := storedIndexDDL(conn, definition.Index)
	return stored == ddl, err
}

func (h heldIndexes) EnsureIndex(ctx context.Context, definition indexing.Definition, earlier []indexing.Definition) error {
	ddl, err := physicalIndexDDL(definition)
	if err != nil {
		return fmt.Errorf("%w: %v", indexing.ErrUnbuildable, err)
	}
	return h.change(ctx, func(conn *sqlite.Conn) error {
		stored, exists, err := storedIndexDDL(conn, definition.Index)
		if err != nil || stored == ddl {
			return err
		}
		if exists {
			if !matchesDefinition(stored, earlier) {
				return fmt.Errorf("%w: the database already has a different index named %s that Orisun did not create", indexing.ErrUnbuildable, definition.Index+"_idx")
			}
			if err := dropPhysicalIndex(conn, definition.Index); err != nil {
				return err
			}
		}
		if err := sqlitex.ExecuteTransient(conn, ddl, nil); err != nil {
			// SQLITE_ERROR means the statement itself is wrong. Everything else,
			// such as a full disk or an interrupt, can pass.
			if sqlite.ErrCode(err).ToPrimary() == sqlite.ResultError {
				return fmt.Errorf("%w: %v", indexing.ErrUnbuildable, err)
			}
			return err
		}
		return nil
	})
}

func (h heldIndexes) RemoveIndex(ctx context.Context, index string, definitions []indexing.Definition) error {
	return h.change(ctx, func(conn *sqlite.Conn) error {
		stored, exists, err := storedIndexDDL(conn, index)
		if err != nil || !exists || !matchesDefinition(stored, definitions) {
			return err
		}
		return dropPhysicalIndex(conn, index)
	})
}

func (h heldIndexes) change(ctx context.Context, apply func(*sqlite.Conn) error) (err error) {
	conn, err := h.pool.Write.Take(ctx)
	if err != nil {
		return err
	}
	defer h.pool.Write.Put(conn)
	end, err := sqlitex.ImmediateTransaction(conn)
	if err != nil {
		return err
	}
	defer end(&err)
	return apply(conn)
}

// physicalIndexDDL renders a definition as sqlite_schema stores it.
func physicalIndexDDL(definition indexing.Definition) (string, error) {
	fields := make([]eventstore.BoundaryIndexField, len(definition.Fields))
	for i, field := range definition.Fields {
		fields[i] = eventstore.BoundaryIndexField{JsonKey: field.Key, ValueType: field.Type}
	}
	conditions := make([]eventstore.BoundaryIndexCondition, len(definition.Conditions))
	for i, condition := range definition.Conditions {
		conditions[i] = eventstore.BoundaryIndexCondition(condition)
	}
	ddl, _, err := buildSQLiteBoundaryIndexDDL(definition.Index, fields, conditions, definition.Combinator)
	return ddl, err
}

func storedIndexDDL(conn *sqlite.Conn, index string) (ddl string, exists bool, err error) {
	err = sqlitex.Execute(conn, "SELECT sql FROM sqlite_schema WHERE name = ?", &sqlitex.ExecOptions{
		Args: []any{index + "_idx"},
		ResultFunc: func(stmt *sqlite.Stmt) error {
			ddl, exists = stmt.ColumnText(0), true
			return nil
		},
	})
	return ddl, exists, err
}

func matchesDefinition(stored string, definitions []indexing.Definition) bool {
	for _, definition := range definitions {
		if ddl, err := physicalIndexDDL(definition); err == nil && ddl == stored {
			return true
		}
	}
	return false
}

func dropPhysicalIndex(conn *sqlite.Conn, index string) error {
	return sqlitex.ExecuteTransient(conn, "DROP INDEX "+quoteIdent(index+"_idx"), nil)
}
