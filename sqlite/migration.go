package sqlite

import (
	"fmt"
	"strings"
	"time"

	"github.com/OrisunLabs/Orisun/indexing"
	eventstore "github.com/OrisunLabs/Orisun/orisun"
	"zombiezen.com/go/sqlite"
	"zombiezen.com/go/sqlite/sqlitex"
)

// Event per-boundary tables: event log, write contexts, and index metadata.
//
// Version 12 changes no tables. It marks logs whose rule events are enforced, so
// that earlier releases, which would silently ignore them, refuse to open one.
const eventSchemaVersion = 12
const metadataSchemaVersion = 3

// eventTableDDL keeps the envelope in typed columns and application JSON in
// data. global_id aliases the rowid, so the log is clustered by position: one
// writer allocates it in commit order, and transaction_id, the last global_id of
// its save, never decreases along it.
func eventTableDDL(name string) string {
	return `CREATE TABLE ` + name + ` (
 global_id INTEGER PRIMARY KEY,
 transaction_id INTEGER NOT NULL,
 write_id INTEGER REFERENCES orisun_es_write(write_id),
 event_type TEXT NOT NULL,
 date_created TEXT NOT NULL,
 metadata TEXT CHECK (metadata IS NULL OR json_valid(metadata)),
 data TEXT NOT NULL CHECK (json_valid(data) AND json_type(data) = 'object')
);
`
}

var eventDDL = `
CREATE TABLE orisun_es_write (
 write_id INTEGER PRIMARY KEY,
 consistency TEXT NOT NULL CHECK (json_valid(consistency) AND json_type(consistency) = 'array')
);
` + eventTableDDL("orisun_es_event") + eventTypeOrderIndexDDL

// The built-in index must use the same scalar representation as reads and CCC.
// SQLite expression indexes require structural equality with the query expression.
// The rowid, global_id, is every index's implicit last column, so entries with
// equal keys are already in position order and can be scanned in both directions.
var eventTypeOrderIndexDDL = "CREATE INDEX idx_event_type_order ON orisun_es_event(" + sqliteJSONScalarTextExpr("__eventType") + ");"

// Metadata tables are stored in a separate SQLite file so projector/admin
// writes do not contend with the per-boundary event-log writer.
const metadataDDL = `
CREATE TABLE IF NOT EXISTS events_count (
    boundary    TEXT PRIMARY KEY,
    event_count INTEGER NOT NULL,
    created_at  TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')),
    updated_at  TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now'))
);

CREATE TABLE IF NOT EXISTS projector_checkpoint (
    id               TEXT PRIMARY KEY,
    name             TEXT NOT NULL UNIQUE,
    commit_position  INTEGER NOT NULL,
    prepare_position INTEGER NOT NULL
);
`

func applyMigrations(conn *sqlite.Conn) error { return applyMigrationsAt(conn, time.Now) }

// applyMigrationsAt dates the events that it adds to the log with now.
func applyMigrationsAt(conn *sqlite.Conn, now func() time.Time) (err error) {
	version, err := schemaVersion(conn)
	if err != nil {
		return err
	}
	if eventUpgradePending(version) {
		restore, err := spillTempStoreToFile(conn)
		if err != nil {
			return err
		}
		defer func() {
			if restoreErr := restore(); err == nil {
				err = restoreErr
			}
		}()
	}
	return initializeSchema(conn, eventDDL, eventSchemaVersion, now)
}

func eventUpgradePending(version int) bool {
	return version >= 6 && version < eventSchemaVersion
}

// spillTempStoreToFile keeps an event upgrade's index-build sorts on disk.
// Under temp_store=MEMORY they grow with the event count (about 1.2 GB at 5M events).
// Changing temp_store discards the connection's temporary database, so it is
// switched before the upgrade savepoint opens and restored after it closes.
func spillTempStoreToFile(conn *sqlite.Conn) (func() error, error) {
	var previous int64
	if err := sqlitex.ExecuteTransient(conn, "PRAGMA temp_store", &sqlitex.ExecOptions{ResultFunc: func(stmt *sqlite.Stmt) error {
		previous = stmt.ColumnInt64(0)
		return nil
	}}); err != nil {
		return nil, err
	}
	if err := sqlitex.ExecuteTransient(conn, "PRAGMA temp_store = FILE", nil); err != nil {
		return nil, err
	}
	return func() error {
		return sqlitex.ExecuteTransient(conn, fmt.Sprintf("PRAGMA temp_store = %d", previous), nil)
	}, nil
}

func applyMetadataMigrations(conn *sqlite.Conn) error {
	return initializeSchema(conn, metadataDDL, metadataSchemaVersion, time.Now)
}

// Upgrade supported storage schemas in one savepoint, so failure keeps the old format.
func initializeSchema(conn *sqlite.Conn, ddl string, supported int, now func() time.Time) (err error) {
	release := sqlitex.Save(conn)
	defer release(&err)
	version, err := schemaVersion(conn)
	if err != nil {
		return err
	}
	if version == supported {
		return nil
	}
	if supported == eventSchemaVersion && eventUpgradePending(version) {
		if err := upgradeEventStorage(conn, version); err != nil {
			return fmt.Errorf("upgrade event storage: %w", err)
		}
		if err := refuseReservedEventTypes(conn); err != nil {
			return fmt.Errorf("upgrade event storage: %w", err)
		}
		if err := moveIndexesIntoLog(conn, now); err != nil {
			return fmt.Errorf("upgrade event storage: %w", err)
		}
		return sqlitex.ExecuteTransient(conn, fmt.Sprintf("PRAGMA user_version = %d", supported), nil)
	}
	if supported == metadataSchemaVersion && (version == 1 || version == 2) {
		// Counts stored before version 3 could include an event twice. Without a
		// stored count, the projector seeds an exact one from the event log.
		if err := sqlitex.ExecuteScript(conn, `DROP TABLE IF EXISTS orisun_last_published_event_position;
DELETE FROM events_count;`, nil); err != nil {
			return err
		}
		return sqlitex.ExecuteTransient(conn, fmt.Sprintf("PRAGMA user_version = %d", supported), nil)
	}
	if version != 0 {
		return fmt.Errorf("unsupported database schema version %d; required version %d", version, supported)
	}
	var occupied bool
	if err := sqlitex.ExecuteTransient(conn, "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name NOT LIKE 'sqlite_%')", &sqlitex.ExecOptions{ResultFunc: func(stmt *sqlite.Stmt) error { occupied = stmt.ColumnBool(0); return nil }}); err != nil {
		return err
	}
	if occupied {
		return fmt.Errorf("unsupported unversioned database; refusing to convert existing storage")
	}
	if err := sqlitex.ExecuteScript(conn, ddl, nil); err != nil {
		return err
	}
	if supported == eventSchemaVersion {
		if err := saveFirstEvents(conn, nil, now); err != nil {
			return err
		}
	}
	return sqlitex.ExecuteTransient(conn, fmt.Sprintf("PRAGMA user_version = %d", supported), nil)
}

// saveFirstEvents puts the index rules into the log in the transaction that
// makes it usable, so no save can ever precede them.
func saveFirstEvents(conn *sqlite.Conn, existing []eventstore.BoundaryIndex, now func() time.Time) error {
	events, err := indexing.FirstEvents(existing)
	if err != nil {
		return err
	}
	firstID, err := nextGlobalID(conn)
	if err != nil {
		return err
	}
	lastID := firstID + int64(len(events)) - 1
	if err := insertWriteContext(conn, lastID, "[]"); err != nil {
		return err
	}
	// Orisun wrote these itself, under names that callers cannot use.
	rows := make([]preparedEventRow, len(events))
	for i, event := range events {
		rows[i] = preparedEventRow{eventType: event.EventType, data: event.DataJSON, metadata: event.MetadataJSON}
	}
	return insertEventBatch(conn, rows, nil, firstID, lastID, storedTime(now()))
}

// moveIndexesIntoLog replaces the definitions that earlier releases kept in a
// table of their own. It records what the database holds and builds nothing.
func moveIndexesIntoLog(conn *sqlite.Conn, now func() time.Time) error {
	indexes, err := managedBoundaryIndexes(conn)
	if err != nil {
		return err
	}
	for i := range indexes {
		index := &indexes[i]
		for j := range index.Fields {
			index.Fields[j].ValueType = normalizeIndexValueType(index.Fields[j].ValueType)
		}
		ddl, _, err := buildSQLiteBoundaryIndexDDL(index.Name, index.Fields, index.Conditions, index.Combinator)
		if err != nil {
			return err
		}
		stored, _, err := storedIndexDDL(conn, index.Name)
		if err != nil {
			return err
		}
		if stored != ddl {
			index.State = eventstore.BoundaryIndexStateFailed
		}
	}
	if err := saveFirstEvents(conn, indexes, now); err != nil {
		return err
	}
	return sqlitex.ExecuteTransient(conn, "DROP TABLE orisun_boundary_index_metadata", nil)
}

// refuseReservedEventTypes stops an upgrade from giving meaning to events that
// an earlier release stored as ordinary application data, or hiding them.
func refuseReservedEventTypes(conn *sqlite.Conn) error {
	return sqlitex.ExecuteTransient(conn, "SELECT global_id, event_type FROM orisun_es_event WHERE NOT ("+visibleEventSQL+") AND event_type NOT IN ('"+
		strings.Join(eventstore.EarlierSystemEventTypes(), "', '")+"') ORDER BY global_id LIMIT 1", &sqlitex.ExecOptions{
		ResultFunc: func(stmt *sqlite.Stmt) error {
			return fmt.Errorf("the event at position %d has the type %s; types that start with $ now belong to Orisun", stmt.ColumnInt64(0), stmt.ColumnText(1))
		},
	})
}

func upgradeEventStorage(conn *sqlite.Conn, version int) error {
	if version <= 8 {
		return splitEventEnvelope(conn)
	}
	if version == 11 {
		return nil
	}
	if version == 9 {
		if err := dropEventIDColumn(conn); err != nil {
			return err
		}
	}
	return orderIndexesByRowid(conn)
}

// orderIndexesByRowid replaces the indexes Orisun owns with ones that rely on
// the rowid for position order. Other indexes and all events stay as they are.
func orderIndexesByRowid(conn *sqlite.Conn) error {
	if err := requirePositionOrder(conn); err != nil {
		return err
	}
	managed, err := managedBoundaryIndexes(conn)
	if err != nil {
		return err
	}
	var ddl strings.Builder
	ddl.WriteString("DROP INDEX IF EXISTS idx_event_position; DROP INDEX IF EXISTS idx_event_type_order;" + eventTypeOrderIndexDDL)
	for _, index := range managed {
		create, _, err := buildSQLiteBoundaryIndexDDL(index.Name, index.Fields, index.Conditions, index.Combinator)
		if err != nil {
			return err
		}
		ddl.WriteString("DROP INDEX IF EXISTS " + quoteIdent(index.Name+"_idx") + ";" + create + ";")
	}
	return sqlitex.ExecuteScript(conn, ddl.String(), nil)
}

// requirePositionOrder checks that global_id order alone is position order, for
// stored events and for the next one to be allocated.
func requirePositionOrder(conn *sqlite.Conn) error {
	next, err := nextGlobalID(conn)
	if err != nil {
		return err
	}
	return requireNoRows(conn, "events out of position order", fmt.Sprintf(`SELECT COUNT(*) FROM (
 SELECT global_id, transaction_id, lag(transaction_id) OVER (ORDER BY global_id) AS preceding FROM orisun_es_event
) WHERE global_id < 0 OR transaction_id < global_id OR transaction_id < preceding OR transaction_id > %d`, next))
}

// splitEventEnvelope rewrites canonical documents into envelope columns plus
// application data. Application bytes, positions, and write contexts survive;
// the position counter is dropped because the stored positions replace it. If it
// is ahead of all of them, an empty write row reserves what it handed out, so no
// position is ever issued twice.
// The table swap rebuilds every index because each one depends on the old table.
func splitEventEnvelope(conn *sqlite.Conn) error {
	indexes, err := eventIndexesToRestore(conn)
	if err != nil {
		return err
	}
	// __writeId is derived from positions after the split, so it must already agree.
	if err := requireNoRows(conn, "write IDs that differ from their positions",
		"SELECT COUNT(*) FROM orisun_es_event WHERE json_extract(data, '$.__writeId') IS NOT (transaction_id || ':' || write_id)"); err != nil {
		return err
	}
	const temporary = "orisun_es_event_v10"
	if err := sqlitex.ExecuteScript(conn, eventTableDDL(temporary)+`
INSERT INTO `+temporary+` (global_id, transaction_id, write_id, event_type, date_created, metadata, data)
SELECT global_id, transaction_id, write_id,
       json_extract(data, '$.__eventType'), date_created, metadata,
       json_remove(data, '$.__eventId', '$.__eventType', '$.__commitPosition', '$.__preparePosition', '$.__writeId', '$.__dateCreated', '$.__metadata')
FROM orisun_es_event ORDER BY global_id;
`, nil); err != nil {
		return err
	}
	// Reads used to strip every reserved key. Refuse to expose unknown ones.
	if err := requireNoRows(conn, "unknown reserved fields in event data",
		"SELECT COUNT(*) FROM "+temporary+", json_each("+temporary+".data) WHERE substr(json_each.key, 1, 2) = '__'"); err != nil {
		return err
	}
	if err := sqlitex.ExecuteScript(conn, "DROP TABLE orisun_es_event; ALTER TABLE "+temporary+` RENAME TO orisun_es_event;
INSERT INTO orisun_es_write (write_id, consistency)
SELECT next_id - 1, '[]' FROM orisun_es_seq WHERE next_id > (`+nextGlobalIDSQL+`);
DROP TABLE orisun_es_seq;`, nil); err != nil {
		return err
	}
	if err := requirePositionOrder(conn); err != nil {
		return err
	}
	return sqlitex.ExecuteScript(conn, eventTypeOrderIndexDDL+strings.Join(indexes, ";"), nil)
}

// dropEventIDColumn removes the event_id envelope column: events are
// identified by position, and application identifiers live in data. SQLite
// refuses the drop while any index still reads the column, so an index built on
// __eventId must be dropped before upgrading rather than silently discarded.
func dropEventIDColumn(conn *sqlite.Conn) error {
	if err := sqlitex.ExecuteTransient(conn, "ALTER TABLE orisun_es_event DROP COLUMN event_id", nil); err != nil {
		return fmt.Errorf("drop event_id column (drop any index on __eventId first): %w", err)
	}
	return nil
}

// eventIndexesToRestore rebuilds managed indexes from their definitions, because
// envelope keys now render differently, and replays any other index verbatim.
func eventIndexesToRestore(conn *sqlite.Conn) ([]string, error) {
	var indexes []string
	managed := map[string]bool{"idx_global_order_covering": true, "idx_event_type_order": true}
	definitions, err := managedBoundaryIndexes(conn)
	if err != nil {
		return nil, err
	}
	for _, index := range definitions {
		if index.ReadsRemovedEventID() {
			return nil, fmt.Errorf("index %q reads __eventId, which is no longer stored; drop it before upgrading", index.Name)
		}
		ddl, _, err := buildSQLiteBoundaryIndexDDL(index.Name, index.Fields, index.Conditions, index.Combinator)
		if err != nil {
			return nil, err
		}
		managed[index.Name+"_idx"] = true
		indexes = append(indexes, ddl)
	}
	err = sqlitex.ExecuteTransient(conn, "SELECT name, sql FROM sqlite_schema WHERE type = 'index' AND tbl_name = 'orisun_es_event' AND sql IS NOT NULL", &sqlitex.ExecOptions{ResultFunc: func(stmt *sqlite.Stmt) error {
		if !managed[stmt.ColumnText(0)] {
			indexes = append(indexes, stmt.ColumnText(1))
		}
		return nil
	}})
	return indexes, err
}

func managedBoundaryIndexes(conn *sqlite.Conn) ([]eventstore.BoundaryIndex, error) {
	var indexes []eventstore.BoundaryIndex
	err := sqlitex.ExecuteTransient(conn, "SELECT name, fields, conditions, combinator FROM orisun_boundary_index_metadata ORDER BY name", &sqlitex.ExecOptions{ResultFunc: func(stmt *sqlite.Stmt) error {
		index, err := sqliteBoundaryIndexFromRow(stmt.ColumnText(0), stmt.ColumnText(1), stmt.ColumnText(2), stmt.ColumnText(3))
		indexes = append(indexes, index)
		return err
	}})
	return indexes, err
}

func requireNoRows(conn *sqlite.Conn, problem, countQuery string) error {
	var count int64
	if err := sqlitex.ExecuteTransient(conn, countQuery, &sqlitex.ExecOptions{ResultFunc: func(stmt *sqlite.Stmt) error {
		count = stmt.ColumnInt64(0)
		return nil
	}}); err != nil {
		return err
	}
	if count != 0 {
		return fmt.Errorf("found %d %s", count, problem)
	}
	return nil
}

func schemaVersion(conn *sqlite.Conn) (int, error) {
	var version int
	err := sqlitex.ExecuteTransient(conn, "PRAGMA user_version", &sqlitex.ExecOptions{
		ResultFunc: func(stmt *sqlite.Stmt) error {
			version = int(stmt.ColumnInt64(0))
			return nil
		},
	})
	return version, err
}
