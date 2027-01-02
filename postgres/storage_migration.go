package postgres

import (
	"context"
	"crypto/md5"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"

	"github.com/OrisunLabs/Orisun/indexing"
	eventstore "github.com/OrisunLabs/Orisun/orisun"
	"github.com/goccy/go-json"
	"github.com/lib/pq"
)

// Version 7 changes no tables. It marks logs whose rule events are enforced, so
// that earlier releases, which would silently ignore them, refuse to open one.
const boundarySchemaVersion = 7

// Upgrade the supported preceding schemas in the initialization transaction.
// It reports whether the log still needs its first events.
func requireBoundaryStorage(ctx context.Context, tx *sql.Tx, schema, boundary string) (needsFirstEvents bool, err error) {
	table := func(suffix string) string {
		return pq.QuoteIdentifier(schema) + "." + pq.QuoteIdentifier(boundary+suffix)
	}
	versions := table("_orisun_schema_version")
	var exists bool
	if err := tx.QueryRowContext(ctx, "SELECT to_regclass($1) IS NOT NULL", versions).Scan(&exists); err != nil {
		return false, err
	}
	if exists {
		var version int
		if err := tx.QueryRowContext(ctx, "SELECT version FROM "+versions+" WHERE id = 1 FOR UPDATE").Scan(&version); err != nil {
			return false, err
		}
		if version >= 4 && version < boundarySchemaVersion {
			if version == 4 {
				// 0.13.0 also kept publisher state that is now retired.
				if _, err := tx.ExecContext(ctx, "DROP TABLE IF EXISTS "+table("_orisun_last_published_event_position")); err != nil {
					return false, err
				}
			}
			if version < 6 {
				if err := splitEventEnvelope(ctx, tx, schema, boundary); err != nil {
					return false, fmt.Errorf("upgrade event envelope: %w", err)
				}
			}
			if err := refuseReservedEventTypes(ctx, tx, table("_orisun_es_event")); err != nil {
				return false, err
			}
			_, err := tx.ExecContext(ctx, "UPDATE "+versions+" SET version = $1 WHERE id = 1", boundarySchemaVersion)
			return true, err
		}
		if version != boundarySchemaVersion {
			return false, fmt.Errorf("unsupported boundary schema version %d; required version %d", version, boundarySchemaVersion)
		}
		return false, nil
	}
	if err := tx.QueryRowContext(ctx, "SELECT to_regclass($1) IS NOT NULL", table("_orisun_es_event")).Scan(&exists); err != nil {
		return false, err
	}
	if exists {
		return false, fmt.Errorf("unsupported unversioned boundary storage; refusing to convert existing events")
	}
	if _, err := tx.ExecContext(ctx, "CREATE TABLE "+versions+" (id INTEGER PRIMARY KEY CHECK (id = 1), version INTEGER NOT NULL)"); err != nil {
		return false, err
	}
	_, err = tx.ExecContext(ctx, "INSERT INTO "+versions+" VALUES (1, $1)", boundarySchemaVersion)
	return true, err
}

// saveFirstEvents puts the index rules into the log in the transaction that
// makes it usable, so no save can ever precede them. An upgraded log also takes
// over the definitions that earlier releases kept in a table of their own. It
// records what the database holds and builds nothing.
func saveFirstEvents(ctx context.Context, tx *sql.Tx, schema, boundary string, created *string) error {
	// Positions may only be drawn under the write lock.
	if _, err := tx.ExecContext(ctx, "SELECT pg_advisory_xact_lock(hashtext($1))", schema+"."+boundary+"::position_draw"); err != nil {
		return err
	}
	metadata := pq.QuoteIdentifier(schema) + "." + pq.QuoteIdentifier(boundary+"_orisun_boundary_index_metadata")
	var upgraded bool
	if err := tx.QueryRowContext(ctx, "SELECT to_regclass($1) IS NOT NULL", metadata).Scan(&upgraded); err != nil {
		return err
	}
	var indexes []eventstore.BoundaryIndex
	if upgraded {
		var err error
		if indexes, err = metadataIndexes(ctx, tx, metadata); err != nil {
			return err
		}
		for i := range indexes {
			if err := observeIndexState(ctx, tx, schema, boundary, &indexes[i]); err != nil {
				return fmt.Errorf("index %q: %w", indexes[i].Name, err)
			}
		}
	}
	events, err := indexing.FirstEvents(indexes)
	if err != nil {
		return err
	}
	encoded, err := json.Marshal(events)
	if err != nil {
		return err
	}
	event := postgresEventTable(schema, boundary)
	write := pq.QuoteIdentifier(schema) + "." + pq.QuoteIdentifier(boundary+"_orisun_es_write")
	if _, err := tx.ExecContext(ctx, `WITH tail AS (
    SELECT GREATEST((SELECT MAX(global_id) FROM `+event+`), (SELECT MAX(write_id) FROM `+write+`), -1) AS position
), saved AS (
    INSERT INTO `+write+` (write_id, consistency)
    SELECT position + jsonb_array_length($1::JSONB), '[]' FROM tail
)
INSERT INTO `+event+` (global_id, transaction_id, write_id, date_created, event_type, metadata, data)
SELECT position + ordinality, position + jsonb_array_length($1::JSONB) + 1, position + jsonb_array_length($1::JSONB),
       COALESCE($2, orisun_date_created(statement_timestamp())), item ->> 'event_type', item -> 'metadata', item -> 'data'
FROM tail, jsonb_array_elements($1::JSONB) WITH ORDINALITY AS events(item, ordinality)`, string(encoded), created); err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, "DROP TABLE IF EXISTS "+metadata)
	return err
}

func metadataIndexes(ctx context.Context, tx *sql.Tx, metadata string) ([]eventstore.BoundaryIndex, error) {
	rows, err := tx.QueryContext(ctx, "SELECT name, fields, conditions, combinator FROM "+metadata+" ORDER BY name")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var indexes []eventstore.BoundaryIndex
	for rows.Next() {
		var index eventstore.BoundaryIndex
		var fields, conditions []byte
		if err := rows.Scan(&index.Name, &fields, &conditions, &index.Combinator); err != nil {
			return nil, err
		}
		if err := json.Unmarshal(fields, &index.Fields); err != nil {
			return nil, fmt.Errorf("index %q fields: %w", index.Name, err)
		}
		if err := json.Unmarshal(conditions, &index.Conditions); err != nil {
			return nil, fmt.Errorf("index %q conditions: %w", index.Name, err)
		}
		for i := range index.Fields {
			// Earlier releases built any other type name as text.
			switch field := &index.Fields[i]; field.ValueType {
			case "numeric", "boolean", "timestamptz":
			default:
				field.ValueType = "text"
			}
		}
		indexes = append(indexes, index)
	}
	return indexes, rows.Err()
}

// observeIndexState believes the database, not the state that the table claims.
func observeIndexState(ctx context.Context, tx *sql.Tx, schema, boundary string, index *eventstore.BoundaryIndex) error {
	index.State = eventstore.BoundaryIndexStateFailed
	definition, err := indexing.NewDefinition(index.Name, index.Fields, index.Conditions, index.Combinator)
	if err != nil {
		return err
	}
	target, err := newIndexTarget(schema, boundary, definition)
	if err != nil {
		return err
	}
	stored, err := inspectIndex(ctx, tx, target)
	if err != nil || !stored.ours || !stored.valid {
		return err
	}
	// The comparison compiles the definition, which PostgreSQL may refuse.
	if _, err := tx.ExecContext(ctx, "SAVEPOINT orisun_index"); err != nil {
		return err
	}
	expected, err := expectedPostgresIndexDefinition(ctx, tx, target.expressions, target.predicate)
	if err != nil && !refusedByDatabase(err) {
		return err
	}
	if err == nil && expected == stored.definition {
		index.State = eventstore.BoundaryIndexStateReady
	}
	_, err = tx.ExecContext(ctx, "ROLLBACK TO SAVEPOINT orisun_index")
	return err
}

// refuseReservedEventTypes stops an upgrade from giving meaning to events that
// an earlier release stored as ordinary application data, or hiding them.
func refuseReservedEventTypes(ctx context.Context, tx *sql.Tx, eventTable string) error {
	var position int64
	var eventType string
	err := tx.QueryRowContext(ctx, "SELECT global_id, event_type FROM "+eventTable+
		" WHERE left(event_type, 1) = '"+eventstore.SystemPrefix+"' AND event_type <> ALL($1) ORDER BY global_id LIMIT 1",
		pq.Array(eventstore.EarlierSystemEventTypes())).Scan(&position, &eventType)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	return fmt.Errorf("the event at position %d has the type %s; types that start with $ now belong to Orisun", position, eventType)
}

// Envelope keys held in version 4 and 5 documents. Events written before
// v0.16.0 also carry __eventId; the split discards it because events are
// identified by position and application identifiers live in data.
var legacyEnvelopeKeys = []string{"__eventId", "__eventType", "__commitPosition", "__preparePosition", "__writeId", "__dateCreated", "__metadata"}

// splitEventEnvelope rewrites version 4/5 documents into envelope columns plus
// application data, discarding the retired pg_xact_id marker. It validates
// before changing anything, copies events in position order into a fresh table,
// and rebuilds indexes after the copy.
// Existing write contexts and checkpoints are untouched.
func splitEventEnvelope(ctx context.Context, tx *sql.Tx, schema, boundary string) error {
	qualify := func(name string) string { return pq.QuoteIdentifier(schema) + "." + pq.QuoteIdentifier(name) }
	eventName := boundary + "_orisun_es_event"
	event := qualify(eventName)
	digest := md5.Sum([]byte(boundary))
	previousName := "orisun_upgrade_" + hex.EncodeToString(digest[:])
	previous := qualify(previousName)

	if _, err := tx.ExecContext(ctx, "LOCK TABLE "+event+" IN ACCESS EXCLUSIVE MODE"); err != nil {
		return err
	}
	if err := validateLegacyDocuments(ctx, tx, event); err != nil {
		return err
	}
	managed, replay, err := legacyEventIndexes(ctx, tx, schema, boundary, event)
	if err != nil {
		return err
	}

	// Free the table and index names.
	if _, err := tx.ExecContext(ctx, "ALTER TABLE "+event+" RENAME TO "+pq.QuoteIdentifier(previousName)); err != nil {
		return err
	}
	if err := dropTableIndexes(ctx, tx, schema, previous); err != nil {
		return err
	}
	// Create the current table from its single definition, then build its
	// secondary indexes after the copy instead of maintaining them per row.
	if _, err := tx.ExecContext(ctx, "SELECT initialize_boundary_tables($1, $2)", boundary, schema); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, "DROP INDEX "+qualify(boundary+"_idx_event_type_order")); err != nil {
		return err
	}
	envelopeKeys := "ARRAY['" + strings.Join(legacyEnvelopeKeys, "','") + "']"
	if _, err := tx.ExecContext(ctx, `INSERT INTO `+event+`
 (global_id, transaction_id, write_id, date_created, event_type, metadata, data)
SELECT global_id, transaction_id, write_id, date_created,
       data->>'__eventType', metadata, data - `+envelopeKeys+`
FROM `+previous+` ORDER BY global_id`); err != nil {
		return err
	}
	// The retired global_id sequence is owned by the previous table and goes
	// with it. If it is ahead of every stored position, reserve what it handed
	// out with an empty write row, so no position is ever issued twice.
	write := qualify(boundary + "_orisun_es_write")
	if _, err := tx.ExecContext(ctx, `INSERT INTO `+write+` (write_id, consistency)
SELECT drawn.position, '[]'
FROM (SELECT CASE WHEN is_called THEN last_value ELSE last_value - 1 END AS position
      FROM `+qualify(boundary+"_orisun_es_event_global_id_seq")+`) AS drawn
WHERE drawn.position > GREATEST((SELECT MAX(global_id) FROM `+event+`), (SELECT MAX(write_id) FROM `+write+`), -1)`); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, "DROP TABLE "+previous); err != nil {
		return err
	}
	// Managed indexes are regenerated: envelope keys now resolve to columns.
	for _, index := range managed {
		expressions, predicate, err := boundaryIndexExpressions(index.fields, index.conditions, index.combinator)
		if err != nil {
			return fmt.Errorf("index %q: %w", index.name, err)
		}
		if _, err := tx.ExecContext(ctx, "CREATE INDEX "+pq.QuoteIdentifier(boundary+"_"+index.name+"_idx")+" ON "+event+" USING btree ("+expressions+")"+predicate); err != nil {
			return fmt.Errorf("index %q: %w", index.name, err)
		}
	}
	for _, definition := range replay {
		if _, err := tx.ExecContext(ctx, definition); err != nil {
			return fmt.Errorf("replay index %q: %w", definition, err)
		}
	}
	_, err = tx.ExecContext(ctx, "ANALYZE "+event)
	return err
}

// validateLegacyDocuments refuses documents the split cannot represent
// exactly, before any change is made.
func validateLegacyDocuments(ctx context.Context, tx *sql.Tx, event string) error {
	var globalID int64
	var detail string
	err := tx.QueryRowContext(ctx, `SELECT global_id, key FROM `+event+`, jsonb_object_keys(data) AS key
WHERE left(key, 2) = '__' AND key <> ALL($1::TEXT[]) LIMIT 1`, pq.Array(legacyEnvelopeKeys)).Scan(&globalID, &detail)
	if err == nil {
		return fmt.Errorf("event %d holds unknown reserved field %q; refusing to convert events", globalID, detail)
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	err = tx.QueryRowContext(ctx, `SELECT global_id FROM `+event+`
WHERE jsonb_typeof(data->'__eventType') IS DISTINCT FROM 'string'
LIMIT 1`).Scan(&globalID)
	if err == nil {
		return fmt.Errorf("event %d lacks a canonical event type; refusing to convert events", globalID)
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	// Positions and the write ID are rendered from columns after the split, so
	// they must already agree with the generated columns they came from.
	err = tx.QueryRowContext(ctx, `SELECT global_id FROM `+event+`
WHERE data->>'__writeId' IS DISTINCT FROM (transaction_id::TEXT || ':' || write_id::TEXT)
   OR jsonb_typeof(data->'__commitPosition') IS DISTINCT FROM 'number'
   OR jsonb_typeof(data->'__preparePosition') IS DISTINCT FROM 'number'
LIMIT 1`).Scan(&globalID)
	if err == nil {
		return fmt.Errorf("event %d holds a write ID or position the envelope columns cannot represent; refusing to convert events", globalID)
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	// Reads order by global_id alone, which must equal full position order.
	err = tx.QueryRowContext(ctx, `SELECT global_id FROM (
 SELECT global_id, transaction_id, lag(transaction_id) OVER (ORDER BY global_id) AS preceding FROM `+event+`
) AS positions WHERE global_id < 0 OR transaction_id <= global_id OR transaction_id < preceding LIMIT 1`).Scan(&globalID)
	if err == nil {
		return fmt.Errorf("event %d is out of position order; refusing to convert events", globalID)
	}
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	return err
}

// truncatePostgresIdentifier returns the name PostgreSQL stores in its catalog.
// Boundary names are ASCII, so cutting bytes cannot split a character.
func truncatePostgresIdentifier(name string) string {
	return name[:min(len(name), 63)]
}

type legacyManagedIndex struct {
	name       string
	fields     []eventstore.BoundaryIndexField
	conditions []eventstore.BoundaryIndexCondition
	combinator string
}

// legacyEventIndexes returns the managed indexes physically present on the
// event table and the definitions of any other secondary index. Built-in
// indexes are recreated by initialization and are excluded. So are invalid
// leftovers of failed concurrent builds: they never served reads and may not
// build, and a managed one can be retried from its stored definition.
func legacyEventIndexes(ctx context.Context, tx *sql.Tx, schema, boundary, event string) ([]legacyManagedIndex, []string, error) {
	rows, err := tx.QueryContext(ctx, `SELECT c.relname, pg_get_indexdef(i.indexrelid)
FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid
WHERE i.indrelid = $1::regclass AND NOT i.indisprimary AND i.indisvalid
ORDER BY c.relname`, event)
	if err != nil {
		return nil, nil, err
	}
	physical := map[string]string{}
	for rows.Next() {
		var name, definition string
		if err := rows.Scan(&name, &definition); err != nil {
			rows.Close()
			return nil, nil, err
		}
		physical[name] = definition
	}
	if err := rows.Close(); err != nil {
		return nil, nil, err
	}
	for _, suffix := range []string{"_idx_event_type_order", "_idx_event_order_visibility_covering", "_idx_global_order_covering"} {
		delete(physical, truncatePostgresIdentifier(boundary+suffix))
	}

	metadata := pq.QuoteIdentifier(schema) + "." + pq.QuoteIdentifier(boundary+"_orisun_boundary_index_metadata")
	rows, err = tx.QueryContext(ctx, "SELECT name, fields, conditions, combinator FROM "+metadata+" ORDER BY name")
	if err != nil {
		return nil, nil, err
	}
	var managed []legacyManagedIndex
	for rows.Next() {
		var index legacyManagedIndex
		var fields, conditions []byte
		if err := rows.Scan(&index.name, &fields, &conditions, &index.combinator); err != nil {
			rows.Close()
			return nil, nil, err
		}
		physicalName := boundary + "_" + index.name + "_idx"
		if _, ok := physical[physicalName]; !ok {
			continue // Never built, or dropped; its metadata state is unchanged.
		}
		delete(physical, physicalName)
		if err := json.Unmarshal(fields, &index.fields); err != nil {
			rows.Close()
			return nil, nil, fmt.Errorf("index %q fields: %w", index.name, err)
		}
		if err := json.Unmarshal(conditions, &index.conditions); err != nil {
			rows.Close()
			return nil, nil, fmt.Errorf("index %q conditions: %w", index.name, err)
		}
		if (eventstore.BoundaryIndex{Fields: index.fields, Conditions: index.conditions}).ReadsRemovedEventID() {
			rows.Close()
			return nil, nil, fmt.Errorf("index %q reads __eventId, which is no longer stored; drop it before upgrading", index.name)
		}
		managed = append(managed, index)
	}
	if err := rows.Close(); err != nil {
		return nil, nil, err
	}

	replay := make([]string, 0, len(physical))
	for name, definition := range physical {
		// An unmanaged index on reserved document keys would silently index
		// NULLs after the split. Refuse rather than guess its intent.
		if strings.Contains(definition, "'__") {
			return nil, nil, fmt.Errorf("index %q references reserved event fields and is not managed by Orisun; drop it before upgrading", name)
		}
		replay = append(replay, definition)
	}
	return managed, replay, nil
}

// dropTableIndexes frees every index name held by a table about to be dropped.
func dropTableIndexes(ctx context.Context, tx *sql.Tx, schema, table string) error {
	rows, err := tx.QueryContext(ctx, `SELECT c.relname, con.conname
FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid
LEFT JOIN pg_constraint con ON con.conindid = i.indexrelid AND con.conrelid = i.indrelid
WHERE i.indrelid = $1::regclass`, table)
	if err != nil {
		return err
	}
	var statements []string
	for rows.Next() {
		var index string
		var constraint sql.NullString
		if err := rows.Scan(&index, &constraint); err != nil {
			rows.Close()
			return err
		}
		if constraint.Valid {
			statements = append(statements, "ALTER TABLE "+table+" DROP CONSTRAINT "+pq.QuoteIdentifier(constraint.String))
		} else {
			statements = append(statements, "DROP INDEX "+pq.QuoteIdentifier(schema)+"."+pq.QuoteIdentifier(index))
		}
	}
	if err := rows.Close(); err != nil {
		return err
	}
	for _, statement := range statements {
		if _, err := tx.ExecContext(ctx, statement); err != nil {
			return err
		}
	}
	return nil
}
