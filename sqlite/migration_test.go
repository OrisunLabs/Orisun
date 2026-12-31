package sqlite

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	eventstore "github.com/OrisunLabs/Orisun/orisun"

	"zombiezen.com/go/sqlite"
	"zombiezen.com/go/sqlite/sqlitex"
)

func openMigrationTestConn(t *testing.T, dbPath string) *sqlite.Conn {
	t.Helper()
	conn, err := sqlite.OpenConn(dbPath, sqlite.OpenReadWrite, sqlite.OpenCreate)
	if err != nil {
		t.Fatalf("open conn: %v", err)
	}
	t.Cleanup(func() { conn.Close() })
	return conn
}

func connSchemaVersion(t *testing.T, conn *sqlite.Conn) int {
	t.Helper()
	version, err := schemaVersion(conn)
	if err != nil {
		t.Fatalf("read schema version: %v", err)
	}
	return version
}

func TestMigrationsStampFreshDatabase(t *testing.T) {
	conn := openMigrationTestConn(t, filepath.Join(t.TempDir(), "fresh.db"))

	if err := applyMigrations(conn); err != nil {
		t.Fatalf("apply event migrations: %v", err)
	}
	if got, want := connSchemaVersion(t, conn), eventSchemaVersion; got != want {
		t.Fatalf("user_version = %d, want %d", got, want)
	}

	var found bool
	err := sqlitex.Execute(conn,
		"SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'orisun_es_event'",
		&sqlitex.ExecOptions{ResultFunc: func(*sqlite.Stmt) error {
			found = true
			return nil
		}})
	if err != nil {
		t.Fatalf("query sqlite_master: %v", err)
	}
	if !found {
		t.Fatal("orisun_es_event table missing after migrations")
	}
}

// Simulate a database created before versioning: baseline schema present,
// user_version still 0, existing rows in place.

func TestMigrationsRefuseNewerSchema(t *testing.T) {
	conn := openMigrationTestConn(t, filepath.Join(t.TempDir(), "future.db"))

	if err := sqlitex.ExecuteTransient(conn, "PRAGMA user_version = 999", nil); err != nil {
		t.Fatalf("set future version: %v", err)
	}
	err := applyMigrations(conn)
	if err == nil {
		t.Fatal("expected error opening database with future schema version")
	}
	if !strings.Contains(err.Error(), "unsupported database schema") {
		t.Fatalf("unexpected error: %v", err)
	}
}

// Second statement fails after the first succeeds: the whole step,
// including the version bump, must roll back.

// A rerun with the step fixed resumes from where it left off.

func TestOpenBoundaryPoolsStampsSchemaVersion(t *testing.T) {
	dir := t.TempDir()
	bp, err := OpenBoundaryPools(context.Background(), dir, "verstamp")
	if err != nil {
		t.Fatalf("open pools: %v", err)
	}
	defer bp.Close()

	conn, err := bp.Read.Take(context.Background())
	if err != nil {
		t.Fatalf("take read conn: %v", err)
	}
	defer bp.Read.Put(conn)
	if got, want := connSchemaVersion(t, conn), eventSchemaVersion; got != want {
		t.Fatalf("user_version = %d, want %d", got, want)
	}
}

func TestStorageRejectsOlderFormatsWithoutChangingData(t *testing.T) {
	for _, version := range []int{0, 1, 5} {
		t.Run(fmt.Sprint(version), func(t *testing.T) {
			conn := openMigrationTestConn(t, filepath.Join(t.TempDir(), "old.db"))
			if err := sqlitex.ExecuteScript(conn, fmt.Sprintf("CREATE TABLE orisun_es_event(data TEXT); INSERT INTO orisun_es_event VALUES ('original'); PRAGMA user_version=%d;", version), nil); err != nil {
				t.Fatal(err)
			}
			if err := applyMigrations(conn); err == nil {
				t.Fatal("older storage was accepted")
			}
			if got := connSchemaVersion(t, conn); got != version {
				t.Fatalf("version changed to %d", got)
			}
			err := sqlitex.Execute(conn, "SELECT data FROM orisun_es_event", &sqlitex.ExecOptions{ResultFunc: func(stmt *sqlite.Stmt) error {
				if stmt.ColumnText(0) != "original" {
					t.Fatal("data changed")
				}
				return nil
			}})
			if err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestSchemaInitializationFailureRollsBack(t *testing.T) {
	conn := openMigrationTestConn(t, filepath.Join(t.TempDir(), "failed.db"))
	if err := initializeSchema(conn, "CREATE TABLE example(id INTEGER); INVALID SQL;", eventSchemaVersion, time.Now); err == nil {
		t.Fatal("expected failure")
	}
	if got := connSchemaVersion(t, conn); got != 0 {
		t.Fatalf("version changed to %d", got)
	}
	var count int64
	if err := sqlitex.ExecuteTransient(conn, "SELECT COUNT(*) FROM sqlite_schema WHERE name='example'", &sqlitex.ExecOptions{ResultFunc: func(stmt *sqlite.Stmt) error { count = stmt.ColumnInt64(0); return nil }}); err != nil {
		t.Fatal(err)
	}
	if count != 0 {
		t.Fatal("partial schema remained")
	}
	if err := applyMigrations(conn); err != nil {
		t.Fatal(err)
	}
	if err := applyMigrations(conn); err != nil {
		t.Fatal(err)
	}
}

func execScript(t *testing.T, conn *sqlite.Conn, script string) {
	t.Helper()
	if err := sqlitex.ExecuteScript(conn, script, nil); err != nil {
		t.Fatal(err)
	}
}

func queryStrings(t *testing.T, conn *sqlite.Conn, query string) []string {
	t.Helper()
	var rows []string
	if err := sqlitex.ExecuteTransient(conn, query, &sqlitex.ExecOptions{ResultFunc: func(stmt *sqlite.Stmt) error {
		rows = append(rows, stmt.ColumnText(0))
		return nil
	}}); err != nil {
		t.Fatal(err)
	}
	return rows
}

func TestStorageUpgradeSplitsEnvelopeFromDocuments(t *testing.T) {
	for _, version := range []int{6, 7, 8} {
		t.Run(fmt.Sprint(version), func(t *testing.T) {
			conn := openMigrationTestConn(t, filepath.Join(t.TempDir(), "previous.db"))
			execScript(t, conn, legacyEventDDL+`
 INSERT INTO orisun_es_write VALUES(10, '[]');
 INSERT INTO orisun_es_event(data) VALUES
 ('{"__eventId":"a","__eventType":"Created","__commitPosition":11,"__preparePosition":10,"__writeId":"11:10","__dateCreated":"2026-10-09T00:00:00Z","__metadata":{"source":"api"},"account":"a","big":9007199254740993,"ratio":0.123456789012345678901,"text":"caf\u00e9"}'),
 ('{"__eventId":"b","__eventType":"Historical","__commitPosition":1,"__preparePosition":0,"__writeId":null,"__dateCreated":"2026-10-08T00:00:00Z","__metadata":null,"account":"b"}');
 CREATE INDEX custom_account ON orisun_es_event(json_extract(data, '$.account'));
 UPDATE orisun_es_seq SET next_id=100;
 INSERT INTO orisun_boundary_index_metadata(name,fields,conditions,combinator) VALUES('managed_account','[{"JsonKey":"account","ValueType":"text"}]','[]','AND');
 INSERT INTO orisun_boundary_index_metadata(name,fields,conditions,combinator) VALUES('created_accounts','[{"JsonKey":"account","ValueType":"text"}]','[{"Key":"__eventType","Operator":"=","Value":"Created"}]','AND');
`+fmt.Sprintf("PRAGMA user_version=%d;", version))
			execScript(t, conn, "PRAGMA temp_store = MEMORY;")
			for range 2 {
				if err := applyMigrations(conn); err != nil {
					t.Fatal(err)
				}
			}
			// The upgrade spills its sorts to disk, then restores the configured setting.
			if got := queryStrings(t, conn, "PRAGMA temp_store"); got[0] != "2" {
				t.Fatalf("temp_store not restored: %v", got)
			}
			if connSchemaVersion(t, conn) != eventSchemaVersion {
				t.Fatal("version not upgraded")
			}
			got := queryStrings(t, conn, "SELECT json_array(global_id, transaction_id, write_id, event_type, date_created, metadata) || data FROM orisun_es_event WHERE event_type NOT LIKE '$%' ORDER BY global_id")
			want := []string{
				`[0,1,null,"Historical","2026-10-08T00:00:00Z","null"]{"account":"b"}`,
				`[10,11,10,"Created","2026-10-09T00:00:00Z","{\"source\":\"api\"}"]{"account":"a","big":9007199254740993,"ratio":0.123456789012345678901,"text":"caf\u00e9"}`,
			}
			if strings.Join(got, "\n") != strings.Join(want, "\n") {
				t.Fatalf("rows:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
			}
			// The counter row is gone; allocation still resumes where it stood.
			if got := queryStrings(t, conn, "SELECT name FROM sqlite_schema WHERE name = 'orisun_es_seq'"); len(got) != 0 {
				t.Fatal("position counter table remained")
			}
			// Five rules, then a definition and an outcome for each index.
			log := queryStrings(t, conn, "SELECT global_id || ' ' || event_type || ' ' || json_extract(data, coalesce('$.' || CASE WHEN event_type LIKE '$Rule%' THEN 'on' ELSE 'index' END, '')) FROM orisun_es_event WHERE event_type LIKE '$%' ORDER BY global_id")
			if len(log) != 9 || !strings.HasPrefix(log[0], "100 $RuleDefined ") || strings.Join(log[5:], ",") !=
				"105 $IndexDefined created_accounts,106 $IndexReady created_accounts,107 $IndexDefined managed_account,108 $IndexReady managed_account" {
				t.Fatalf("system events: %s", strings.Join(log, "\n"))
			}
			if got := queryStrings(t, conn, "SELECT name FROM sqlite_schema WHERE name = 'orisun_boundary_index_metadata'"); len(got) != 0 {
				t.Fatal("index metadata table remained")
			}
			if next, err := nextGlobalID(conn); err != nil || next != 109 {
				t.Fatalf("next global id = %d, %v; want 109", next, err)
			}
			if got := queryStrings(t, conn, "SELECT consistency FROM orisun_es_write WHERE write_id=10"); got[0] != "[]" {
				t.Fatalf("context changed: %v", got)
			}
			indexes := strings.Join(queryStrings(t, conn, "SELECT name FROM sqlite_schema WHERE type='index' AND tbl_name='orisun_es_event' ORDER BY name"), ",")
			if indexes != "created_accounts_idx,custom_account,idx_event_type_order,managed_account_idx" {
				t.Fatalf("indexes: %s", indexes)
			}
			// A managed index on an envelope key must match its freshly built form.
			ddl, _, err := buildSQLiteBoundaryIndexDDL("created_accounts", []eventstore.BoundaryIndexField{{JsonKey: "account", ValueType: "text"}}, []eventstore.BoundaryIndexCondition{{Key: "__eventType", Operator: "=", Value: "Created"}}, "AND")
			if err != nil {
				t.Fatal(err)
			}
			if stored, _, err := storedIndexDDL(conn, "created_accounts"); err != nil || stored != ddl {
				t.Fatalf("stored index %q, %v; want %q", stored, err, ddl)
			}
			if !strings.Contains(queryStrings(t, conn, "SELECT sql FROM sqlite_schema WHERE name='created_accounts_idx'")[0], "WHERE event_type = 'Created'") {
				t.Fatal("managed condition still reads the document")
			}
		})
	}
}

func TestStorageUpgradeRefusesUnrepresentableEventsWithoutChangingData(t *testing.T) {
	for name, document := range map[string]string{
		"unknown reserved field": `{"__eventId":"a","__eventType":"T","__commitPosition":1,"__preparePosition":1,"__writeId":null,"__dateCreated":"2026-10-09T00:00:00Z","__metadata":{},"__custom":1}`,
		"foreign write id":       `{"__eventId":"a","__eventType":"T","__commitPosition":1,"__preparePosition":1,"__writeId":"9:1","__dateCreated":"2026-10-09T00:00:00Z","__metadata":{}}`,
	} {
		t.Run(name, func(t *testing.T) {
			conn := openMigrationTestConn(t, filepath.Join(t.TempDir(), "previous.db"))
			execScript(t, conn, legacyEventDDL+"INSERT INTO orisun_es_write VALUES(1, '[]'); INSERT INTO orisun_es_event(data) VALUES('"+document+"'); PRAGMA user_version=8; PRAGMA temp_store=MEMORY;")
			if err := applyMigrations(conn); err == nil {
				t.Fatal("upgrade accepted unrepresentable event")
			}
			if got := queryStrings(t, conn, "PRAGMA temp_store"); got[0] != "2" {
				t.Fatalf("temp_store not restored: %v", got)
			}
			if got := connSchemaVersion(t, conn); got != 8 {
				t.Fatalf("version changed to %d", got)
			}
			if got := queryStrings(t, conn, "SELECT data FROM orisun_es_event"); len(got) != 1 || got[0] != document {
				t.Fatalf("document changed: %v", got)
			}
			if got := queryStrings(t, conn, "SELECT name FROM sqlite_schema WHERE name='orisun_es_event_v10'"); len(got) != 0 {
				t.Fatal("temporary table remained")
			}
		})
	}
}

// v0.14.3 and earlier binaries reject this version instead of misreading rows.
func TestFreshSchemaIsNotTheLegacyDocumentFormat(t *testing.T) {
	conn := openMigrationTestConn(t, filepath.Join(t.TempDir(), "fresh.db"))
	if err := applyMigrations(conn); err != nil {
		t.Fatal(err)
	}
	if connSchemaVersion(t, conn) <= 8 {
		t.Fatal("split storage must not share a legacy version")
	}
}

func TestMetadataUpgradesV013(t *testing.T) {
	conn := openMigrationTestConn(t, filepath.Join(t.TempDir(), "metadata.db"))
	if err := sqlitex.ExecuteScript(conn, metadataDDL+`
 CREATE TABLE orisun_last_published_event_position(position INTEGER);
 INSERT INTO projector_checkpoint VALUES('id', 'projection', 11, 10);
 PRAGMA user_version=1;`, nil); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := applyMetadataMigrations(conn); err != nil {
			t.Fatal(err)
		}
	}
	if connSchemaVersion(t, conn) != metadataSchemaVersion {
		t.Fatal("version not upgraded")
	}
	if err := sqlitex.ExecuteTransient(conn, "SELECT commit_position, prepare_position FROM projector_checkpoint", &sqlitex.ExecOptions{ResultFunc: func(stmt *sqlite.Stmt) error {
		if stmt.ColumnInt64(0) != 11 || stmt.ColumnInt64(1) != 10 {
			t.Fatal("projector cursor changed")
		}
		return nil
	}}); err != nil {
		t.Fatal(err)
	}
	if err := sqlitex.ExecuteTransient(conn, "SELECT count(*) FROM sqlite_schema WHERE name='orisun_last_published_event_position'", &sqlitex.ExecOptions{ResultFunc: func(stmt *sqlite.Stmt) error {
		if stmt.ColumnInt64(0) != 0 {
			t.Fatal("publisher state remains")
		}
		return nil
	}}); err != nil {
		t.Fatal(err)
	}
}

// v10EventIndexesDDL is how versions 9 and 10 indexed the log.
const v10EventIndexesDDL = `
CREATE INDEX idx_event_position ON orisun_es_event(transaction_id);
CREATE INDEX idx_event_type_order ON orisun_es_event(event_type, transaction_id, global_id);
`

// v9EventDDL is the v0.15.0 split schema (event version 9), which still kept a
// caller-supplied event_id column.
var v9EventDDL = `
CREATE TABLE orisun_es_write (
 write_id INTEGER PRIMARY KEY,
 consistency TEXT NOT NULL CHECK (json_valid(consistency) AND json_type(consistency) = 'array')
);
CREATE TABLE orisun_es_event (
 global_id INTEGER PRIMARY KEY,
 transaction_id INTEGER NOT NULL,
 write_id INTEGER REFERENCES orisun_es_write(write_id),
 event_id TEXT NOT NULL,
 event_type TEXT NOT NULL,
 date_created TEXT NOT NULL,
 metadata TEXT CHECK (metadata IS NULL OR json_valid(metadata)),
 data TEXT NOT NULL CHECK (json_valid(data) AND json_type(data) = 'object')
);
` + v10EventIndexesDDL + `
CREATE TABLE orisun_boundary_index_metadata (
    name         TEXT PRIMARY KEY,
    fields       TEXT NOT NULL CHECK (json_valid(fields)),
    conditions   TEXT NOT NULL DEFAULT '[]' CHECK (json_valid(conditions)),
    combinator   TEXT NOT NULL DEFAULT 'AND',
    date_created TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')),
    date_updated TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now'))
);
INSERT INTO orisun_es_write VALUES(10, '[{"criteria":[]}]');
INSERT INTO orisun_es_event VALUES
 (0, 1, NULL, 'b', 'Historical', '2026-10-08T00:00:00Z', 'null', '{"account":"b"}'),
 (10, 11, 10, 'a', 'Created', '2026-10-09T00:00:00Z', '{"source":"api"}', '{"account":"a"}');
`

func TestStorageUpgradeDropsEventIDColumn(t *testing.T) {
	conn := openMigrationTestConn(t, filepath.Join(t.TempDir(), "v9.db"))
	execScript(t, conn, v9EventDDL+`
 CREATE INDEX custom_account ON orisun_es_event(json_extract(data, '$.account'));
 PRAGMA user_version=9;`)
	for range 2 {
		if err := applyMigrations(conn); err != nil {
			t.Fatal(err)
		}
	}
	if connSchemaVersion(t, conn) != eventSchemaVersion {
		t.Fatal("version not upgraded")
	}
	columns := strings.Join(queryStrings(t, conn, "SELECT name FROM pragma_table_info('orisun_es_event') ORDER BY cid"), ",")
	if columns != "global_id,transaction_id,write_id,event_type,date_created,metadata,data" {
		t.Fatalf("columns: %s", columns)
	}
	// Positions, write contexts, envelope values, and data survive unchanged.
	got := queryStrings(t, conn, "SELECT json_array(global_id, transaction_id, write_id, event_type, date_created, metadata) || data FROM orisun_es_event WHERE event_type NOT LIKE '$%' ORDER BY global_id")
	want := []string{
		`[0,1,null,"Historical","2026-10-08T00:00:00Z","null"]{"account":"b"}`,
		`[10,11,10,"Created","2026-10-09T00:00:00Z","{\"source\":\"api\"}"]{"account":"a"}`,
	}
	if strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Fatalf("rows:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
	indexes := strings.Join(queryStrings(t, conn, "SELECT name FROM sqlite_schema WHERE type='index' AND tbl_name='orisun_es_event' ORDER BY name"), ",")
	if indexes != "custom_account,idx_event_type_order" {
		t.Fatalf("indexes: %s", indexes)
	}
	if next, err := nextGlobalID(conn); err != nil || next != 16 {
		t.Fatalf("next global id = %d, %v; want 16", next, err)
	}
}

// An index that reads the event_id column cannot survive the upgrade. The
// upgrade refuses instead of discarding it, leaving version 9 intact.
func TestStorageUpgradeRefusesIndexOnEventID(t *testing.T) {
	conn := openMigrationTestConn(t, filepath.Join(t.TempDir(), "v9.db"))
	execScript(t, conn, v9EventDDL+`
 INSERT INTO orisun_boundary_index_metadata(name,fields,conditions,combinator) VALUES('by_event_id','[{"JsonKey":"__eventId","ValueType":"text"}]','[]','AND');
 CREATE INDEX by_event_id_idx ON orisun_es_event(event_id);
 PRAGMA user_version=9;`)
	if err := applyMigrations(conn); err == nil || !strings.Contains(err.Error(), "__eventId") {
		t.Fatalf("upgrade error = %v, want refusal naming __eventId", err)
	}
	if got := connSchemaVersion(t, conn); got != 9 {
		t.Fatalf("version changed to %d", got)
	}
	if got := queryStrings(t, conn, "SELECT event_id FROM orisun_es_event ORDER BY global_id"); strings.Join(got, ",") != "b,a" {
		t.Fatalf("event ids changed: %v", got)
	}
}

// Pre-split storage held __eventId inside documents; a managed index on it
// must also be dropped before upgrading rather than rebuilt over nothing.
func TestStorageUpgradeRefusesManagedEventIDIndexBeforeSplit(t *testing.T) {
	conn := openMigrationTestConn(t, filepath.Join(t.TempDir(), "previous.db"))
	document := `{"__eventId":"a","__eventType":"T","__commitPosition":1,"__preparePosition":1,"__writeId":null,"__dateCreated":"2026-10-09T00:00:00Z","__metadata":{}}`
	execScript(t, conn, legacyEventDDL+"INSERT INTO orisun_es_event(data) VALUES('"+document+"');"+`
 INSERT INTO orisun_boundary_index_metadata(name,fields,conditions,combinator) VALUES('typed','[{"JsonKey":"account","ValueType":"text"}]','[{"Key":"__eventId","Operator":"=","Value":"a"}]','AND');
 PRAGMA user_version=8;`)
	if err := applyMigrations(conn); err == nil || !strings.Contains(err.Error(), "__eventId") {
		t.Fatalf("upgrade error = %v, want refusal naming __eventId", err)
	}
	if got := connSchemaVersion(t, conn); got != 8 {
		t.Fatalf("version changed to %d", got)
	}
	if got := queryStrings(t, conn, "SELECT data FROM orisun_es_event"); len(got) != 1 || got[0] != document {
		t.Fatalf("document changed: %v", got)
	}
}

// v10Fixture is v0.16.0 storage: v9 without the event_id column.
func v10Fixture(t *testing.T, extra string) *sqlite.Conn {
	t.Helper()
	conn := openMigrationTestConn(t, filepath.Join(t.TempDir(), "v10.db"))
	execScript(t, conn, v9EventDDL+"ALTER TABLE orisun_es_event DROP COLUMN event_id;"+extra+"PRAGMA user_version=10;")
	return conn
}

func TestStorageUpgradeRebuildsOwnedIndexesByRowid(t *testing.T) {
	conn := v10Fixture(t, `
 INSERT INTO orisun_boundary_index_metadata(name,fields) VALUES('account','[{"JsonKey":"account","ValueType":"text"}]');
 CREATE INDEX account_idx ON orisun_es_event(json_extract(data, '$.account'), transaction_id, global_id);
 CREATE INDEX custom ON orisun_es_event(date_created, transaction_id);`)
	rows := "SELECT json_array(global_id, transaction_id, write_id, event_type, date_created, metadata) || data FROM orisun_es_event WHERE event_type NOT LIKE '$%' ORDER BY global_id"
	before := queryStrings(t, conn, rows)
	for range 2 {
		if err := applyMigrations(conn); err != nil {
			t.Fatal(err)
		}
	}
	if got := connSchemaVersion(t, conn); got != eventSchemaVersion {
		t.Fatalf("version = %d", got)
	}
	if got := queryStrings(t, conn, rows); strings.Join(got, "\n") != strings.Join(before, "\n") {
		t.Fatalf("events changed: %v", got)
	}
	ddl, _, err := buildSQLiteBoundaryIndexDDL("account", []eventstore.BoundaryIndexField{{JsonKey: "account", ValueType: "text"}}, nil, "")
	if err != nil {
		t.Fatal(err)
	}
	if stored, _, err := storedIndexDDL(conn, "account"); err != nil || stored != ddl {
		t.Fatalf("stored index %q, %v; want %q", stored, err, ddl)
	}
	got := queryStrings(t, conn, "SELECT name FROM sqlite_schema WHERE type='index' AND tbl_name='orisun_es_event' ORDER BY name")
	if strings.Join(got, ",") != "account_idx,custom,idx_event_type_order" {
		t.Fatalf("indexes: %v", got)
	}
	owned := queryStrings(t, conn, "SELECT sql FROM sqlite_schema WHERE name IN ('account_idx', 'idx_event_type_order')")
	if strings.Contains(strings.Join(owned, ";"), "transaction_id") {
		t.Fatalf("owned indexes still store positions: %v", owned)
	}
}

func TestStorageUpgradeRefusesEventsOutOfPositionOrder(t *testing.T) {
	for name, positions := range map[string]string{
		"commit decreases":         "(11, 5)",
		"commit below its event":   "(11, 10)",
		"commit decreases later":   "(11, 20), (12, 12)",
		"commit beyond next event": "(11, 13)",
	} {
		t.Run(name, func(t *testing.T) {
			rows := strings.NewReplacer("(", "(", ")", ", 'T', 'now', '{}')").Replace(positions)
			conn := v10Fixture(t, "INSERT INTO orisun_es_event(global_id, transaction_id, event_type, date_created, data) VALUES "+rows+";")
			if err := applyMigrations(conn); err == nil || !strings.Contains(err.Error(), "out of position order") {
				t.Fatalf("upgrade error = %v", err)
			}
			if got := connSchemaVersion(t, conn); got != 10 {
				t.Fatalf("version changed to %d", got)
			}
			if got := queryStrings(t, conn, "SELECT name FROM sqlite_schema WHERE name='idx_event_position'"); len(got) != 1 {
				t.Fatal("refused upgrade changed indexes")
			}
		})
	}
}

// Version 11 needs no rebuild, so the upgrade must judge the indexes it finds.
func TestStorageUpgradeRecordsIndexesAsTheyAre(t *testing.T) {
	field := func(key string) []eventstore.BoundaryIndexField {
		return []eventstore.BoundaryIndexField{{JsonKey: key, ValueType: "text"}}
	}
	built, _, err := buildSQLiteBoundaryIndexDDL("built", field("a"), nil, "")
	if err != nil {
		t.Fatal(err)
	}
	conn := openMigrationTestConn(t, filepath.Join(t.TempDir(), "v11.db"))
	execScript(t, conn, eventDDL+`
 CREATE TABLE orisun_boundary_index_metadata (name TEXT PRIMARY KEY, fields TEXT NOT NULL, conditions TEXT NOT NULL DEFAULT '[]', combinator TEXT NOT NULL DEFAULT 'AND');
 INSERT INTO orisun_boundary_index_metadata(name, fields) VALUES
  ('built', '[{"JsonKey":"a","ValueType":"text"}]'), ('changed', '[{"JsonKey":"a","ValueType":"text"}]'), ('missing', '[{"JsonKey":"a","ValueType":"text"}]');
 `+built+`; CREATE INDEX changed_idx ON orisun_es_event(metadata);
 PRAGMA user_version=11;`)
	for range 2 {
		if err := applyMigrations(conn); err != nil {
			t.Fatal(err)
		}
	}
	got := strings.Join(queryStrings(t, conn, "SELECT event_type || ' ' || json_extract(data, '$.index') FROM orisun_es_event WHERE event_type LIKE '$Index%' ORDER BY global_id"), ",")
	if want := "$IndexDefined built,$IndexReady built,$IndexDefined changed,$IndexFailed changed,$IndexDefined missing,$IndexFailed missing"; got != want {
		t.Fatalf("events %s, want %s", got, want)
	}
	names := strings.Join(queryStrings(t, conn, "SELECT name FROM sqlite_schema WHERE type='index' AND name LIKE '%_idx' ORDER BY name"), ",")
	if names != "built_idx,changed_idx" {
		t.Fatalf("indexes: %s", names)
	}
}
