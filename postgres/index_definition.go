package postgres

import (
	"context"
	"database/sql"
)

// PostgreSQL deparses both definitions, so harmless SQL spelling differences
// do not prevent adoption of an existing index. No event data is copied.
const postgresIndexDefinitionSQL = `
SELECT i.indisvalid, i.indrelid = to_regclass($2),
 jsonb_build_object(
  'unique', i.indisunique, 'exclusion', i.indisexclusion,
  'method', am.amname, 'key_count', i.indnkeyatts,
  'columns', ARRAY(SELECT pg_get_indexdef(i.indexrelid, n, false)
                   FROM generate_series(1, i.indnatts) n),
  'predicate', pg_get_expr(i.indpred, i.indrelid)
 )::text
FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid
JOIN pg_am am ON am.oid = c.relam
WHERE i.indexrelid = to_regclass($1)`

// Use PostgreSQL's own deparser for both online ownership checks and migrations.
func expectedPostgresIndexDefinition(ctx context.Context, tx *sql.Tx, expressions, predicate string) (string, error) {
	if _, err := tx.ExecContext(ctx, `CREATE TEMP TABLE orisun_index_definition (global_id BIGINT, transaction_id BIGINT, write_id BIGINT, date_created TEXT, event_type TEXT, metadata JSONB, data JSONB) ON COMMIT DROP`); err != nil {
		return "", err
	}
	defer tx.ExecContext(ctx, "DROP TABLE IF EXISTS pg_temp.orisun_index_definition")
	if _, err := tx.ExecContext(ctx, "CREATE INDEX orisun_index_definition_idx ON orisun_index_definition USING btree ("+expressions+")"+predicate); err != nil {
		return "", err
	}
	var expected string
	var ignored bool
	err := tx.QueryRowContext(ctx, postgresIndexDefinitionSQL, "pg_temp.orisun_index_definition_idx", "pg_temp.orisun_index_definition").Scan(&ignored, &ignored, &expected)
	return expected, err
}
