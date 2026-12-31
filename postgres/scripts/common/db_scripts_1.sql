-- Compare JSON number tokens exactly, including values beyond float64 precision.
-- Invalid numeric targets are incomparable. Exponents do not allocate expanded
-- decimal strings.
CREATE OR REPLACE FUNCTION orisun_compare_number(a TEXT, b TEXT)
RETURNS INT LANGUAGE plpgsql IMMUTABLE STRICT AS $$
DECLARE
    tokens TEXT[] := ARRAY[a,b];
    digits TEXT[] := ARRAY['',''];
    magnitudes NUMERIC[] := ARRAY[0::NUMERIC,0::NUMERIC];
    negatives BOOLEAN[] := ARRAY[FALSE,FALSE];
    token TEXT;
    exponent_at INT;
    decimal_at INT;
    fraction_length INT;
    i INT;
    comparison INT := 0;
BEGIN
    FOR i IN 1..2 LOOP
        token := tokens[i];
        IF token !~ '^-?(0|[1-9][0-9]*)(\.[0-9]+)?([eE][+-]?[0-9]+)?$' THEN RETURN NULL; END IF;
        negatives[i] := left(token,1) = '-';
        IF negatives[i] THEN token := substring(token FROM 2); END IF;
        exponent_at := strpos(lower(token), 'e');
        IF exponent_at > 0 THEN
            magnitudes[i] := substring(token FROM exponent_at+1)::NUMERIC;
            token := left(token, exponent_at-1);
        END IF;
        decimal_at := strpos(token, '.');
        fraction_length := 0;
        IF decimal_at > 0 THEN
            fraction_length := length(token)-decimal_at;
            token := replace(token, '.', '');
        END IF;
        digits[i] := ltrim(token, '0');
        IF digits[i] = '' THEN negatives[i] := FALSE;
        ELSE magnitudes[i] := magnitudes[i] + length(digits[i])-fraction_length;
        END IF;
    END LOOP;
    IF negatives[1] <> negatives[2] THEN
        RETURN CASE WHEN negatives[1] THEN -1 ELSE 1 END;
    END IF;
    IF digits[1] = '' AND digits[2] = '' THEN RETURN 0;
    ELSIF digits[1] = '' THEN comparison := -1;
    ELSIF digits[2] = '' THEN comparison := 1;
    ELSIF magnitudes[1] < magnitudes[2] THEN comparison := -1;
    ELSIF magnitudes[1] > magnitudes[2] THEN comparison := 1;
    ELSE
        digits[1] := rpad(digits[1], greatest(length(digits[1]),length(digits[2])), '0');
        digits[2] := rpad(digits[2], length(digits[1]), '0');
        IF digits[1] COLLATE "C" < digits[2] COLLATE "C" THEN comparison := -1;
        ELSIF digits[1] COLLATE "C" > digits[2] COLLATE "C" THEN comparison := 1;
        END IF;
    END IF;
    RETURN CASE WHEN negatives[1] THEN -comparison ELSE comparison END;
END;
$$;

-- System events describe the boundary itself. Only a criterion that names their
-- type matches them. This list must equal orisun.SystemEventTypes in Go.
CREATE OR REPLACE FUNCTION orisun_system_event_types()
RETURNS TEXT LANGUAGE SQL IMMUTABLE AS $$
 SELECT '''$RuleDefined'', ''$RuleRetired'', ''$IndexDefined'', ''$IndexReady'', ''$IndexFailed'', ''$IndexDropRequested'', ''$IndexDropped'''
$$;

-- The predicate for every query that names no type. The Go compiler renders it
-- identically (criterion_sql.go).
CREATE OR REPLACE FUNCTION orisun_visible_event_sql(row_prefix TEXT DEFAULT '')
RETURNS TEXT LANGUAGE SQL IMMUTABLE SET search_path FROM CURRENT AS $$
 SELECT format('((%sevent_type) NOT IN (%s))', row_prefix, orisun_system_event_types())
$$;

-- Stored rows keep the envelope in typed columns and application fields in
-- data. Reserved criterion keys resolve to those columns. The Go CCC compiler
-- renders identically (criterion_sql.go); a parity test pins both renderers.
-- row_prefix is supplied only by the storage implementation, never a query.
DROP FUNCTION IF EXISTS orisun_criterion_sql(JSONB, TEXT);
DROP FUNCTION IF EXISTS orisun_stored_criterion_sql(JSONB, TEXT);
CREATE OR REPLACE FUNCTION orisun_stored_criterion_sql(criterion JSONB, row_prefix TEXT DEFAULT '', hide_system_events BOOLEAN DEFAULT TRUE)
RETURNS TEXT LANGUAGE plpgsql IMMUTABLE SET search_path FROM CURRENT AS $$
DECLARE
    field_key TEXT;
    field_value JSONB;
    predicates JSONB;
    predicate JSONB;
    operator_name TEXT;
    sql_operator TEXT;
    target TEXT;
    scalar_expression TEXT;
    value_expression TEXT;
    field_kind TEXT;
    parts TEXT[] := '{}';
    requires_event_type BOOLEAN := FALSE;
BEGIN
    -- Evaluate cheap equality guards before typed comparisons when PostgreSQL
    -- retains expression order.
    FOR field_key, field_value IN SELECT * FROM jsonb_each(criterion)
        ORDER BY (jsonb_typeof(value) <> 'string'), key LOOP
        IF jsonb_typeof(field_value) = 'string' THEN
            predicates := jsonb_build_array(jsonb_build_object('operator','eq','value',field_value));
        ELSIF jsonb_typeof(field_value) = 'array' AND jsonb_array_length(field_value) > 0 THEN
            predicates := field_value;
        ELSE RAISE EXCEPTION 'invalid tag predicates';
        END IF;
        field_kind := 'json';
        value_expression := NULL;
        CASE field_key
            WHEN '__eventType' THEN
                scalar_expression := format('(%sevent_type)', row_prefix); field_kind := 'string';
            WHEN '__dateCreated' THEN
                scalar_expression := format('(%sdate_created)', row_prefix); field_kind := 'string';
            WHEN '__writeId' THEN
                scalar_expression := format('(%1$stransaction_id::TEXT || '':'' || %1$swrite_id::TEXT)', row_prefix); field_kind := 'string';
            WHEN '__commitPosition' THEN
                scalar_expression := format('(%stransaction_id::TEXT)', row_prefix); field_kind := 'number';
            WHEN '__preparePosition' THEN
                scalar_expression := format('(%sglobal_id::TEXT)', row_prefix); field_kind := 'number';
            WHEN '__metadata' THEN
                scalar_expression := format('(%smetadata #>> ''{}'')', row_prefix);
                value_expression := row_prefix || 'metadata';
            ELSE
                scalar_expression := format('(%sdata ->> %L)', row_prefix, field_key);
                value_expression := format('%sdata -> %L', row_prefix, field_key);
        END CASE;
        FOR predicate IN SELECT * FROM jsonb_array_elements(predicates) LOOP
            operator_name := COALESCE(NULLIF(predicate->>'operator',''), 'eq');
            sql_operator := CASE operator_name WHEN 'eq' THEN '=' WHEN 'ne' THEN '<>'
                WHEN 'gt' THEN '>' WHEN 'gte' THEN '>=' WHEN 'lt' THEN '<' WHEN 'lte' THEN '<=' END;
            IF sql_operator IS NULL THEN RAISE EXCEPTION 'unsupported tag operator %', operator_name; END IF;
            target := predicate->>'value';
            requires_event_type := requires_event_type OR (field_key = '__eventType' AND operator_name = 'eq');
            IF operator_name IN ('eq','ne') THEN
                parts := parts || format('(%s %s %L)', scalar_expression, sql_operator, target);
            ELSIF field_kind = 'string' THEN
                parts := parts || format('(%s COLLATE "C" %s %L COLLATE "C")', scalar_expression, sql_operator, target);
            ELSIF field_kind = 'number' THEN
                parts := parts || format('(orisun_compare_number(%s, %L) %s 0)', scalar_expression, target, sql_operator);
            ELSE
                parts := parts || format(
                    '(CASE jsonb_typeof(%s) WHEN ''string'' THEN (%s COLLATE "C" %s %L COLLATE "C") WHEN ''number'' THEN (orisun_compare_number(%s, %L) %s 0) ELSE FALSE END)',
                    value_expression, scalar_expression, sql_operator, target,
                    scalar_expression, target, sql_operator);
            END IF;
        END LOOP;
    END LOOP;
    IF hide_system_events AND cardinality(parts) > 0 AND NOT requires_event_type THEN
        parts := parts || orisun_visible_event_sql(row_prefix);
    END IF;
    RETURN CASE WHEN cardinality(parts) = 0 THEN 'TRUE' ELSE '(' || array_to_string(parts, ' AND ') || ')' END;
END;
$$;

-- Canonical creation-time text: UTC, trailing fractional zeros trimmed.
CREATE OR REPLACE FUNCTION orisun_date_created(created TIMESTAMPTZ)
RETURNS TEXT LANGUAGE SQL STABLE AS $$
 SELECT regexp_replace(to_char(created AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US'), '\.?0+$', '') || 'Z'
$$;

-- The logical event document: application data plus the envelope under its
-- reserved keys. Group commit matches operator criteria against it for events
-- not yet stored; stored rows keep the envelope in typed columns instead.
-- STABLE, not IMMUTABLE: jsonb_build_object is STABLE, and PostgreSQL inlines
-- a SQL function only when its body is no more volatile than declared. An
-- IMMUTABLE declaration would plan and execute the body separately per call.
CREATE OR REPLACE FUNCTION orisun_event_document(payload JSONB, meta JSONB, tx BIGINT, gid BIGINT, wid BIGINT, created TEXT)
RETURNS JSONB LANGUAGE SQL STABLE AS $$
 SELECT payload || jsonb_build_object(
  '__commitPosition', tx, '__preparePosition', gid,
  '__writeId', CASE WHEN wid IS NULL THEN NULL ELSE tx::TEXT || ':' || wid::TEXT END,
  '__metadata', meta,
  '__dateCreated', created
 )
$$;
DROP FUNCTION IF EXISTS orisun_event_document(JSONB, JSONB, BIGINT, BIGINT, BIGINT, TIMESTAMPTZ);

-- Initialize Boundary Tables Function
--
-- Creates or maintains the PostgreSQL objects used by one logical boundary in a
-- caller-supplied schema. Boundaries are mapped to schemas by Go configuration;
-- the boundary name is used only as the table prefix inside that schema.
--
-- Parameters:
--   boundary_name (TEXT): Boundary/table prefix, validated as a PostgreSQL identifier
--   schema_name (TEXT): PostgreSQL schema where the boundary objects live
--
-- Creates or maintains:
--   <boundary>_orisun_es_event
--   <boundary>_events_count
--   <boundary>_projector_checkpoint
--
-- transaction_id is the logical commit position used by clients, projectors,
-- and publishing checkpoints. Positions are allocated in commit order by the
-- write function installed by orisun_install_write_function.

CREATE OR REPLACE FUNCTION initialize_boundary_tables(
    boundary_name TEXT,
    schema_name TEXT
) RETURNS VOID AS
$$
BEGIN
    -- Validate boundary_name as a simple PostgreSQL identifier.
    -- - Must start with letter or underscore
    -- - Can contain letters, digits, underscores
    -- - Max length 63 characters
    IF boundary_name ~ '^[^a-zA-Z_]' OR boundary_name ~ '[^a-zA-Z0-9_]' OR length(boundary_name) > 63 THEN
        RAISE EXCEPTION 'Invalid boundary name: %. Must start with letter or underscore, contain only letters/digits/underscores, and be 63 chars or less', boundary_name;
    END IF;

    EXECUTE format('CREATE TABLE IF NOT EXISTS %I.%I (
        write_id BIGINT PRIMARY KEY,
        consistency JSONB NOT NULL CHECK (jsonb_typeof(consistency) = ''array'')
    )', schema_name, boundary_name || '_orisun_es_write');
    -- The envelope lives in typed columns; data holds only application fields.
    -- Fixed-width columns lead so rows carry no alignment padding.
    EXECUTE format('CREATE TABLE IF NOT EXISTS %I.%I (
        global_id      BIGINT PRIMARY KEY,
        transaction_id BIGINT NOT NULL,
        write_id       BIGINT,
        date_created   TEXT NOT NULL,
        event_type     TEXT NOT NULL,
        metadata       JSONB,
        data           JSONB NOT NULL CHECK (jsonb_typeof(data) = ''object'')
    )', schema_name, boundary_name || '_orisun_es_event');

    -- global_id order is (transaction_id, global_id) order, so the primary key
    -- serves ordered reads and other indexes end in global_id alone.
    EXECUTE format('CREATE INDEX IF NOT EXISTS %I ON %I.%I (event_type, global_id DESC)',
                   boundary_name || '_idx_event_type_order', schema_name, boundary_name || '_orisun_es_event');

    -- Persist definitions for indexes created through Orisun's index API.
    EXECUTE format('CREATE TABLE IF NOT EXISTS %I.%I (
        name         TEXT PRIMARY KEY,
        fields       JSONB NOT NULL,
        conditions   JSONB NOT NULL DEFAULT ''[]''::JSONB,
        combinator   TEXT NOT NULL DEFAULT ''AND'',
        state        TEXT NOT NULL DEFAULT ''ready'',
        date_created TIMESTAMPTZ DEFAULT NOW() NOT NULL,
        date_updated TIMESTAMPTZ DEFAULT NOW() NOT NULL
    )', schema_name, boundary_name || '_orisun_boundary_index_metadata');

    -- Create the admin event-count cache table.
    EXECUTE format('CREATE TABLE IF NOT EXISTS %I.%I (
        id          VARCHAR(255) PRIMARY KEY,
        event_count BIGINT NOT NULL,
        created_at  TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
        updated_at  TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
    )', schema_name, boundary_name || '_events_count');

    -- Create the admin/projector checkpoint table.
    EXECUTE format('CREATE TABLE IF NOT EXISTS %I.%I (
        id               VARCHAR(255) PRIMARY KEY,
        name             VARCHAR(255) UNIQUE NOT NULL,
        commit_position  BIGINT NOT NULL,
        prepare_position BIGINT NOT NULL
    )', schema_name, boundary_name || '_projector_checkpoint');

    -- The preceding write function does not evaluate rules. Its signature
    -- differs, so replacing it would leave it callable beside the new one.
    EXECUTE format('DROP FUNCTION IF EXISTS %I.%I(JSONB, INT, INT[], INT[], INT[], BIGINT[], BIGINT[], TEXT, JSONB, JSONB, TEXT)',
                   schema_name, boundary_name || '_orisun_write_events');
    PERFORM orisun_install_write_function(schema_name, boundary_name);
END;
$$ LANGUAGE plpgsql;


-- Retire alternate write implementations when upgrading an existing schema.
DROP FUNCTION IF EXISTS insert_event_requests_v2(TEXT, TEXT, JSONB);
DROP FUNCTION IF EXISTS insert_event_requests_v3(TEXT, TEXT, JSONB, INT, INT[], INT[], INT[], BIGINT[], BIGINT[], TEXT, JSONB, JSONB, TEXT);

-- Group-commit entry point for prepared event-batch requests, one per boundary. Callers
-- compile CCC before queueing: criteria arrive deduplicated as integer IDs,
-- with each check's expected position, the literal latest-position lookup, and
-- the operator-matching query already rendered. This function only acquires
-- writer ownership, reads persisted criterion state, evaluates requests in
-- queue order against it and earlier accepted requests, and bulk-inserts.
--
-- Offsets are 1-based. request_check_offsets[r]..request_check_offsets[r+1]-1
-- are request r's checks; check_criterion_offsets[c]..check_criterion_offsets[c+1]-1
-- index check_criterion_ids for check c. Each trailing sentinel closes the
-- preceding range. equality_criteria is [[id, criterion], ...] for criteria
-- whose fields are all equality strings; criterion_shapes lists their sorted
-- key sets. latest_query and predicate_query are rendered by the storage
-- implementation from validated criteria, never taken from a client.
--
-- Rule checks are compiled from the rules whose latest event is at
-- expected_rule_gid, and the caller knows of no later rule event up to
-- verified_gid. If the log disagrees once the lock is held, the function writes
-- nothing and returns one row with code ORRCH, so the caller can reload
-- the rules and try again. Request r owns checks
-- request_rule_offsets[r]..request_rule_offsets[r+1]-1, ordered by event.
-- Check k judges the 1-based event rule_events[k]: the latest match among
-- rule_criterion_ids[rule_criterion_offsets[2k-1]..rule_criterion_offsets[2k]-1]
-- satisfies an outcome when it is also the latest match among
-- rule_criterion_ids[rule_criterion_offsets[2k]..rule_criterion_offsets[2k+1]-1].
-- rule_modes[k] rejects the request if it does (0), unless it does (1), or
-- always (2). A violation has code ORRVI and message check:transaction_id:global_id.
--
-- Each boundary gets its own copy, <boundary>_orisun_write_events, with its
-- tables, sequence, lock and channel bound as constants. The bulk insert is then
-- static SQL whose plan plpgsql caches per session, instead of a dynamic
-- statement parsed and planned on every flush while the writer lock is held.
-- initialize_boundary_tables reinstalls it, so it always matches this script.
-- Placeholders use braces, which are never valid in a boundary name.
CREATE OR REPLACE FUNCTION orisun_install_write_function(schema_name TEXT, boundary_name TEXT)
    RETURNS VOID
    LANGUAGE plpgsql
AS
$install$
DECLARE
    definition TEXT := $template$
CREATE OR REPLACE FUNCTION {{write_function}}(
    requests JSONB,
    criterion_count INT,
    request_check_offsets INT[],
    check_criterion_offsets INT[],
    check_criterion_ids INT[],
    check_expected_tx_ids BIGINT[],
    check_expected_gids BIGINT[],
    latest_query TEXT,
    equality_criteria JSONB,
    criterion_shapes JSONB,
    predicate_query TEXT,
    expected_rule_gid BIGINT,
    verified_gid BIGINT,
    request_rule_offsets INT[],
    rule_events INT[],
    rule_modes INT[],
    rule_criterion_offsets INT[],
    rule_criterion_ids INT[]
)
    RETURNS TABLE
            (
                request_index         INT,
                new_global_id         BIGINT,
                latest_transaction_id BIGINT,
                latest_global_id      BIGINT,
                error_code            TEXT,
                error_message         TEXT
            )
    LANGUAGE plpgsql
    SET search_path = {{schema}}
AS
$write$
DECLARE
    request                  JSONB;
    request_rejected         BOOLEAN;
    criterion_ids             JSONB := '{}'::JSONB;
    criterion_tx_ids          BIGINT[] := '{}'::BIGINT[];
    criterion_gids            BIGINT[] := '{}'::BIGINT[];
    shapes                    JSONB[] := '{}'::JSONB[];
    criterion_id               INT;
    expected_tx_id            BIGINT;
    expected_gid              BIGINT;
    criterion_tx_id           BIGINT;
    criterion_gid             BIGINT;
    inserted_tx_id            BIGINT;
    inserted_gid              BIGINT;
    preceding_gid             BIGINT;
    last_inserted_gid         BIGINT;
    current_index             INT;
    request_count             INT;
    check_index               INT;
    check_criterion_index     INT;
    -- Ordered provisional outcomes also form the accepted write-context plan.
    result_global_ids         BIGINT[];
    result_errors             TEXT[];
    criterion_shape           JSONB;
    request_documents         JSONB[];
    matching_record           RECORD;
    event_record              RECORD;
    event_criterion           JSONB;
    latest_record             RECORD;
    result_codes              TEXT[];
    current_rule_gid          BIGINT;
    rule_index                INT;
    rule_end                  INT;
    rule_criterion_index      INT;
    rule_tx_id                BIGINT;
    rule_gid                  BIGINT;
    outcome_gid               BIGINT;
    preceding_tx_ids          BIGINT[];
    preceding_gids            BIGINT[];
    created                   TEXT := orisun_date_created(statement_timestamp());
BEGIN
    IF requests IS NULL OR jsonb_typeof(requests) <> 'array' OR jsonb_array_length(requests) = 0 THEN
        RAISE EXCEPTION 'requests must be a non-empty JSON array';
    END IF;

    request_count := jsonb_array_length(requests);
    IF cardinality(request_check_offsets) <> request_count + 1 OR
       cardinality(check_criterion_offsets) <> cardinality(check_expected_tx_ids) + 1 OR
       cardinality(check_expected_gids) <> cardinality(check_expected_tx_ids) OR
       cardinality(request_rule_offsets) <> request_count + 1 OR
       COALESCE(cardinality(rule_events), 0) <> request_rule_offsets[request_count + 1] - 1 OR
       COALESCE(cardinality(rule_modes), 0) <> COALESCE(cardinality(rule_events), 0) OR
       cardinality(rule_criterion_offsets) <> 2 * COALESCE(cardinality(rule_events), 0) + 1 THEN
        RAISE EXCEPTION 'consistency plan does not match requests';
    END IF;
    result_global_ids := array_fill(NULL::BIGINT, ARRAY[request_count]);
    result_errors := array_fill(NULL::TEXT, ARRAY[request_count]);
    result_codes := array_fill(NULL::TEXT, ARRAY[request_count]);

    IF criterion_count > 0 THEN
        criterion_tx_ids := array_fill(-1::BIGINT, ARRAY[criterion_count]);
        criterion_gids := array_fill(-1::BIGINT, ARRAY[criterion_count]);
        -- Key equality criteria by their canonical JSONB text, so an event's
        -- projection onto a shape finds its criterion ID with one lookup.
        SELECT COALESCE(jsonb_object_agg((item -> 1)::TEXT, item -> 0), '{}'::JSONB)
        INTO criterion_ids
        FROM jsonb_array_elements(equality_criteria) AS items(item);
        SELECT COALESCE(array_agg(value), '{}'::JSONB[])
        INTO shapes
        FROM jsonb_array_elements(criterion_shapes);
    END IF;

    -- Acquire writer ownership, then read persisted criterion state. Serialize
    -- all boundary state access below, including unconditional writes. The lock
    -- remains transaction-scoped: waiting writers observe the preceding
    -- writer's committed state before deciding whether their checks pass.
    --
    -- Every position must be drawn after this lock. PostgreSQL makes a commit
    -- visible before releasing its locks, so position order is commit order
    -- and every snapshot holds a complete prefix of the boundary. Forward
    -- readers rely on this alone to never advance past an unseen event.
    PERFORM pg_advisory_xact_lock(hashtext({{lock_name}}));

    -- Continue after the highest position ever recorded. Each write row keeps
    -- its save's last position, so removing event rows alone cannot make a
    -- position that readers already passed available again.
    -- Plan this per flush: a plan cached while the table was tiny could keep
    -- scanning it sequentially as it grows.
    EXECUTE {{tail_query}} INTO inserted_gid;

    -- Only events that the caller has not verified can have changed the rules.
    -- A node that wrote last therefore skips this lookup.
    IF inserted_gid > verified_gid THEN
        EXECUTE {{rule_tail_query}} INTO current_rule_gid;
        IF current_rule_gid <> expected_rule_gid THEN
            RETURN QUERY SELECT -1, NULL::BIGINT, NULL::BIGINT, NULL::BIGINT, 'ORRCH'::TEXT, 'rules changed'::TEXT;
            RETURN;
        END IF;
    END IF;

    IF latest_query IS NOT NULL THEN
        FOR latest_record IN EXECUTE latest_query
            LOOP
                criterion_id := latest_record.criterion_id;
                criterion_tx_ids[criterion_id] := latest_record.transaction_id;
                criterion_gids[criterion_id] := latest_record.global_id;
            END LOOP;
    END IF;

    -- Execute requests in order against persisted history plus only earlier
    -- accepted requests. Rejection changes neither positions nor state.
    FOR request, current_index IN
        SELECT value, (ordinality - 1)::INT
        FROM jsonb_array_elements(requests) WITH ORDINALITY
    LOOP
        request_rejected := FALSE;
        FOR check_index IN request_check_offsets[current_index + 1]..request_check_offsets[current_index + 2] - 1 LOOP
            expected_tx_id := check_expected_tx_ids[check_index];
            expected_gid := check_expected_gids[check_index];
            criterion_tx_id := -1;
            criterion_gid := -1;
            FOR check_criterion_index IN check_criterion_offsets[check_index]..check_criterion_offsets[check_index + 1] - 1 LOOP
                criterion_id := check_criterion_ids[check_criterion_index];
                IF criterion_tx_ids[criterion_id] > criterion_tx_id OR
                   (criterion_tx_ids[criterion_id] = criterion_tx_id AND criterion_gids[criterion_id] > criterion_gid) THEN
                    criterion_tx_id := criterion_tx_ids[criterion_id];
                    criterion_gid := criterion_gids[criterion_id];
                END IF;
            END LOOP;
            IF criterion_tx_id <> expected_tx_id OR criterion_gid <> expected_gid THEN
                result_errors[current_index + 1] := format(
                    'OptimisticConcurrencyException:StreamVersionConflict: Expected (%s, %s), Actual (%s, %s)',
                    expected_tx_id, expected_gid, criterion_tx_id, criterion_gid);
                result_codes[current_index + 1] := 'P0001';
                request_rejected := TRUE;
                EXIT;
            END IF;
        END LOOP;
        IF request_rejected THEN
            CONTINUE;
        END IF;

        -- A save's events take consecutive positions in document order.
        preceding_gid := inserted_gid;
        inserted_gid := preceding_gid + jsonb_array_length(request -> 'events');
        inserted_tx_id := inserted_gid + 1;

        rule_index := request_rule_offsets[current_index + 1];
        rule_end := request_rule_offsets[current_index + 2];
        -- A rule can reject a later event after earlier ones changed the state.
        IF rule_index < rule_end THEN
            preceding_tx_ids := criterion_tx_ids;
            preceding_gids := criterion_gids;
        END IF;

        -- Project each final event document onto each distinct key shape
        -- and look up its criterion ID directly. Work scales with shapes,
        -- not the number of criteria or requests in the batch. Processing
        -- events in order leaves each criterion at its last matching event.
        IF criterion_count > 0 OR rule_index < rule_end THEN
            request_documents := '{}'::JSONB[];
            FOR event_record IN
                SELECT preceding_gid + event_ordinality AS global_id,
                       orisun_event_document(
                           (event_item -> 'data') || jsonb_build_object(
                               '__eventType', event_item ->> 'event_type'
                           ),
                           COALESCE(event_item -> 'metadata', '{}'::JSONB),
                           inserted_tx_id, preceding_gid + event_ordinality,
                           inserted_gid, created
                       ) AS document
                FROM jsonb_array_elements(request -> 'events') WITH ORDINALITY
                    AS events(event_item, event_ordinality)
                ORDER BY event_ordinality
                LOOP
                    WHILE rule_index < rule_end AND rule_events[rule_index] = event_record.global_id - preceding_gid LOOP
                        rule_tx_id := -1;
                        rule_gid := -1;
                        outcome_gid := -1;
                        FOR rule_criterion_index IN rule_criterion_offsets[2 * rule_index - 1]..rule_criterion_offsets[2 * rule_index] - 1 LOOP
                            criterion_id := rule_criterion_ids[rule_criterion_index];
                            IF criterion_gids[criterion_id] > rule_gid THEN
                                rule_tx_id := criterion_tx_ids[criterion_id];
                                rule_gid := criterion_gids[criterion_id];
                            END IF;
                        END LOOP;
                        FOR rule_criterion_index IN rule_criterion_offsets[2 * rule_index]..rule_criterion_offsets[2 * rule_index + 1] - 1 LOOP
                            outcome_gid := GREATEST(outcome_gid, criterion_gids[rule_criterion_ids[rule_criterion_index]]);
                        END LOOP;
                        request_rejected := CASE rule_modes[rule_index]
                            WHEN 0 THEN rule_gid >= 0 AND outcome_gid = rule_gid
                            WHEN 1 THEN rule_gid < 0 OR outcome_gid <> rule_gid
                            ELSE TRUE
                        END;
                        IF request_rejected THEN
                            result_errors[current_index + 1] := format('%s:%s:%s', rule_index, rule_tx_id, rule_gid);
                            result_codes[current_index + 1] := 'ORRVI';
                            EXIT;
                        END IF;
                        rule_index := rule_index + 1;
                    END LOOP;
                    EXIT WHEN request_rejected;

                    FOREACH criterion_shape IN ARRAY shapes
                        LOOP
                            -- System events match only criteria naming their type.
                            CONTINUE WHEN event_record.document ->> '__eventType' IN ({{system_event_types}})
                                AND NOT criterion_shape ? '__eventType';
                            SELECT jsonb_object_agg(key, event_record.document ->> key)
                            INTO event_criterion
                            FROM jsonb_array_elements_text(criterion_shape) AS keys(key);

                            criterion_id := (criterion_ids ->> event_criterion::TEXT)::INT;
                            IF criterion_id IS NOT NULL THEN
                                criterion_tx_ids[criterion_id] := inserted_tx_id;
                                criterion_gids[criterion_id] := event_record.global_id;
                            END IF;
                        END LOOP;
                    IF predicate_query IS NOT NULL THEN
                        request_documents := array_append(request_documents, event_record.document);
                    END IF;
                END LOOP;
            IF request_rejected THEN
                criterion_tx_ids := preceding_tx_ids;
                criterion_gids := preceding_gids;
                inserted_gid := preceding_gid;
                CONTINUE;
            END IF;
            IF predicate_query IS NOT NULL THEN
                FOR matching_record IN EXECUTE predicate_query USING request_documents,
                    ARRAY(SELECT generate_series(preceding_gid + 1, inserted_gid)) LOOP
                    criterion_tx_ids[matching_record.id] := inserted_tx_id;
                    criterion_gids[matching_record.id] := matching_record.global_id;
                END LOOP;
            END IF;
        END IF;

        last_inserted_gid := inserted_gid;
        result_global_ids[current_index + 1] := inserted_gid;
    END LOOP;

    -- Persist all accepted requests in one atomic bulk statement. Expand each
    -- request's events once: indexing into the document per event would copy the
    -- whole event list every time, making large saves quadratic.
    IF last_inserted_gid IS NOT NULL THEN
        WITH accepted AS MATERIALIZED (
                SELECT result_global_ids[ordinality] AS write_id,
                       result_global_ids[ordinality] - jsonb_array_length(document -> 'events') AS preceding_id,
                       document
                FROM jsonb_array_elements(requests) WITH ORDINALITY AS request(document, ordinality)
                WHERE result_global_ids[ordinality] IS NOT NULL
            ),
            inserted_writes AS (
                INSERT INTO {{write_table}} (write_id, consistency)
                SELECT write_id, COALESCE(document -> 'consistency', '[]'::JSONB)
                FROM accepted
            )
            INSERT INTO {{event_table}} (global_id, transaction_id, write_id, date_created, event_type, metadata, data)
            SELECT accepted.preceding_id + event.ordinality AS global_id,
                   accepted.write_id + 1,
                   accepted.write_id,
                   created,
                   event.item ->> 'event_type',
                   COALESCE(event.item -> 'metadata', '{}'::JSONB),
                   COALESCE(event.item -> 'data', '{}'::JSONB)
            FROM accepted
            CROSS JOIN LATERAL jsonb_array_elements(accepted.document -> 'events')
                WITH ORDINALITY AS event(item, ordinality)
            ORDER BY global_id;
    END IF;

    -- Expose ordered outcomes only after persistence succeeds.
    -- PostgreSQL buffers this set until the statement completes; callers must
    -- still consume the full result to observe transaction completion errors.
    RETURN QUERY
        SELECT (outcome.ordinality - 1)::INT,
               outcome.global_id,
               outcome.global_id + 1,
               outcome.global_id,
               outcome.code,
               outcome.message
        FROM unnest(result_global_ids, result_codes, result_errors) WITH ORDINALITY
            AS outcome(global_id, code, message, ordinality)
        ORDER BY outcome.ordinality;
END;
$write$
$template$;
BEGIN
    definition := replace(definition, '{{write_function}}', format('%I.%I', schema_name, boundary_name || '_orisun_write_events'));
    definition := replace(definition, '{{schema}}', quote_ident(schema_name));
    definition := replace(definition, '{{write_table}}', format('%I.%I', schema_name, boundary_name || '_orisun_es_write'));
    definition := replace(definition, '{{event_table}}', format('%I.%I', schema_name, boundary_name || '_orisun_es_event'));
    definition := replace(definition, '{{tail_query}}', quote_literal(format(
        'SELECT GREATEST((SELECT MAX(global_id) FROM %1$I.%2$I), (SELECT MAX(write_id) FROM %1$I.%3$I), -1)',
        schema_name, boundary_name || '_orisun_es_event', boundary_name || '_orisun_es_write')));
    definition := replace(definition, '{{rule_tail_query}}', quote_literal(format(
        'SELECT GREATEST((SELECT MAX(global_id) FROM %1$I.%2$I WHERE event_type = %3$L),
                         (SELECT MAX(global_id) FROM %1$I.%2$I WHERE event_type = %4$L), -1)',
        schema_name, boundary_name || '_orisun_es_event', '$RuleDefined', '$RuleRetired')));
    definition := replace(definition, '{{system_event_types}}', orisun_system_event_types());
    definition := replace(definition, '{{lock_name}}', quote_literal(schema_name || '.' || boundary_name || '::position_draw'));
    EXECUTE definition;
END;
$install$;


-- Get Matching Events Function
--
-- Reads events from a boundary event table for PostgresGetEvents.Get. The
-- criteria parameter is either NULL or {"criteria": [criterion, ...]}, matching
-- the same content-query shape used by saves: tags inside one criterion are ANDed,
-- and criteria are ORed.
--
-- Parameters:
--   boundary_name (TEXT): Boundary/table prefix
--   schema (TEXT): PostgreSQL schema containing the boundary table
--   criteria (JSONB): Optional content query wrapper
--   after_position (JSONB): Optional {"transaction_id": ..., "global_id": ...}
--   sort_dir (TEXT): Sort direction ('ASC' or 'DESC')
--   max_count (INT): Maximum number of events to return, clamped to [1, 10000]
--   hide_system_events (BOOLEAN): Exclude system events from criteria that do
--     not name their type. A caller that passes FALSE must repeat the read with
--     TRUE if it receives a system event that no criterion named.
--
-- Position filtering is inclusive: ASC reads from >= after_position and DESC
-- reads from <= after_position. Every snapshot is a stable committed prefix
-- because writers draw positions under the per-boundary lock.

-- v5 drops event_id from the result row; v4 is superseded.
DROP FUNCTION IF EXISTS get_matching_events_v4(TEXT, TEXT, JSONB, JSONB, TEXT, INT);

-- The earlier form of v5 returned system events to every query.
DROP FUNCTION IF EXISTS get_matching_events_v5(TEXT, TEXT, JSONB, JSONB, TEXT, INT);

CREATE OR REPLACE FUNCTION get_matching_events_v5(
    boundary_name TEXT,
    schema TEXT,
    criteria JSONB DEFAULT NULL,
    after_position JSONB DEFAULT NULL,
    sort_dir TEXT DEFAULT 'ASC',
    max_count INT DEFAULT 1000,
    hide_system_events BOOLEAN DEFAULT TRUE
)
    RETURNS TABLE
            (
                transaction_id BIGINT,
                global_id      BIGINT,
                event_type     TEXT,
                data           JSONB,
                metadata       JSONB,
                date_created   TIMESTAMPTZ,
                write_id       TEXT
            )
    LANGUAGE plpgsql
    STABLE
    SET search_path FROM CURRENT
AS
$$
DECLARE
    qualified_table_name TEXT;
    criteria_array       JSONB := criteria -> 'criteria';
    from_tx_id           BIGINT := (after_position ->> 'transaction_id')::BIGINT;
    from_global_id       BIGINT := (after_position ->> 'global_id')::BIGINT;
    preceding_global_id  BIGINT;
    position_sql         TEXT  := 'TRUE';
    criteria_sql         TEXT;
    crit                 JSONB;
    crit_parts           TEXT[];
    all_parts            TEXT[];
    k                    TEXT;
    v                    TEXT;
BEGIN
    IF sort_dir NOT IN ('ASC', 'DESC') THEN
        RAISE EXCEPTION 'Invalid sort direction: "%"', sort_dir;
    END IF;

    -- Build the schema-qualified boundary event table name.
    qualified_table_name := format('%I.%I_orisun_es_event', schema, boundary_name);

    -- Build the content query as an OR of criteria, where each criterion is
    -- an AND of tag predicates.
    IF criteria_array IS NOT NULL THEN
        all_parts := '{}';
        FOR crit IN SELECT jsonb_array_elements(criteria_array)
            LOOP
                IF crit <> '{}'::JSONB THEN
                    all_parts := all_parts || orisun_stored_criterion_sql(crit, '', hide_system_events);
                END IF;
            END LOOP;
        criteria_sql := CASE
                            WHEN array_length(all_parts, 1) > 0
                                THEN '(' || array_to_string(all_parts, ' OR ') || ')'
                            WHEN hide_system_events THEN orisun_visible_event_sql()
                            ELSE 'TRUE'
            END;
    ELSIF hide_system_events THEN
        criteria_sql := orisun_visible_event_sql();
    ELSE
        criteria_sql := 'TRUE';
    END IF;

    -- Translate the position into a global_id bound that every index can use.
    -- transaction_id never decreases along global_id and always exceeds it, so
    -- events at or before commit T have global_id < T. The first event at or
    -- after T follows the last one below T, which is found by stepping back
    -- from T over at most one save. The row comparison keeps the exact
    -- position semantics, including positions that match no stored event.
    IF after_position IS NOT NULL THEN
        IF sort_dir = 'ASC' THEN
            EXECUTE format(
                'SELECT global_id FROM %s WHERE global_id < $1 AND transaction_id < $1 ORDER BY global_id DESC LIMIT 1',
                qualified_table_name) INTO preceding_global_id USING from_tx_id;
            position_sql := format('global_id > %s AND (transaction_id, global_id) >= (%s, %s)',
                COALESCE(preceding_global_id, -1), from_tx_id, from_global_id);
        ELSE
            position_sql := format('global_id < %s AND (transaction_id, global_id) <= (%s, %s)',
                from_tx_id, from_tx_id, from_global_id);
        END IF;
    END IF;

    -- Use dynamic SQL because the boundary table name and criteria predicate are dynamic.
    RETURN QUERY EXECUTE format(
            $q$
        SELECT transaction_id, global_id, event_type, data, metadata, date_created::timestamptz, COALESCE(transaction_id::TEXT || ':' || write_id::TEXT, '')
        FROM %s
        WHERE
            %s AND %s
        ORDER BY global_id %s
        LIMIT %s
        $q$,
            qualified_table_name,
            criteria_sql,
            position_sql,
            sort_dir,
            LEAST(GREATEST(max_count, 1), 10000)
                         );
END;
$$;

-- get_latest_by_criteria_v3 returns the newest event matching each requested
-- criterion, all from ONE statement and therefore one PostgreSQL snapshot. The
-- Go caller computes the complete OR query's position as the maximum returned
-- event position and returns that query-level observation to the caller.
--
-- This function returns one row per matching criterion only. Criteria with no
-- matching event are omitted; the Go caller maps missing indexes back to empty
-- LatestCriterionResult entries.
-- v3 drops event_id from the result row; v2 is superseded.
DROP FUNCTION IF EXISTS get_latest_by_criteria_v2(TEXT, TEXT, JSONB);

-- The earlier form of v3 returned system events to every criterion. See
-- get_matching_events_v5 for hide_system_events.
DROP FUNCTION IF EXISTS get_latest_by_criteria_v3(TEXT, TEXT, JSONB);

CREATE OR REPLACE FUNCTION get_latest_by_criteria_v3(
    boundary_name TEXT,
    schema TEXT,
    criteria JSONB,
    hide_system_events BOOLEAN DEFAULT TRUE
)
    RETURNS TABLE
            (
                criterion_idx  INT,
                transaction_id BIGINT,
                global_id      BIGINT,
                event_type     TEXT,
                data           JSONB,
                metadata       JSONB,
                date_created   TIMESTAMPTZ,
                write_id       TEXT
            )
    LANGUAGE plpgsql
    STABLE
    SET search_path FROM CURRENT
AS
$$
DECLARE
    qualified_table_name TEXT;
    criteria_array       JSONB  := criteria -> 'criteria';
    crit                 JSONB;
    crit_parts           TEXT[];
    selects              TEXT[] := '{}';
    idx                  INT    := 0;
    k                    TEXT;
    v                    TEXT;
BEGIN
    IF criteria_array IS NULL OR jsonb_array_length(criteria_array) = 0 THEN
        RAISE EXCEPTION 'criteria cannot be empty';
    END IF;

    qualified_table_name := format('%I.%I', schema, boundary_name || '_orisun_es_event');

    FOR crit IN SELECT jsonb_array_elements(criteria_array)
        LOOP
            IF crit = '{}'::JSONB THEN
                RAISE EXCEPTION 'criterion % has no tags', idx;
            END IF;
            selects := selects || format(
                    '(SELECT %s AS criterion_idx, e.transaction_id, e.global_id, e.event_type, e.data, e.metadata, e.date_created::timestamptz, COALESCE(e.transaction_id::TEXT || '':'' || e.write_id::TEXT, '''') FROM %s e WHERE %s ORDER BY e.global_id DESC LIMIT 1)',
                    idx, qualified_table_name, orisun_stored_criterion_sql(crit, 'e.', hide_system_events));
            idx := idx + 1;
        END LOOP;

    RETURN QUERY EXECUTE array_to_string(selects, ' UNION ALL ');
END;
$$;
