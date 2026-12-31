# Admin gRPC API Documentation

The Admin gRPC service manages the boundary catalog and reports event counts. This page covers `GetEventCount` and the EventStore index methods. Orisun does not authenticate requests; see [Security](docs/docs/operations/security.md).

## Available Methods

### GetEventCount

Returns the total number of events in a specific boundary.

**Request:**
```bash
grpcurl \
  -d '{"boundary": "orisun_test_1"}' \
  localhost:5005 orisun.Admin/GetEventCount
```

**Request Fields:**
- `boundary` (string, required): Boundary name to count events for

**Response:**
```json
{
  "count": 15000
}
```

**Example:**
```bash
# Count events in a boundary
grpcurl \
  -d '{"boundary":"orisun_test_1"}' \
  localhost:5005 orisun.Admin/GetEventCount

# Count admin events
grpcurl \
  -d '{"boundary":"orisun_admin"}' \
  localhost:5005 orisun.Admin/GetEventCount
```

---

### Index Management

Index management moved out of the Admin service. Use `orisun.EventStore/CreateIndex`
and `orisun.EventStore/DropIndex` with admin credentials.

Creates a btree index on JSONB data fields for improved query performance. Indexes are created
concurrently and can be partial (filtered) or composite.

**Request:**
```bash
grpcurl -d @ localhost:5005 orisun.EventStore/CreateIndex <<EOF
{
  "boundary": "orders",
  "name": "user_id",
  "fields": [
    {"json_key": "user_id", "value_type": "TEXT"}
  ]
}
EOF
```

**Request Fields:**
- `boundary` (string, required): Boundary name to create the index on
- `name` (string, required): Index name (will be prefixed as `{boundary}_{name}_idx`)
- `fields` (array of IndexField, required): Fields to include in the index
  - `json_key` (string): Key path in the JSONB data column
  - `value_type` (ValueType): Data type - TEXT, NUMERIC, BOOLEAN, or TIMESTAMPTZ
- `conditions` (array of IndexCondition, optional): Partial index filter conditions
  - `key` (string): JSONB key to filter on
  - `operator` (string): Comparison operator (=, >, <, >=, <=)
  - `value` (string): Value to compare against
- `condition_combinator` (ConditionCombinator): How to combine conditions - AND or OR (default: AND)

**Response:**
```json
{}
```

**Value Types:**
- `TEXT` (0): String values
- `NUMERIC` (1): Numeric values
- `BOOLEAN` (2): Boolean values
- `TIMESTAMPTZ` (3): Timestamp with timezone

**Examples:**

**Simple index on a text field:**
```bash
grpcurl \
  -d '{"boundary":"orders","name":"user_id","fields":[{"json_key":"user_id","value_type":"TEXT"}]}' \
  localhost:5005 orisun.EventStore/CreateIndex
```

**Composite index on multiple fields:**
```bash
grpcurl \
  -d '{
    "boundary": "orders",
    "name": "category_priority",
    "fields": [
      {"json_key": "category", "value_type": "TEXT"},
      {"json_key": "priority", "value_type": "TEXT"}
    ]
  }' \
  localhost:5005 orisun.EventStore/CreateIndex
```

**Partial index (only index specific event types):**
```bash
grpcurl \
  -d '{
    "boundary": "orders",
    "name": "placed_amount",
    "fields": [{"json_key": "amount", "value_type": "NUMERIC"}],
    "conditions": [{"key": "eventType", "operator": "=", "value": "OrderPlaced"}],
    "condition_combinator": "AND"
  }' \
  localhost:5005 orisun.EventStore/CreateIndex
```

**Error Cases:**
- `INVALID_ARGUMENT`: Missing required fields, invalid index name
- `INVALID_ARGUMENT`: Invalid operator or combinator
- `NOT_FOUND`: Unknown boundary

**Notes:**
- Indexes are created with `CONCURRENTLY`, allowing continued database operations
- Index names are automatically prefixed: `{boundary}_{name}_idx`
- Use descriptive names to identify the indexed fields
- Partial indexes are more efficient for filtering specific event subsets

---

### DropIndex

Drops an existing index created via CreateIndex.

**Request:**
```bash
grpcurl \
  -d '{"boundary": "orders", "name": "user_id"}' \
  localhost:5005 orisun.EventStore/DropIndex
```

**Request Fields:**
- `boundary` (string, required): Boundary name where the index exists
- `name` (string, required): Index name (without the `{boundary}_` prefix or `_idx` suffix)

**Response:**
```json
{}
```

**Example:**
```bash
# Drop the user_id index from orders boundary
grpcurl \
  -d '{"boundary":"orders","name":"user_id"}' \
  localhost:5005 orisun.EventStore/DropIndex
```

**Error Cases:**
- `INVALID_ARGUMENT`: Missing required fields
- `NOT_FOUND`: Unknown boundary or index doesn't exist

**Notes:**
- Indexes are dropped with `CONCURRENTLY`, allowing continued database operations
- If the index doesn't exist, the operation succeeds silently (IF EXISTS)

---

## Common Workflows

### Monitoring System Statistics

```bash
# Get event count per boundary
grpcurl \
  -d '{"boundary":"orisun_test_1"}' \
  localhost:5005 orisun.Admin/GetEventCount

grpcurl \
  -d '{"boundary":"orisun_admin"}' \
  localhost:5005 orisun.Admin/GetEventCount
```

---

## Error Handling

All Admin API methods follow gRPC status codes:

- `OK`: Operation succeeded
- `INVALID_ARGUMENT`: Missing or invalid required fields
- `NOT_FOUND`: Resource doesn't exist
- `INTERNAL`: Server error (check logs)
