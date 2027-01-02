---
title: Store API
description: Save, query, and subscribe to events, and manage indexes, from Go.
---

`embedded/sqlite` and `embedded/postgres` each return a `*Store`. Both have the
same methods, listed here. [Boundaries](./admin) covers the methods that create
and inspect boundaries.

| Method | Purpose |
| --- | --- |
| [`SaveEventsV2`](#saveeventsv2) | Append events atomically, checking every observation. |
| [`SaveEvents`](#saveevents) | The same for a command that made one read. |
| [`GetEvents`](#getevents) | Read a page of events. |
| [`GetLatestByCriteria`](#getlatestbycriteria) | Read the latest event for each criterion from one snapshot. |
| [`SubscribeToEvents`](#subscribetoevents) | Replay and then follow events in order. |
| [`GetWriteContext`](#getwritecontext) | Read the observations recorded with a save. |
| [`CreateBoundaryIndex`](#createindex) and related | Manage indexes. |
| [`EnableOpenTelemetryMetrics`](../operations/observability) | Record write metrics. |

Examples use these packages:

```go
import (
	"github.com/OrisunLabs/Orisun/eventstore" // positions, subscriptions, error codes
	"github.com/OrisunLabs/Orisun/orisun"     // events, queries, indexes
)
```

A boundary must be active in this process before you use it. Otherwise these
methods return `CodeFailedPrecondition`. See [Boundaries](./admin#boundary-lifecycle).

## Event shape

`orisun.EventWithMapTags` is an event to save:

| Field | Meaning |
| --- | --- |
| `EventType` | The kind of event, such as `OrderPlaced`. Required. |
| `Data` | A JSON object: a map, a struct, or JSON text. Queries match its top-level keys. |
| `Metadata` | A JSON object for tracing and other non-domain values. Optional. |

`orisun.ReadEvent` is a committed event. `Data` and `Metadata` are JSON text, and
it adds `CommitPosition`, `PreparePosition`, `DateCreated`, and `WriteId`.
Subscriptions deliver `eventstore.ReadEvent`, which holds the same values with the
pair in a `Position` field.

An event's identity within its boundary is its position. `WriteId` identifies the
save that recorded it. There is no separate event ID: put domain identifiers such
as `orderId` in `Data`, where queries and indexes can use them.

:::note
Queries and index definitions can use these reserved fields like any other key:

| Field | Value |
| --- | --- |
| `__eventType` | Event type |
| `__commitPosition` | Commit position, as an integer |
| `__preparePosition` | Prepare position, as an integer |
| `__writeId` | ID of the save that committed the event |
| `__dateCreated` | Creation time, in UTC RFC 3339 format |
| `__metadata` | The metadata JSON value |

Top-level `Data` keys that begin with `__` are reserved for Orisun, including names
not in use yet. A save that contains one is rejected. Nested objects and
`Metadata` may use such keys. Returned `Data` never contains them.
:::

## SaveEventsV2

```go
SaveEventsV2(ctx, events, boundary, observations) (*orisun.Position, error)
```

Appends one or more events to one boundary atomically and returns the position of
the last one. Orisun checks every observation in the same transaction before it
inserts anything. If one is stale, no event is saved and the error has
`CodeAlreadyExists`.

There is no transaction across boundaries. Events that must commit together belong
in one call.

### Unconditional append

Pass `nil` observations when the command did not read any events, for example when
ingesting data:

```go
position, err := store.SaveEventsV2(ctx, []orisun.EventWithMapTags{{
	EventType: "OrderPlaced",
	Data:      map[string]any{"customer_id": "c-1", "amount": 45},
	Metadata:  map[string]any{"source": "checkout"},
}}, "orders", nil)
```

### Save with an observation

An observation pairs a complete query with the latest position that matched it:

```go
_, err := store.SaveEventsV2(ctx, events, "orders", []*orisun.ConsistencyObservation{{
	Query: &orisun.Query{Criteria: []*orisun.Criterion{{
		Tags: []*orisun.Tag{{Key: "customer_id", Value: "c-1"}},
	}}},
	Position: &orisun.Position{
		CommitPosition:  latest.ContextCommitPosition,
		PreparePosition: latest.ContextPreparePosition,
	},
}})
```

Tags inside a criterion are combined with **AND**. Criteria inside a query are
combined with **OR**. The position belongs to the whole query.

- Take the position from [`GetLatestByCriteria`](#getlatestbycriteria), or from a
  [complete `GetEvents` read](#use-getevents-as-a-command-context). The position
  returned by another save, or the newest position in the boundary, is not a
  substitute.
- Use `orisun.NotExistsPosition()` when the query matched nothing.
- If the command made several separate reads, pass one observation for each. They
  are all checked together.

The [Tutorial](../tutorial) shows the full read, decide, save, and retry loop.

### Handling consistency conflicts

```go
if eventstore.CodeOf(err) == eventstore.CodeAlreadyExists {
	// Something this command read has changed. Read again and decide again.
}
```

A conflict is an expected result of concurrency. Do not resend the same save with
a newer position; the decision behind it may no longer be valid.

### Validation and limits

A save is rejected before it reaches storage when:

- there are no events, or `Data` is not a JSON object or contains a reserved key;
- an observation has no query or no position;
- a query has no criteria, a criterion has no tags, or a tag has no key;
- a position is neither exactly `{-1, -1}` nor a pair of non-negative values;
- a tag uses an unknown operator, or one criterion requires two different values
  for the same key; or
- two observations give different positions for the same query.

Repeated tags, criteria, and observations are merged. One save may carry at most
1,024 observations, 4,096 criteria, and 16,384 tags.

## SaveEvents

`SaveEvents` takes one position and one query instead of a list:

```go
position, err := store.SaveEvents(ctx, events, "orders", &expected, query)
```

It is shorthand for `SaveEventsV2` with one observation. A `nil` position with a
query means the query matched nothing. A `nil` query makes the save unconditional.

## Tag comparison operators

A tag has a `Key`, a `Value`, and an optional `Operator`:

| Operator | Match |
| --- | --- |
| `eq`, or empty | Equal to the value |
| `ne` | Different from the value |
| `gt`, `gte` | Greater than; greater than or equal to |
| `lt`, `lte` | Less than; less than or equal to |

`Value` is always text. Equality compares text, so the number `10` and the string
`"10"` both match `"10"`. A missing field or JSON null never matches, including
with `ne`.

Ordered comparisons depend on the stored JSON type:

- Numbers compare numerically, without floating-point rounding. A value that is
  not a number does not match a numeric field.
- Strings compare in UTF-8 byte order, so the string `"10"` is less than `"2"`.
- Booleans, arrays, objects, and null do not support ordered comparison.

For example, this criterion selects amounts from 10 up to but not including 20:

```go
&orisun.Criterion{Tags: []*orisun.Tag{
	{Key: "amount", Operator: "gte", Value: "10"},
	{Key: "amount", Operator: "lt", Value: "20"},
}}
```

Operators work the same way in reads, subscriptions, and consistency checks.
Numeric ranges cannot use an index directly, so combine them with an indexed
equality tag.

## GetEvents

```go
events, err := store.GetEvents(ctx, &orisun.GetEventsRequest{
	Boundary:  "orders",
	Count:     100,
	Direction: orisun.Direction_ASC,
	Query: &orisun.Query{Criteria: []*orisun.Criterion{{
		Tags: []*orisun.Tag{{Key: "customer_id", Value: "c-1"}},
	}}},
})
for _, event := range events {
	fmt.Println(event.EventType, event.Data)
}
```

Omit `Query` to read every event. Omit `FromPosition` to start at the beginning
when ascending, or at the latest match when descending.

`Count` defaults to 1,000 when zero. Values above 10,000 are reduced to 10,000.

### Paging through a boundary

`FromPosition` is **inclusive** in both directions. To read forward:

1. Start without a position and request between 2 and 10,000 events.
2. On later pages, discard the first event if its position equals the cursor.
3. Process the rest in order, and use the last returned position as the next
   cursor. Do not change either part of it.
4. Stop when a page returns fewer events than you requested, counting the one you
   discarded.

Each page is its own snapshot. To keep following a boundary, use a subscription
instead.

### Use `GetEvents` as a command context

Use it when a decision needs history rather than only the latest events. Read the
complete query, then observe that same query at the greatest position returned, or
at `orisun.NotExistsPosition()` if nothing matched. A partial page is not a
complete context.

## GetLatestByCriteria

Returns the latest event for each criterion, all from **one snapshot**:

```go
latest, err := store.GetLatestByCriteria(ctx, orisun.LatestByCriteriaQuery{
	Boundary: "orders",
	Criteria: []orisun.ReadCriterion{
		{Tags: []orisun.ReadTag{
			{Key: "__eventType", Value: "OrderPlaced"},
			{Key: "orderId", Value: "o-1"},
		}},
		{Tags: []orisun.ReadTag{{Key: "scopes.orderId", Value: "o-1"}}},
	},
})
if err != nil {
	return err
}
if latest.Matches[0].Found {
	decideFrom(latest.Matches[0].Event)
}
```

`Matches` lines up with `Criteria`. `ContextCommitPosition` and
`ContextPreparePosition` are the greatest position found, or `{-1, -1}` when
nothing matched. To observe this read, pair that position with a query holding all
of the same criteria.

This suits events that carry their resulting state, such as `balanceAfter`: a
command then needs only the latest event rather than the history.

## SubscribeToEvents

```go
after := eventstore.BeginningPosition()
err := store.SubscribeToEvents(ctx, eventstore.SubscribeRequest{
	Boundary:       "orders",
	SubscriberName: "placed-orders",
	AfterPosition:  &after,
	Query: eventstore.Query{Criteria: []eventstore.Criterion{{
		Tags: []eventstore.Tag{{Key: "__eventType", Value: "OrderPlaced"}},
	}}},
}, func(ctx context.Context, event eventstore.ReadEvent) error {
	return project(ctx, event)
})
```

The call blocks. It delivers matching events one at a time in position order,
first from history and then as they commit. Returning an error stops the
subscription, and `SubscribeToEvents` then returns an error with `CodeInternal`
that includes its message. Canceling the context also stops it. Save
`event.Position` together with your own changes, and pass it as `AfterPosition`
after a restart.

- `AfterPosition` is exclusive. `BeginningPosition()` replays everything.
- With `nil`, the subscription first delivers the latest matching event, then new
  ones.
- Only one subscription at a time may use a given subscriber name in a boundary.
  Another gets `CodeAlreadyExists`. If a process dies, its name becomes free after
  the 15-second lease expires. Use different names for consumers that should run
  at the same time.

See [Delivery Guarantees](../concepts/delivery-guarantees).

## GetWriteContext

Orisun records the observations checked by every save. Read them back with the
`WriteId` of any event from that save:

```go
recorded, err := store.GetWriteContext(ctx, &orisun.GetWriteContextRequest{
	Boundary: "orders",
	WriteId:  event.WriteId,
})
```

`recorded.Consistency` has the same shape that `SaveEventsV2` accepts, with
duplicates removed. An empty list means the save was unconditional. An unknown ID
returns `CodeNotFound`, and a malformed one returns `CodeInvalidArgument`. Events
saved before Orisun recorded contexts have an empty `WriteId`.

## CreateIndex

```go
err := store.CreateBoundaryIndex(ctx, "orders", "placed_customer",
	[]orisun.BoundaryIndexField{{JsonKey: "customer_id", ValueType: "text"}},
	[]orisun.BoundaryIndexCondition{{Key: "__eventType", Operator: "=", Value: "OrderPlaced"}},
	orisun.IndexCombinatorAND,
)
```

Pass `nil` conditions to index every event. Repeating the same definition does
nothing. Reusing a name for a different definition returns `CodeAlreadyExists`;
drop the old index first.

`ValueType` is `text`, `numeric`, `boolean`, or `timestamptz`. Use `text` for
equality queries. See [Indexing](../concepts/indexing) for composite and partial
indexes.

## ListIndexes and GetIndex

```go
indexes, err := store.ListBoundaryIndexes(ctx, "orders")
index, err := store.GetBoundaryIndex(ctx, "orders", "placed_customer")
```

Each result has its fields, conditions, combinator, and a `State` of `building` or
`ready`. `GetBoundaryIndex` returns `CodeNotFound` for an unknown name.

## DropIndex

```go
err := store.DropBoundaryIndex(ctx, "orders", "placed_customer")
```

Dropping an index that does not exist succeeds.

## Error codes

`eventstore.CodeOf(err)` classifies an error and looks through wrapped errors:

| Code | Meaning |
| --- | --- |
| `CodeAlreadyExists` | An observation is stale, or a name is already used by another boundary, index, or running subscription. |
| `CodeFailedPrecondition` | The boundary is unknown or not active in this process yet. |
| `CodeInvalidArgument` | The request is malformed: for example, no events, an event without a type, or `Data` or `Metadata` that is not a JSON object. |
| `CodeNotFound` | No such boundary, index, or write context. |
| `CodeUnavailable` | The store is shutting down. |
| `CodeInternal` | Storage failed. |
| `CodeUnknown` | The error has no Orisun code. |

If a save fails for a reason other than a rejection, such as a lost database
connection, it may still have committed. See
[Idempotency & Retry](../patterns/idempotency-and-retry).
