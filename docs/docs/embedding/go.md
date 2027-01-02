---
title: Go Embedding
description: Run Orisun directly inside a Go service.
---

Go services can embed Orisun directly instead of running the gRPC server as a separate process.

This guide describes the selected documentation version. `v0.13.0` already
supports `SaveEventsV2`; notification simplification and backend removal are
changes after that release. For **Next**, build against the exact source revision
you intend to run:

```bash
go get 'github.com/OrisunLabs/Orisun@<revision>'
```

For production, pin the exact release version that contains the APIs you use
instead of leaving a branch selector in `go.mod`. The `v0.13.0` release supports `SaveEventsV2`.

Startup upgrades storage from `0.13.0`. Older formats are rejected;
see the [storage upgrade policy](../operations/upgrading-event-envelope).

Backend-specific embedding packages keep deployments explicit:

- `embedded/postgres` imports the PostgreSQL backend.
- `embedded/sqlite` imports the SQLite backend.
- Neither package needs the unused backend.

Use embedding when Orisun should be part of your service process. Use the standalone server when you want a separate operational boundary and language-agnostic gRPC access.

## PostgreSQL Embedding

```go
import (
	"context"

	embeddedpg "github.com/OrisunLabs/Orisun/embedded/postgres"
	"github.com/OrisunLabs/Orisun/config"
	"github.com/OrisunLabs/Orisun/logging"
)

func start(ctx context.Context) (*embeddedpg.Store, error) {
	cfg := config.InitializeConfig()
	cfg.Backend.Type = "postgres"
	logger := logging.InitializeDefaultLogger(cfg.Logging)
	return embeddedpg.Start(ctx, cfg, logger)
}
```

By default, embedded stores start embedded NATS JetStream in the same process.
Use the store's NATS handles when your host process wants direct access without connecting to a NATS URL:

```go
nc := store.NATSConnection()
js := store.JetStream()
```

To use an existing JetStream-enabled NATS server instead:

```go
store, err := embeddedpg.Start(
	ctx,
	cfg,
	logger,
	embeddedpg.WithNATSURL("nats://localhost:4222"),
)
```

If your service already owns a NATS connection or JetStream handle, pass it directly:

```go
store, err := embeddedpg.Start(ctx, cfg, logger, embeddedpg.WithNATSConnection(conn))
store, err = embeddedpg.Start(ctx, cfg, logger, embeddedpg.WithJetStream(js))
```

## SQLite Embedding

```go
import (
	"context"

	embeddedsqlite "github.com/OrisunLabs/Orisun/embedded/sqlite"
	"github.com/OrisunLabs/Orisun/config"
	"github.com/OrisunLabs/Orisun/logging"
)

func start(ctx context.Context) (*embeddedsqlite.Store, error) {
	cfg := config.InitializeConfig()
	cfg.Backend.Type = "sqlite"
	cfg.Nats.Cluster.Enabled = false
	logger := logging.InitializeDefaultLogger(cfg.Logging)
	return embeddedsqlite.Start(ctx, cfg, logger)
}
```

SQLite embedding supports the same NATS options:

```go
store, err := embeddedsqlite.Start(
	ctx,
	cfg,
	logger,
	embeddedsqlite.WithNATSURL("nats://localhost:4222"),
)
```

SQLite remains single-node only. Keep `cfg.Nats.Cluster.Enabled = false`.

One store at a time can use a SQLite directory. While it runs, `Start` returns
`ErrDirectoryInUse` from `github.com/OrisunLabs/Orisun/sqlite` for any other
store on that directory, in this process or another. An application that runs
several worker processes needs one process that owns the store, or the PostgreSQL
backend. After `Close` returns, the directory can be opened again.

## Supplying the clock

Orisun sets each stored event's date. Rules read it as `__dateCreated`. By default
it is the system time on SQLite and the database's time on PostgreSQL. To use your
application's clock instead, for example to create sample data with dates in the
past, pass it at startup:

```go
store, err := embeddedsqlite.Start(ctx, cfg, logger, embeddedsqlite.WithClock(clock.Now))
```

`embeddedpg.WithClock` does the same for PostgreSQL. The clock dates all events,
including those Orisun saves itself. Saves call it concurrently. Leases and
timeouts keep using the system time.

Events are ordered by position, not by date, so a clock that moves backwards does
not reorder them. If several processes write to one PostgreSQL database, give them
all the same clock.

## Embedded boundary management

The examples below use:

```go
import (
	"context"
	"fmt"
	"time"

	boundarymodel "github.com/OrisunLabs/Orisun/boundary"
)
```

Use `CreateBoundary` when the embedded runtime should create the physical
storage:

```go
created, err := store.CreateBoundary(ctx, boundarymodel.Definition{
	Name:        "orders",
	Description: "Order lifecycle events",
	Placement: boundarymodel.Placement{
		Backend:   "sqlite",
		Namespace: "orders",
	},
})
if err != nil {
	return err
}
_ = created // the initial status is PROVISIONING
```

For PostgreSQL use backend `postgres` and a schema namespace. SQLite requires the
namespace to equal the boundary name.

Creation is asynchronous because the method first emits a durable definition
event. Poll `GetBoundary` before using the boundary:

```go
for {
	boundary, err := store.GetBoundary(ctx, "orders")
	if err != nil {
		return err
	}
	switch boundary.Status {
	case boundarymodel.StatusActive:
		// Shared provisioning completed; the local runtime may still be installing.
		// Retry a brief BOUNDARY_NOT_ACTIVE error from event operations.
		goto ready
	case boundarymodel.StatusFailed:
		// Provisioning is retried automatically; expose the current cause.
		return fmt.Errorf("provision orders: %s", boundary.LastError)
	}
	if err := sleepContext(ctx, 100*time.Millisecond); err != nil {
		return err
	}
}

ready:
```

Here `sleepContext` is any context-aware delay used by the host application.
Avoid an unbounded `time.Sleep` loop during shutdown.

```go
func sleepContext(ctx context.Context, delay time.Duration) error {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
```

Use `CreateBoundary` to attach restored storage in the current format:

```go
existing, err := store.CreateBoundary(ctx, boundarymodel.Definition{
	Name:        "orders",
	Description:          "Existing order event log",
	Placement: boundarymodel.Placement{
		Backend:   "postgres",
		Namespace: "orders",
	},
})
if err != nil {
	return err
}
_ = existing // wait for ACTIVE
```

The definition is returned as `PROVISIONING`; the provisioner opens the
existing storage, validates the storage format, and then activates it.
Duplicate create commands return an already-exists error because every
successful command must produce exactly one definition event.

Inspect the complete event-rebuilt catalog with:

```go
boundaries, err := store.ListBoundaries(ctx)
if err != nil {
	return err
}
boundary, err := store.GetBoundary(ctx, "orders")
if err != nil {
	return err
}
use(boundaries, boundary)
```

At startup, embedded stores replay catalog definitions into the local runtime.
PostgreSQL uses `ORISUN_PG_ADMIN_SCHEMA` only to locate the admin boundary;
application schema placements come from the catalog. SQLite
also installs application boundaries only from catalog definitions.

Startup upgrades storage from `0.13.0` without rewriting event
documents. Older formats are rejected; historical boundary mappings are not imported.

## Query

`Query` covers every read: pages, the latest match of each criterion, and
subscriptions. The calls in the following sections are narrower forms of it.

```go
import coreeventstore "github.com/OrisunLabs/Orisun/eventstore"

query := coreeventstore.Query{Criteria: []coreeventstore.Criterion{{
	Tags: []coreeventstore.Tag{{Key: "orderId", Value: "o-1"}},
}}}
observed := coreeventstore.NotExistsPosition()
err := store.Query(ctx, coreeventstore.QueryRequest{
	Boundary: "orders",
	Query:    query,
}, func(ctx context.Context, response coreeventstore.QueryResponse) error {
	switch {
	case response.Event != nil:
		return apply(*response.Event)
	case response.ContextPosition != nil:
		observed = *response.ContextPosition
	}
	return nil
})
```

| Request field | Meaning |
| --- | --- |
| `Query` | Criteria to match. None selects every application event. |
| `AfterPosition` | Exclusive start. A descending read continues with the events before it. |
| `Direction` | Ascending by default. |
| `Limit` | Maximum number of events. `0` reads every match. |
| `LatestPerCriterion` | Only the newest match of each criterion, from one snapshot. |
| `Follow` | Keep delivering new events until `ctx` ends. |
| `SubscriberName` | With `Follow`, allow one follower with this name at a time. |

The handler runs for one response at a time, and an error from it ends the query.
Exactly one field of each response is set:

- `Event` is one matching event.
- `Latest` is the result for one criterion, in request order, with a `Found` flag.
- `ContextPosition` is the newest matching position. It arrives after every
  existing match. Use it with the same criteria as the observation of the next
  save. It is left out when `Limit` ended the read, or when a descending read
  started at a position, because the handler has then not seen every match.

`Follow` works in ascending order only and cannot be combined with `Limit` or
`LatestPerCriterion`. It delivers existing events first, then `ContextPosition`,
then new events. Delivery is at least once across restarts: store the position of
the last event you handled, and pass it as `AfterPosition`.

## Reading a view

`Query` also reads the rows of a [view](../concepts/views). This reads the 20 newest
accounts of a customer, and how many accounts there are:

```go
byOpening := []coreeventstore.ViewOrder{{Field: "opened_on", Descending: true}}
err := store.Query(ctx, coreeventstore.QueryRequest{
	Boundary: "bank",
	Query: coreeventstore.Query{Criteria: []coreeventstore.Criterion{{
		Tags: []coreeventstore.Tag{{Key: "customer", Value: "c-1"}},
	}}},
	Limit: 20,
	View: &coreeventstore.ViewRead{
		Name:    "accounts",
		OrderBy: byOpening,
		Reached: &saved,
		Totals:  []coreeventstore.ViewTotal{{Sum: "balance"}},
	},
}, func(ctx context.Context, response coreeventstore.QueryResponse) error {
	switch {
	case response.Row != nil:
		return show(response.Row.Data)
	case response.Total != nil:
		return showTotal(response.Total.Count, response.Total.Sum)
	}
	return nil
})
```

`Query` selects rows by their fields, as it selects events, and `Limit` bounds them. The
other fields of `QueryRequest` cannot be used with `View`.

| Field of `View` | Meaning |
| --- | --- |
| `Name` | The view to read. |
| `OrderBy` | The order of the rows. Equal rows follow the key. |
| `AfterRow` | Continue after the row with this `Cursor`. `OrderBy` must have the same fields. |
| `Reached` | Wait until the rows include every event up to this position, such as the one that a save returned. |
| `Totals` | Counts and sums over every row that `Query` selects, whatever `Limit` is. |

- For the page before a row, pass its cursor as `AfterRow` and turn every direction in
  `OrderBy` around. The rows then arrive in the opposite order.
- Each total can select among the rows with its own `Query`. `Sum` adds up a field
  exactly, and `By` gives one total for each value of a field.
- Rows come first, then totals, then a `ContextPosition`, which is the last event that
  the rows include. All are from one snapshot.
- Numbers order by value, and text by its characters. Decimals in text are text: they
  can be added up, but `"10"` comes before `"9"`.
- An [index of the view](../concepts/views#parts-of-a-view) makes selecting and ordering
  fast. Without one, a read goes through every row.

| Status | Meaning |
| --- | --- |
| `NOT_FOUND` | No such view is defined. |
| `UNAVAILABLE` | The view is being built for the first time. |
| `FAILED_PRECONDITION` | The view [has stopped](../concepts/views#when-a-view-stops), or a field to add up holds something other than numbers. |
| `INVALID_ARGUMENT` | The request combines fields that do not fit together. |

## Reading events in-process

Embedded reads skip protobuf materialization. `GetEvents` returns a packed `ReadEventBatch` whose events carry scalar `CommitPosition` and `PreparePosition` fields and a `time.Time` `DateCreated`:

```go
batch, err := store.GetEvents(ctx, &orisun.GetEventsRequest{
	Boundary: "orders",
	Count:    100,
})
if err != nil {
	return err
}
for _, e := range batch {
	process(e.EventType, e.Data, e.CommitPosition, e.PreparePosition)
}
```

Embedded backend reads default `Count: 0` to 1,000 and clamp counts to 10,000.
`FromPosition` is inclusive; for larger reads request at least two rows, discard
only the first row equal to the previous cursor, and continue from the last
returned position. See [paging](../concepts/positions#positions-and-paging).

For carried-state command contexts, `GetLatestByCriteria` takes a `LatestByCriteriaQuery` and returns a `LatestByCriteriaBatch`. Matches align positionally with the input criteria and expose a `Found` flag:

```go
latest, err := store.GetLatestByCriteria(ctx, orisun.LatestByCriteriaQuery{
	Boundary: "orders",
	Criteria: []orisun.ReadCriterion{
		{Tags: []orisun.ReadTag{
			{Key: "__eventType", Value: "OrderPlaced"},
			{Key: "orderId", Value: "o-1"},
		}},
	},
})
if err != nil {
	return err
}
if latest.Matches[0].Found {
	decideFrom(latest.Matches[0].Event)
}
```

For the next `SaveEventsV2`, construct one `ConsistencyObservation` from the same complete query and a `Position` containing `latest.ContextCommitPosition` and `latest.ContextPreparePosition`. The position belongs to the whole OR query:

```go
_, err = store.SaveEventsV2(
	ctx,
	[]orisun.EventWithMapTags{{
		EventType: "OrderConfirmed",
		Data: map[string]any{
			"orderId": "o-1",
		},
		Metadata: map[string]any{},
	}},
	"orders",
	[]*orisun.ConsistencyObservation{{
		Query: &orisun.Query{Criteria: []*orisun.Criterion{{
			Tags: []*orisun.Tag{
				{Key: "__eventType", Value: "OrderPlaced"},
				{Key: "orderId", Value: "o-1"},
			},
		}}},
		Position: &orisun.Position{
			CommitPosition:  latest.ContextCommitPosition,
			PreparePosition: latest.ContextPreparePosition,
		},
	}},
)
```

Supply more observations when the command performed more independent complete
reads. Pass `nil` as the final argument only for a deliberately unconditional
append.

The public gRPC API uses generated protobuf request and response types. These
packed read types apply only to in-process callers.

## Embedded Subscriptions

Embedded subscriptions use the transport-neutral `eventstore` model and an
ordered callback. They do not expose a protobuf event stream:

```go
import (
	"context"

	coreeventstore "github.com/OrisunLabs/Orisun/eventstore"
)

after := coreeventstore.BeginningPosition()
err := store.SubscribeToEvents(
	ctx,
	coreeventstore.SubscribeRequest{
		Boundary:       "orders",
		SubscriberName: "orders-projection",
		AfterPosition:  &after,
	},
	func(ctx context.Context, event coreeventstore.ReadEvent) error {
		return project(ctx, event)
	},
)
```

The callback runs synchronously and receives events in subscription order.
Returning `nil` advances delivery to the next event. Returning an error stops
the subscription and propagates the error to `SubscribeToEvents`; canceling the
context also stops the subscription. Keep the callback bounded, or deliberately
use it to apply backpressure while updating a projection and its checkpoint.

## Embedded Index Management

Embedded stores expose boundary index management directly. `CreateBoundaryIndex`
saves a `$IndexDefined` event and waits until the index is ready; see
[Indexes are events](../concepts/indexing#indexes-are-events).

```go
err := store.CreateBoundaryIndex(
	ctx,
	"orders",
	"customer_id",
	[]orisun.BoundaryIndexField{
		{JsonKey: "customer_id", ValueType: "text"},
	},
	nil,
	orisun.IndexCombinatorAND,
)
```

## Dry-Run a Rule

A [rule](../concepts/rules) is an event that Orisun enforces on every later save
to the same boundary. This one allows a username to be registered only once:

```go
rule := map[string]any{
	"rule": "username-registered-once",
	"on":   "UserRegistered",
	"find": map[string]any{
		"earlier": []any{map[string]any{
			"__eventType": "UserRegistered",
			"username":    map[string]any{"$": "event.username"},
		}},
	},
	"require": []any{map[string]any{
		"username is free": map[string]any{
			"$not": map[string]any{"$equal": []any{
				map[string]any{"$": "earlier.username"},
				map[string]any{"$": "event.username"},
			}},
		},
	}},
}
```

`DryRunRule` reports how the rule would have judged the events already in the
boundary. It saves nothing and does not block writers:

```go
definition, err := json.Marshal(rule)
if err != nil {
	return err
}
result, err := store.DryRunRule(ctx, "users", string(definition), 10)
if err != nil {
	return err
}
```

- `Evaluated` and `Rejected` count the events that the rule judges and the ones
  that break it.
- `Violations` holds the earliest rejected events with their positions and
  reasons, up to the limit, which is `10` here.
- `UnseenFields` lists fields that the rule reads but that no judged event had.
  Check them for spelling mistakes: a missing field equals nothing, so a `$not`
  around it always holds.
- `MissingIndexes` lists the fields of each index that the rule needs. Create
  them with `CreateBoundaryIndex` before enabling the rule; otherwise saves
  that the rule judges can scan the boundary's history.

A dry run judges each event against the log as it stood when that event was saved.
It does not add the facts that the rule would have recorded.
Facts are checked against their [event types](../concepts/event-types), but the stored
events are not.
If the rule calls [functions](../concepts/rule-expressions#functions), they must
already be saved.

A dry run reads every event that can affect the result, so run it on demand and
not on a request path. On PostgreSQL it judges events as JSONB stores them: only
the last of repeated fields remains, and `1e2` reads as `100`.

Existing violations do not prevent you from enabling the rule, because rules
never judge events that are already saved. To enable it, save it:

```go
_, err = store.SaveEventsV2(ctx, []orisun.EventWithMapTags{
	{EventType: "$RuleDefined", Data: rule},
}, "users", nil)
```

## Preview views and reactions

`PreviewView` builds a proposed [view](../concepts/views) from the whole log, without
saving it or serving it to readers:

```go
preview, err := store.PreviewView(ctx, "bank", viewDefinition, 10)
if err != nil {
	return err
}
```

- `Rows` holds the first rows in order of their key, up to the limit in the last argument, or 100
  if it is 0. `Count` is the number of all rows.
- `Failure` names the event that would stop the view, and why.
- `MissingIndexes` lists the fields of each event index that its lookups need. Create them
  with `CreateBoundaryIndex` first. Without them, building the view can take very long.
  The list is filled even if `ctx` ends before the rows are built.

`PreviewReaction` shows what a proposed [reaction](../concepts/reactions) would save now.
It saves nothing. The view that the reaction follows must be defined. If the reaction saves to
another boundary, that one must be active, with rules that can answer the request:

```go
preview, err := store.PreviewReaction(ctx, "bank", reactionDefinition, 10)
if err != nil {
	return err
}
```

- `Requests` holds the first requests. `Problem` is set if a row does not give one. Rules
  have not judged these requests, so some may still be refused.
- `Due` is the number of rows that are due now, and `Later` that of the others.

Both return `Definitions`, an observation of every definition in the boundary. Save with it
to adopt exactly what you previewed. If a definition has changed meanwhile, the save is
refused with `ALREADY_EXISTS`, and you can preview again:

```go
_, err = store.SaveEventsV2(ctx, []orisun.EventWithMapTags{
	{EventType: "$ReactionDefined", Data: reaction},
}, "bank", []*orisun.ConsistencyObservation{preview.Definitions})
```

The observation does not cover other events, so the rows can have changed since the
preview.

## Capabilities

Embedded stores expose the same high-level behavior as the server:

- save events
- query events, once or continuously
- read views
- create and import boundaries
- list and inspect boundary lifecycle state
- create and drop boundary indexes
- dry-run rules against existing events
- preview views and reactions
- deliver ordered events from durable backend reads

## Shutdown

Call the store's close method during service shutdown so database pools, NATS resources, and background loops can stop cleanly. Orisun closes NATS resources it creates, but it does not close caller-owned connections or JetStream handles passed with `WithNATSConnection` or `WithJetStream`.
