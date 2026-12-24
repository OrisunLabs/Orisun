---
id: internals
title: Internals
description: How Orisun composes boundaries, evaluates CCC writes, orders events, and delivers them without skips.
slug: /internals
---

This page describes the mechanisms behind Orisun's public guarantees. It is
intended for operators and contributors who need to reason about concurrency,
failure, and ownership across the PostgreSQL and SQLite
backends.

For the public contracts, start with
[Command Context Consistency](./concepts/command-context-consistency),
[Positions](./concepts/positions), [Indexing](./concepts/indexing), and
[Delivery Guarantees](./concepts/delivery-guarantees).

## The system at a glance

```text
gRPC or embedded API
        |
        v
transport adapter + EventStore core
        |
        v
active-boundary gate + backend-neutral ports
        |
        +----------------------+
        |                      |
        v                      v
durable backend log      boundary catalog in
and checkpoints          the admin boundary
        |                      |
        v                      v
boundary signal relay    provisioning + local
        |                 runtime installation
        v
commit hints
        |
        v
backend-draining subscriptions and projectors
```

The PostgreSQL or SQLite event log is the durable source of
truth. Empty hints wake subscriptions: in memory on a single node, over Core NATS
in a cluster. Every subscription event is read from the backend. Process-local registries,
activation gates, listeners, and caches are rebuilt or repopulated state; they
must not be required to recover durable data.

Several invariants shape the implementation:

- A CCC check and its append are one atomic backend operation.
- An active boundary is defined by the durable catalog, then installed into
  each process before that process accepts requests for it.
- Positions are totally ordered within a boundary. Their encoding is
  backend-specific and should be treated as opaque.
- Each subscription reads a stable committed prefix and delivers matching events
  in ascending position order through one reader.
- Delivery is at least once. Applications persist their own successful progress;
  subscription idle watchdogs recover missed signals.
- Wake-up signals improve latency; backend cursors and repeated reads provide
  recovery.

## Runtime composition

`server.Run` is the shared composition root. Each entry point gives it two
initializers. The backend initializer supplies narrow implementations for
saving, reading, admin state, projector checkpoints, commit signals, and
boundary provisioning. The coordination initializer supplies an
`orisun.Coordinator`, which carries subscriber leases, commit hints, and admin
messages between processes. The server then wires those ports into:

1. the coordinator: in-memory for a single node, or NATS with JetStream for a
   cluster;
2. the transport-neutral EventStore core;
3. the admin boundary and boundary lifecycle slices;
4. one notification relay per locally installed boundary;
5. internal projectors and catch-up subscriptions; and
6. the gRPC transport.

The backend-specific binaries and embedding packages select the initializer.
No PostgreSQL entry point depends on SQLite, or the reverse. The
generated protobuf messages and gRPC adapters live under `orisun/grpcapi`;
domain slices and storage packages exchange transport-neutral values.

A coordinator never carries events or delivery progress. Only `nats/`,
`cmd/orisun-pg-cluster`, `embedded/postgrescluster`, and the all-backends
development binary depend on NATS. The event store core, the storage backends, and
the server runtime depend on the interface alone, and CI enforces this.

### Database claim

A coordinator cannot see servers outside its own reach, so PostgreSQL itself
refuses a second single-node server or a mix of topologies. The PostgreSQL runtime
makes this claim itself, so every way of composing a server includes it. Before
migrations run, it opens a dedicated connection, begins a transaction, and takes a
transaction-level advisory lock: exclusive for a single node, shared for a cluster
node. The transaction stays open for the life of the server. Holding the lock in a
transaction instead of a session keeps it on one server connection behind a
transaction-mode pooler, and a `READ COMMITTED` transaction holds no snapshot
between statements.

Subscriber leases are valid only while the claim is held. Losing the connection
cancels them, and no new lease is granted until the claim is regained. Saves do not
depend on the claim, because the per-boundary writer lock already orders them across
processes.

## Boundaries are catalog-driven

A boundary is both a durable logical definition and a locally installed
runtime resource. Creation deliberately separates those two concerns.

### Creation and activation

1. `CreateBoundary` validates the immutable placement and appends one
   `BoundaryCreated` event to the admin boundary using CCC.
2. The request returns the event-rebuilt definition in `PROVISIONING`.
   Physical DDL, files, or key ranges are not created in the RPC transaction.
3. Every server establishes the same exclusive `boundary-provisioning`
   catch-up subscription. Its distributed subscription lease elects one active
   provisioning controller.
4. That controller validates and initializes storage. Notification
   subjects require no provisioning. It then appends either `BoundaryActivated` or
   `BoundaryProvisioningFailed`.
5. Every process also owns a uniquely named runtime subscription. On an
   activation event it installs the boundary into that process's backend
   registry and signal provider, starts the local notification relay and
   dynamic projectors, and only then opens the local request gate.
6. `ListBoundaries` and `GetBoundary` rebuild catalog state from the durable
   lifecycle events.

Provisioning and installation are idempotent because either can be retried
after a crash or partial attempt. A replacement controller replays the catalog
while holding the same subscription lease. Active definitions are initialized and installed locally at startup; notifications
require no stream provisioning.

Startup replays activation state before gRPC is exposed. Live subscription
gaps cause another replay. A boundary may therefore be durably `ACTIVE` before
a particular process has completed its local installation; that process
continues to reject application requests for the boundary until installation
finishes.

Unknown, provisioning, failed, and not-yet-installed boundaries fail at the
active-boundary gate before the storage adapter is called. Application
boundaries come only from the catalog; there is no independent startup
boundary list.

### Physical placement

| Backend | Boundary placement |
| --- | --- |
| PostgreSQL | A catalog placement selects a schema; boundary tables and functions are prefixed within it. |
| SQLite | A boundary maps to its event database and metadata database files. |

The admin boundary is bootstrapped so it can contain the catalog that activates
all other boundaries. Existing storage must use the current or supported `0.13.0` schema. Startup
upgrades `0.13.0`, rejects older formats, and installs active placements from
catalog definitions.

## `SaveEventsV2`: one contract, two concurrency models

Before invoking a backend, the EventStore core validates the request, converts
events into an immutable prepared batch, and checks the local active-boundary
gate.

Each consistency observation owns one complete OR query and one position. The
backend finds the latest event matching every observation's query and compares
its complete position with the observation position. A missing match is the
empty position. If any comparison differs, Orisun returns `ALREADY_EXISTS`
and writes none of that request's events. An empty observation list is an
unconditional append.

The check and append must remain atomic. Performing the query first and the
insert in a later transaction would allow a conflicting event to commit
between them.

| Backend | Save execution | Boundary-wide serialization |
| --- | --- | --- |
| PostgreSQL | Per-boundary in-process group-commit queue; one SQL transaction per flush | A transaction-scoped PostgreSQL advisory lock orders all writers across processes |
| SQLite | Per-boundary in-process group-commit queue; one `BEGIN IMMEDIATE` transaction per flush | SQLite's single writer for the boundary file |

### PostgreSQL group commit

Concurrent requests enter a bounded queue for their boundary. A worker drains
an opportunistic batch, excluding requests whose contexts were already
cancelled, and executes the remaining requests through one database call and
one outer transaction. The flush uses its own timeout context so cancellation
of one caller cannot interrupt unrelated requests in the same batch.

Every flush calls the boundary's own write function,
`<boundary>_orisun_write_events`, including batches of one, unconditional
writes, and all CCC query shapes. Boundary initialization installs it from one
template with the boundary's tables and lock
bound as constants, so its bulk insert is static SQL whose plan PostgreSQL
caches per session. Only the rendered CCC queries remain dynamic. The function takes a
transaction-scoped advisory lock keyed by schema and boundary, held from the
CCC state read and position draw through commit. This orders writers across
processes.

Each request is validated and its consistency queries compiled in the caller's
goroutine, before it is queued. Malformed requests receive individual errors and
never participate in criterion state or position allocation. Compilation renders
each criterion's literal SQL predicate once, so the per-flush work left for the
serialized writer is merging plans.

The flush worker deduplicates criteria across the batch and passes the SQL
function integer criterion IDs, expected positions, and the rendered queries.
Under the lock, the function resolves each criterion's latest persisted position
with literal predicates and `ORDER BY ... LIMIT 1`, then evaluates requests in
queue order. Accepted requests
project their final event documents onto each distinct criterion key shape and
look up matching equality criterion IDs directly. Non-equality predicates are
evaluated against each accepted document. This retains the same comparisons for
stored events and earlier events in the flush. Events advance criterion
state in order, so later requests observe earlier accepted writes, including
queries on store-owned envelope fields. A CCC conflict rejects only that request.
Accepted events and their write contexts are bulk-inserted together.

An error that aborts the PostgreSQL statement or transaction rolls back all
writes in that SQL batch. Examples include a database constraint violation, a
failed numeric cast in an index expression, statement cancellation due to a
timeout, a deadlock, or an unexpected exception from a database function. These
errors differ from a CCC conflict, which rejects only the affected request with
`ALREADY_EXISTS`, and invalid requests caught by Go validation, which are excluded
before the SQL batch executes.

A client-side error does not always prove rollback. If the connection drops
while PostgreSQL commits, the client may not know whether the batch committed.

Group-commit settings control batching and waiting time; they do not select a
different persistence implementation.

### SQLite group commit

SQLite uses the same queue-per-boundary shape, but executes directly on the
boundary's single write connection. One opportunistically drained flush owns a
`BEGIN IMMEDIATE` transaction. Every request, including unconditional writes
and batches of one, uses the same queue-ordered check and insert implementation
inside a savepoint:

- an accepted request remains visible to later CCC checks in queue order;
- a CCC or validation failure rolls back only that request and consumes no
  positions; and
- a failure to begin, read the end of the log, or commit the outer transaction
  fails the whole flush.

Each CCC observation is an OR of AND criteria. Redundant criteria are removed
(`A OR (A AND B)` is equivalent to `A`). Each remaining criterion uses its own
literal, ordered `LIMIT 1` lookup, allowing a matching partial or expression
index to find the latest event without sorting the combined matching history.
The highest position across those lookups is
compared with the observation's expected position.

The transaction reads the highest position in the event and write tables once and
continues from it, advancing its local cursor only after a request's savepoint
succeeds. There is no stored sequence. Removing event rows alone does not free
their positions; removing the newest row from both tables would. Each event's stored envelope is constructed
once, after its positions are assigned, preserving application JSON numbers.

The event log and metadata use separate databases for each boundary. SQLite is
a single-node backend, and startup rejects clustering settings.

### Cancellation and unknown outcomes

Cancellation before a queued request is included in a flush excludes it.
Cancellation after inclusion has the same ambiguity as cancelling any database
write during commit: the caller can stop waiting while the transaction still
commits. A connection failure at commit can also leave the result unknown.
Retries should therefore follow the guidance in
[Idempotency and Retry](./patterns/idempotency-and-retry).

## Positions and stable-prefix reads

The public position is the lexicographically ordered pair
`(commit_position, prepare_position)`. It is a boundary-local ordering token,
not a portable database sequence.

| Backend | Position construction |
| --- | --- |
| PostgreSQL | Each flush continues `global_id` from the highest position in its event and write tables while holding the boundary lock. Each accepted request receives a logical `transaction_id` one above its last `global_id`, even when several requests share one physical group-commit transaction. |
| SQLite | Each flush continues `global_id` from the highest position in its event and write tables while the single writer holds the transaction. Each accepted request receives a logical `transaction_id` equal to its last `global_id`. |

### Why PostgreSQL reads are stable

The boundary write function takes a transaction-scoped advisory lock before it
draws any position, and holds it until the transaction ends. PostgreSQL makes a
commit visible to new snapshots before it releases that transaction's locks, so
the next writer cannot draw a position until the previous commit is visible.
Position order is therefore commit order, and every snapshot contains a
complete prefix of the boundary. A rolled-back flush allocates nothing, and no
event ever appears later at a position a reader has passed. Allocation continues
after the highest position in either the event or the write table, so removing
event rows alone does not free their positions. Removing the newest row from both
tables would.

`transaction_id` never decreases along `global_id`, so ordering by `global_id`
alone is full position order, on both backends. Both therefore read the log
through the primary key. PostgreSQL ends every other index in `global_id` alone;
SQLite does so implicitly, because `global_id` is the rowid. A read position is
translated to a `global_id` bound, with the full pair comparison retained as a
filter so that positions matching no stored event behave the same.

Subscriptions depend on this ordering. It also means unrelated open
transactions, including writes to other boundaries, never delay delivery.
Inserting events by any path other than the write function breaks the
guarantee.

### Read batches

Backend reads return packed, contiguous event batches with value positions and
timestamps. Internal subscriptions and projectors can consume those values
without constructing a protobuf object graph for every row. The gRPC adapter
materializes generated response objects only at the transport boundary.

The gRPC API rejects counts outside 1–10,000; embedded backend reads default
a zero count to 1,000 and clamp larger counts to 10,000. Forward reads are
inclusive. Internal drainers discard only the first row equal to their cursor
and advance from the last successfully delivered position.

## Content-query indexes

Indexes are explicit, boundary-scoped resources managed through the EventStore
index API:

- PostgreSQL creates targeted JSON expression indexes concurrently and records
  their definitions in boundary metadata.
- SQLite creates targeted expression indexes in the boundary event database
  and records their definitions in metadata.


PostgreSQL and SQLite preserve correctness without a matching user index, but a
CCC check or read may scan the boundary event table. Orisun does not create a
broad automatic GIN index.

The PostgreSQL criterion-state group-commit path builds shape-specific,
indexable predicates. Production workloads should still create indexes for the
fields used by their CCC contexts and reads. See [Indexing](./concepts/indexing)
and the [`CreateIndex` API](./api/eventstore#createindex).

## Boundary notification relays

Every node starts one relay per installed boundary and relays only its own
commits. The node that wrote the events already knows the commit finished, and the
coordinator reaches every subscription, so relays need no lease or shared ownership.

A relay registers for its node's commit signals, emits an initial empty hint, then
forwards coalesced signals to the coordinator. The in-memory coordinator wakes
local subscriptions directly; the NATS coordinator publishes to
`ORISUN_NOTIFICATIONS___<boundary>.changed.v1`. The relay
retains pending work during context-aware, bounded publish backoff. It has no event retriever or checkpoint dependency.
A relay never makes a successful durable write depend on the coordinator.

Both backends signal in process after a flush that accepted at least one
request. PostgreSQL also signals after a failed flush, because the commit may
have succeeded with only its reply lost. A node that stops between commit and
hint loses that hint; the subscription idle watchdog recovers it.

PostgreSQL's `NOTIFY` is deliberately not used. A notifying transaction holds a
server-wide lock through its commit, which would make independent boundaries
queue behind each other.

## Backend-driven subscriptions

A subscription validates its boundary and query, acquires its subscriber-name
lease, and registers for hints before its initial read. Registration itself wakes
the subscription, which starts that read. The in-memory coordinator grants a name
to a replacement only after the previous holder has stopped its handler.

The NATS coordinator registers a Core NATS listener. Registration is flushed with a bounded deadline; failures retry listener
registration with bounded backoff. Hints record no event progress. NATS restores
listeners on reconnect. After registration and every reconnect, publish a
boundary hint; only receiving it wakes the backend drain.

One reader owns the event cursor and all handler calls. It passes the complete
query to the backend and requests inclusive ascending batches of 100. Only the
first row equal to the cursor is discarded; every remaining position must
strictly advance. The entire batch is validated before delivering any prefix.
The initial omitted-position lookup selects one latest match descending, then
switches permanently to ascending reads. An empty initial result leaves a nil
cursor for subsequent ascending reads.

The cursor advances only after a successful handler call. A failed handler or
backend read cannot advance past an undelivered event. Lease and active-boundary
checks run before reads and deliveries. Cancellation stops notification
reception, the idle watchdog timer, listener cleanup, and the lease.

A capacity-one channel records pending wake-ups. The reader consumes a wake-up
before its read, so a hint arriving during a drain remains pending for another
pass. A per-subscription idle watchdog tracks the last received hint and wakes the
drain after `ORISUN_SUBSCRIPTION_IDLE_THRESHOLD`. Both coordinators need it: a
PostgreSQL commit whose connection was lost signals before anyone knows whether, or
when, that commit becomes visible. The NATS watchdog publishes an empty hint and
wakes only on its receipt, as do initial setup and reconnect, so a cluster needs
healthy NATS for live delivery. There is no timestamp handoff or local payload
matcher.

Handlers receive transport-neutral events synchronously and provide
backpressure. A successful gRPC send is not an application transaction
acknowledgement. Consumers persist their own checkpoint after durable side
effects and deduplicate replay after reconnecting or crashing. This remains
at-least-once delivery.

## Durable and disposable state

| State | Durable home | Scope and recovery |
| --- | --- | --- |
| Events | Selected backend | Source of truth, partitioned by boundary |
| Boundary catalog | Admin boundary event log | Replayed to recover lifecycle state |
| Index definitions and build state | Selected backend | Boundary-scoped; physical indexes are reconciled from it |
| Projector checkpoints and projections | Selected backend | Rebuilt or resumed from durable events |
| Commit hint listener | Process memory | One pending hint; recovery comes from subscription backend reads |
| Active-boundary gate | Process memory | Rebuilt from activation replay before requests are admitted |
| Backend boundary registry and commit signals | Process memory | Reinstalled from the catalog on every process |
| User lookup and other hot-path caches | Process memory | Disposable accelerators; durable admin state remains authoritative |
| Wake-up notifications | Process channels, and Core NATS in a cluster | Ephemeral hints backed by an idle watchdog |

This separation is intentional: a process may lose every local cache and
listener, or drop a hint, without losing the
durable event history or advancing a checkpoint incorrectly.

## Failure semantics

| Failure | Result |
| --- | --- |
| Any CCC observation no longer equals the latest position of its query | That request returns `ALREADY_EXISTS`; none of its events are appended |
| CCC conflict in a group flush | Only that request is rejected; later requests continue in queue order |
| SQLite request-local validation or insert failure | Its savepoint rolls back; later requests continue |
| PostgreSQL SQL statement failure | The outer transaction rolls back every accepted request in that flush |
| Known outer transaction rollback | No accepted request in that transaction persists |
| Caller cancellation or connection loss around commit | Outcome may be unknown; retry idempotently |
| Subscription crash before application checkpoint | Resume from the durable application checkpoint; events can be delivered again |
| Lost wake-up | The subscription idle watchdog resumes the backend drain; in a cluster, once NATS is healthy |
| PostgreSQL database claim lost | Subscriptions end and health fails until the claim is regained; saves stay consistent |
| Node stops between commit and hint | Events are durable; the subscription idle watchdog triggers their delivery |
| Process-local registry or cache loss | Startup replay and backend reads rebuild disposable state |
| Unknown or non-active boundary | Rejected before the request reaches backend storage |

## Package map

| Package | Responsibility |
| --- | --- |
| `server/` | Backend-neutral runtime composition, lifecycle wiring, projectors, and gRPC hosting |
| `orisun/` | EventStore core, reads, subscriptions, notification relays, locks, and public domain values |
| `boundary/` and `admin/slices/` | Event-backed catalog model and use-case slices |
| `postgres/` | PostgreSQL storage, group commit, migrations, indexing, checkpoints, and notifications |
| `sqlite/` | SQLite storage, group commit, per-boundary files, indexing, checkpoints, and signals |
| `local/` | In-memory coordinator for a single node |
| `nats/` | NATS coordinator for clusters, and the embedded NATS lifecycle |
| `orisun/grpcapi/` | Generated protobuf code and domain-to-transport adapters |
| `cmd/` and `embedded/` | Executable and in-process composition roots |

Hot-path PostgreSQL SQL strings are precomputed when a boundary is installed,
and boundary lookup is a registry map read rather than per-call identifier
formatting. Go runtime CPU limits are detected through `automaxprocs`;
`GOMEMLIMIT` and `GOGC` retain their standard Go meanings. See
[Configuration](./operations/configuration) and
[Observability](./operations/observability) for operational controls.
