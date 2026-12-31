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
Core NATS hints
        |
        v
backend-draining subscriptions and projectors
```

The PostgreSQL or SQLite event log is the durable source of
truth. Core NATS carries empty boundary hints. Every subscription event is read from the backend. Process-local registries,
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
  subscription idle watchdogs publish NATS hints to recover missed signals.
- Wake-up signals improve latency; backend cursors and repeated reads provide
  recovery.

## Runtime composition

`server.Run` is the shared composition root. A backend initializer supplies
narrow implementations for saving, reading, locking, admin state, projector
checkpoints, wake-up signals, and boundary provisioning. The server then wires
those ports into:

1. embedded or caller-supplied NATS with JetStream enabled;
2. the transport-neutral EventStore core;
3. the admin boundary and boundary lifecycle slices;
4. one notification relay per locally installed boundary;
5. internal projectors and catch-up subscriptions; and
6. the gRPC transport.

The backend-specific binaries and embedding packages select the initializer.
`cmd/orisun-pg` and `embedded/postgres` do not depend on SQLite, and the
equivalent SQLite entry points remain backend-specific. The
generated protobuf messages and gRPC adapters live under `orisun/grpcapi`;
domain slices and storage packages exchange transport-neutral values.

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

Every flush writes through the boundary's own write function,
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

A flush that contains an event which [rules](./concepts/rules) apply to takes a
different route to the same write function. The worker opens a transaction and
calls `<boundary>_orisun_begin_write`, which takes the same advisory lock and
returns the events that the whole flush is expected to look up. The worker then
judges requests in Go, in queue order: retries by `id` first, then CCC
observations, then rules. Accepted requests and their facts stay in memory, where
later requests can find them, until one call to the write function stores them. A
lookup whose answer was not read ahead costs another round trip. Both functions
first check that the node's copy of the rules is current. If it is not, the flush
writes nothing, reloads the rules, and starts again.

PostgreSQL can refuse data that is valid JSON. Examples are the escape `\u0000`, a
number outside the range of `numeric`, a value that is too large for an index,
and text in a field that a numeric index covers. The refusal rolls back the whole
transaction, so the worker splits the batch in halves, each in its own
transaction, until the refused request is alone. That request returns
`INVALID_ARGUMENT`; the others are committed in queue order. One refused request
in a batch of 512 adds about ten transactions.

Any other error that aborts the statement or transaction fails every request in
it. Examples are a database constraint violation, statement cancellation due to a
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
a single-node backend, and startup rejects configurations that enable NATS
clustering with SQLite.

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

Every flush takes a transaction-scoped advisory lock before it draws any
position, and holds it until the transaction ends. PostgreSQL makes a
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

Indexes are explicit and boundary-scoped. Their definitions and state are events
in the boundary's log; no other table records them. One index controller per
boundary follows those events under a JetStream lease and makes the database
match:

1. It takes the boundary's exclusive hold, then reads the latest event for the
   index. On PostgreSQL the hold is a session advisory lock, separate from the
   write lock, so builds never block saves.
2. It creates or drops the index. PostgreSQL builds concurrently.
3. It saves the outcome with a CCC observation of the event it read. If a caller
   changed the request meanwhile, that save is rejected and the controller starts
   again from the latest event.

A process builds at most two indexes at a time. Losing the lease cancels the
build, and the next controller continues from the log.

PostgreSQL and SQLite preserve correctness without a matching user index, but a
CCC check or read may scan the boundary event table. Orisun does not create a
broad automatic GIN index.

The PostgreSQL criterion-state group-commit path builds shape-specific,
indexable predicates. Production workloads should still create indexes for the
fields used by their CCC contexts and reads. See [Indexing](./concepts/indexing)
and the [`CreateIndex` API](./api/eventstore#createindex).

## Boundary notification relays

Every node starts one relay per installed boundary and relays only its own
commits. The node that wrote the events already knows the commit finished, and
NATS reaches every other node, so relays need no lease or shared ownership.

A relay registers for its node's commit signals, emits an initial empty hint, then
forwards coalesced signals to `ORISUN_NOTIFICATIONS___<boundary>.changed.v1`. It
retains pending work during context-aware, bounded publish backoff. It has no event retriever or checkpoint dependency.
A relay never makes a successful durable write depend on NATS availability.

Both backends signal in process after a flush that accepted at least one
request. PostgreSQL also signals after a failed flush, because the commit may
have succeeded with only its reply lost. A node that stops between commit and
hint loses that hint; the subscription idle watchdog recovers it.

PostgreSQL's `NOTIFY` is deliberately not used. A notifying transaction holds a
server-wide lock through its commit, which would make independent boundaries
queue behind each other.

## Backend-driven subscriptions

A subscription validates its boundary and query, acquires its subscriber-name
lease, and registers a Core NATS listener before its initial read. Registration
is flushed with a bounded deadline; failures retry listener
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
pass. A per-subscription idle watchdog tracks the last received hint and publishes
an empty boundary hint after `ORISUN_SUBSCRIPTION_IDLE_THRESHOLD`. Receiving that
hint wakes the drain; publishing it never directly reads the backend. Initial
setup and NATS reconnect publish the same hint to request a drain. Healthy NATS is required for
live delivery. There is no periodic backend polling, timestamp handoff, or local
payload matcher.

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
| Rules, index definitions, and index state | Boundary event log | Events; physical indexes are reconciled from them |
| Projector checkpoints and projections | Selected backend | Rebuilt or resumed from durable events |
| Core NATS notification listener | Process memory | One pending hint; recovery comes from subscription backend reads |
| Active-boundary gate | Process memory | Rebuilt from activation replay before requests are admitted |
| Backend boundary registry and commit signals | Process memory | Reinstalled from the catalog on every process |
| User lookup and other hot-path caches | Process memory | Disposable accelerators; durable admin state remains authoritative |
| Wake-up notifications | Process channels and Core NATS | Ephemeral hints backed by a NATS idle watchdog |

This separation is intentional: a process may lose every local cache and
listener, or NATS may drop a hint, without losing the
durable event history or advancing a checkpoint incorrectly.

## Failure semantics

| Failure | Result |
| --- | --- |
| Any CCC observation no longer equals the latest position of its query | That request returns `ALREADY_EXISTS`; none of its events are appended |
| An event breaks a rule | That request returns `FAILED_PRECONDITION`; neither its events nor any facts are appended |
| Index build fails | `$IndexFailed` records the reason; saving `$IndexDefined` again retries |
| CCC conflict in a group flush | Only that request is rejected; later requests continue in queue order |
| SQLite request-local validation or insert failure | Its savepoint rolls back; later requests continue |
| PostgreSQL refuses the data of a request | That request returns `INVALID_ARGUMENT`; the rest of the flush is split into several transactions and committed |
| Other PostgreSQL statement failure | The transaction rolls back every accepted request in it |
| Known outer transaction rollback | No accepted request in that transaction persists |
| Caller cancellation or connection loss around commit | Outcome may be unknown; retry idempotently |
| Subscription crash before application checkpoint | Resume from the durable application checkpoint; events can be delivered again |
| Lost wake-up | The subscription idle watchdog publishes a NATS hint; receipt resumes the backend drain while NATS is healthy |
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
| `nats/` | Embedded NATS and JetStream lifecycle |
| `orisun/grpcapi/` | Generated protobuf code and domain-to-transport adapters |
| `cmd/` and `embedded/` | Executable and in-process composition roots |

Hot-path PostgreSQL SQL strings are precomputed when a boundary is installed,
and boundary lookup is a registry map read rather than per-call identifier
formatting. Go runtime CPU limits are detected through `automaxprocs`;
`GOMEMLIMIT` and `GOGC` retain their standard Go meanings. See
[Configuration](./operations/configuration) and
[Observability](./operations/observability) for operational controls.
