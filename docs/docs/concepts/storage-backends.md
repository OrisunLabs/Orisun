---
title: Storage Backends
description: Choose between PostgreSQL and SQLite deployment profiles.
---

Orisun supports PostgreSQL and SQLite. The backend is selected
with `ORISUN_BACKEND` or by using a backend-specific binary or Docker image.

## Backend Matrix

| Backend | Use case | Multi-node | Driver |
| --- | --- | --- | --- |
| `postgres` | Production clusters, larger datasets, shared database platforms | Yes | `pgx` |
| `sqlite` | Embedded apps, edge, development, low-ops single-node production | No | `zombiezen.com/go/sqlite` |

## PostgreSQL

PostgreSQL is the clustered backend. Multiple Orisun nodes can share one database. Each node publishes NATS wake-up hints for its own commits, so nodes that share a database must also share a NATS cluster to wake each other's subscriptions promptly. Writes also take a short per-boundary advisory lock while drawing public positions and committing, which preserves commit-ordered positions across concurrent writers.

PostgreSQL stores:

- event log tables, including rules and index definitions
- per-boundary position state
- projector checkpoints
- admin state
- the rows of [views](./views)

Choose PostgreSQL when you need horizontal Orisun nodes, database-managed backup/restore, mature operational tooling, or PgBouncer integration.

The write lock is per boundary, not global. It is intentional: Command Context Consistency relies on public positions being a stable upper bound for committed events in that boundary. Split unrelated high-write domains into separate boundaries when they do not share invariants.

### PostgreSQL position metadata

`transaction_id` is Orisun's logical commit position. It is durable across PostgreSQL major upgrades and restore workflows, and is independent of PostgreSQL's internal transaction IDs, which Orisun does not store.

Do not use PostgreSQL internal transaction IDs as application cursors. Older
storage formats before `0.13.0` are rejected. See [Positions and Ordering](./positions).

## SQLite

SQLite is a complete single-node implementation, not a development-only fallback. It includes:

- event log tables, including rules and index definitions
- admin state
- projector checkpoints
- JSON criteria queries
- the same CCC save semantics as PostgreSQL

SQLite creates one event-log database file and one metadata database file per boundary in `ORISUN_SQLITE_DIR`. `{boundary}_metadata.db` stores projector checkpoints and count caches for that boundary. Keeping derived operational state out of the boundary event files prevents projector writes from contending with the event writer. A boundary with
[views](./views) also has `{boundary}.views.db`, which holds their rows and can be built again
from the log.

```bash
ORISUN_BACKEND=sqlite
ORISUN_SQLITE_DIR=/var/lib/orisun/sqlite
ORISUN_NATS_CLUSTER_ENABLED=false
```

Use `ORISUN_SQLITE_SYNCHRONOUS=FULL` for production durability. `FULL` is the
recommended setting because an acknowledged SQLite WAL commit is fsynced before
success returns. `NORMAL` is a throughput-oriented opt-out: SQLite can defer the
fsync until checkpointing, so an OS crash or power loss can lose commits that
callers already saw as successful. Choose `NORMAL` only when that durability
window is acceptable for the deployment.

SQLite is rejected at startup when NATS clustering is enabled. There must be exactly one active Orisun writer node.

Choose SQLite when a single active node is acceptable and simplicity matters. It is a production single-node backend, not a reduced local-development mode. For throughput, durability, and failover options such as boundary sharding, Litestream, and LiteFS, see [Scaling SQLite](../operations/deployment#scaling-sqlite).

## Boundary State

A boundary is a logical domain. Boundaries isolate event logs, indexes, notification subjects, and projector checkpoints. The admin boundary contains the event-sourced boundary catalog. Use the Admin `CreateBoundary` RPC for both new and existing physical storage. Active servers and embedded stores provision and install the boundary's notification relay and subscriptions without a restart.

PostgreSQL maps boundaries to schemas. `ORISUN_PG_ADMIN_SCHEMA` identifies the
admin boundary's schema:

```bash
ORISUN_PG_ADMIN_SCHEMA=admin
```

Application boundary placements are durable catalog state. New PostgreSQL
boundaries specify their schema in the command placement and do not need an
environment mapping. Existing storage must use the current format. SQLite maps
each catalogued boundary to files:

```text
/var/lib/orisun/sqlite/orders.db
/var/lib/orisun/sqlite/orders_metadata.db
/var/lib/orisun/sqlite/orisun_admin.db
/var/lib/orisun/sqlite/orisun_admin_metadata.db
```

## Migrating between backends

The public API is the same across supported backends, but storage files,
and database schemas are backend-specific. Treat a backend change as
an event replay:

1. Stop writes to the source or establish an application-level cutover point.
2. On the target deployment, call `CreateBoundary` for each new empty physical
   boundary and wait for `ACTIVE`. Use target-backend placement values.
3. Read source events in ascending position order and replay them with
   `SaveEventsV2`, preserving event types, data, and metadata. Chunk the replay within the
   target backend's transaction limits.
4. Validate event counts, representative criteria queries, indexes, and
   projectors.
5. Start consumers from target positions and move traffic. Source positions
   are not portable because the target assigns new positions.

`CreateBoundary` validates and initializes the recorded placement. It does not
copy events between backends or convert older storage formats.

Do not replay the source admin boundary as application data. Create the target
application boundaries through its own Admin service so its catalog
records placements for the target backend.
