---
title: Deployment
description: Run an application with an embedded SQLite or PostgreSQL store, in one process or several.
---

Orisun is part of your application, so you deploy it by deploying your
application. This page covers what the store adds: data to keep, one process or
several, and how to scale.

Whatever the platform:

- keep `ORISUN_SQLITE_DIR` on persistent local storage when using SQLite
- keep `ORISUN_NATS_STORE_DIR` on persistent storage
- keep the cluster port private if you cluster embedded NATS; see [Security](./security)
- give the process time to call `Close` before it is killed

## One process with SQLite

SQLite is the simplest production setup. It needs no separate database.

- Run exactly one process against the files. During a deployment, stop the old
  process before the new one starts. `Start` fails while another store uses the
  directory, but it cannot detect a server from `0.18.0` or earlier.
- Back up every `{boundary}.db` and `{boundary}_metadata.db` file, using a backup
  that is consistent across each pair.
- Treat the admin boundary files as mandatory: they record which boundaries exist.
  Without them, call `CreateBoundary` for each restored boundary before using it.

## Scaling SQLite

SQLite has no clustered mode, but a single boundary file goes further than most workloads need, and Orisun's boundary model gives you a sharding path before you have to change backends. Scale in this order.

### 1. Vertical headroom first

Each boundary file already runs WAL mode with a CPU-based read pool (overridable with `ORISUN_SQLITE_READ_POOL_SIZE`) and a single serialized writer. The [published benchmarks](./benchmarks.mdx#sqlite-results) reached tens of
thousands of events per second on their stated machine and workload; those
historical measurements are not a capacity guarantee for this release. Before adding infrastructure:

- batch writes, because the per-transaction cost dominates the per-event cost
- keep `ORISUN_SQLITE_DIR` on local NVMe, never on NFS or other network filesystems (file locking is unreliable there)
- raise the open-file limit and give the machine enough memory for the page cache

The per-boundary write ceiling is fundamental: one writer per file, and subscription reads require stable position order per boundary. This same per-boundary ordering ceiling exists in PostgreSQL mode; the measured ceiling depends on storage, durability, and workload.

### 2. Shard by boundary

A boundary is a complete, independent event-log unit: its own database file, metadata file, and position counter. Orisun has no cross-boundary transactions, so boundaries shard cleanly across nodes with no coordination:

- run N independent copies of the application
- place a disjoint set of `{boundary}.db` files in each node's `ORISUN_SQLITE_DIR`
- route your application's requests by boundary to the process that owns it

Each remains a normal single-process SQLite deployment. There is no shared storage, consensus, or rebalancing protocol. Moving a boundary to another node is a maintenance operation:

1. Stop the source node and run a final WAL checkpoint.
2. Copy `{boundary}.db` and `{boundary}_metadata.db` into the target node's
   `ORISUN_SQLITE_DIR`.
3. Start the target and call `CreateBoundary` with backend `sqlite` and a namespace equal to
   the boundary name.
4. Wait for `GetBoundary` to report `ACTIVE`, then update routing.

The source catalog still contains its old immutable definition; do not restart
the source against its old copy after traffic moves. Orisun does not currently
provide a way to delete a boundary or transfer its ownership.

If one boundary alone outgrows a node, sharding cannot help. Split the domain into more boundaries or move that deployment to PostgreSQL.

### 3. Durability and failover

The gap in a single-node deployment is availability, not throughput. Two complementary tools:

**[Litestream](https://litestream.io)** continuously replicates SQLite WAL segments to S3-compatible storage. It can run alongside Orisun. Replicate every `{boundary}.db` and
`{boundary}_metadata.db` in `ORISUN_SQLITE_DIR`, including the admin catalog.
Replication is asynchronous; measure recovery-point and restore-time objectives
and verify consistency between each event file and its metadata file. This
repository does not provide a tested Litestream deployment profile.

**[LiteFS](https://fly.io/docs/litefs/)** replicates the files to warm standby machines with lease-based primary election. Failover time depends on the host deployment.
This repository does not provide a tested LiteFS deployment profile. Start the store only on the current primary: it always needs to write, so a second process must not open a replica copy. Standbys hold warm files; on failover, the new primary starts the store. LiteFS adds operational moving parts (FUSE, a lease backend), so adopt it only when restore-time recovery is too slow.

Do not copy live database files with `cp` or filesystem snapshots alone; under WAL a bare file copy can be torn. Use Litestream, the SQLite backup API, or stop the node first.

What does not work: multi-writer SQLite replication (cr-sqlite, marmot, and similar eventually-consistent or CRDT systems). Orisun's consistency check must be serializable with the insert in one transaction on one writer; concurrent writers on different replicas would each pass their local check and merge conflicting histories. Only single-writer topologies preserve Orisun's guarantees.

### 4. Graduate to PostgreSQL

When a deployment needs multi-node availability or write scale beyond boundary sharding, move to the PostgreSQL backend rather than building a distributed SQLite. The public API is identical; see [Migrating between backends](../concepts/storage-backends#migrating-between-backends). Create and activate each empty target boundary before replaying its events in order with unconditional `SaveEventsV2` calls. Positions are regenerated on write, so consumers must restart subscriptions from the new positions.

### Analytics on the side

SQLite boundary files are readable by [DuckDB's sqlite extension](https://duckdb.org/docs/extensions/sqlite), so a restored backup or standby copy doubles as a zero-ETL analytics source. Point DuckDB at a copy of `{boundary}.db` and run columnar SQL over the event log without touching the write path. Always use a copy or a Litestream restore, never the live file.

## One process with PostgreSQL

Use PostgreSQL with a single process when the database is already part of your
platform, when you want its backup and operational tools, or when you expect to add
processes later.

Keep the NATS store directory. Leases and admin messaging live in memory, so it
does not replace database backups or hold your consumers' positions.

## Several processes

Any number of processes may embed a store against the same PostgreSQL database.
Saves, consistency checks, and subscriptions stay correct across all of them, and
each subscriber name is active in one process at a time.

They should also share NATS, so that a commit in one process wakes subscriptions in
the others. Processes with separate NATS servers still see each other's events, but
only after the idle threshold (10 seconds by default), and **leases do not cover
both**: the same subscriber name can then run twice.

Choose one:

- **A NATS server you run.** Give every process the same `ORISUN_NATS_URL`. This is
  the simplest choice when processes come and go.
- **Embedded NATS, clustered.** Set `ORISUN_NATS_CLUSTER_ENABLED=true` and the same
  `ORISUN_NATS_CLUSTER_NAME` and `ORISUN_NATS_CLUSTER_PASSWORD` everywhere. Each
  process needs a unique `ORISUN_NATS_SERVER_NAME` and its own
  `ORISUN_NATS_STORE_DIR`. List the other processes' cluster addresses in
  `ORISUN_NATS_CLUSTER_ROUTES`. On one machine, `ORISUN_NATS_CLUSTER_PORT` must also
  differ. Start at least a majority together, because each waits for the cluster to
  form.

The lease bucket has one in-memory replica. Losing the NATS node that holds it
interrupts leases until it recovers, so test that failure before you rely on a
cluster for availability.

If a process stops between a commit and its wake-up hint, other subscriptions still
deliver the event after their idle threshold.

## PostgreSQL Major Upgrades

For Orisun's event-envelope storage upgrade, use the separate
[event-envelope upgrade guide](./upgrading-event-envelope). The procedure below
addresses PostgreSQL server upgrades.

Current Orisun releases store public `commit_position` values as logical
event-store positions and do not store PostgreSQL's internal transaction IDs.

Recommended upgrade sequence:

1. Stop every process that embeds the store.
2. Back up PostgreSQL and the NATS store directory.
3. Confirm Orisun storage is current or from `0.13.0` or later. Older formats
   require the [export/import procedure](./upgrading-event-envelope).
4. Upgrade PostgreSQL using your platform's normal process.
5. Start one process and wait for every boundary to become active.
6. Start the rest.

PostgreSQL transaction IDs do not need to be preserved for Orisun correctness. The supported
preceding storage versions upgrade automatically at startup, preserving positions
and projector checkpoints; see the
[storage upgrade policy](./upgrading-event-envelope) for the event rewrite this
release performs. Older formats are rejected.

## PgBouncer

Session mode works out of the box.

For transaction mode:

- SQL functions use schema-qualified table references.
- The Go-side pool uses multi-statement transactions normally.
- PgBouncer 1.21+ should be configured with compatible prepared-statement handling.
- Orisun does not expose a query-protocol switch through configuration. Validate
  compatibility against its current pgx driver and your PgBouncer configuration.
- Orisun does not use `LISTEN/NOTIFY`, so notifications need no persistent
  session.

## Limits and sizing

| Limit | Value |
| --- | --- |
| Events in one save | No fixed limit. Split very large imports into ordered saves. |
| Observations in one save | 1,024, with at most 4,096 criteria and 16,384 tags |
| `GetEvents` page | 10,000 events; see [paging](../concepts/positions#positions-and-paging) |
| Subscription read batch | 100 events |
| Idle watchdog | `ORISUN_SUBSCRIPTION_IDLE_THRESHOLD`, 10 seconds by default |

- The store shares CPU, memory, and garbage collection with your application. Set
  `GOMEMLIMIT` to about 80 percent of the container's memory.
- Every process opens its own PostgreSQL pools. Multiply the
  [pool sizes](./configuration#postgresql-settings) by the number of processes when
  you set the database's connection limit.
- Concurrent saves from one process are grouped into shared commits. More
  concurrency raises latency once a boundary's write path is saturated.
- Every subscription reads its events from storage, so measure read load as you add
  subscriptions.

## Notification transport

Run one Orisun version across all processes that share storage. Stop every old
process before starting the new version, and follow the
[storage upgrade policy](./upgrading-event-envelope).
