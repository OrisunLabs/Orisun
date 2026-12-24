---
title: Deployment
description: Run Orisun as SQLite, PostgreSQL, or a PostgreSQL-backed cluster.
---

Orisun can run as a standalone release binary, a Docker image, or an embedded Go package. The same `ORISUN_` environment variables configure each mode; choose the packaging model that fits your platform.

## Binary deployments

Use the release binary when you want Orisun supervised like any other server process. This is a good fit for systemd, Nomad, Kubernetes containers built from your own base image, VM deployments, and PaaS platforms that run a command directly.

Release assets are specific to a backend and topology:

| Binary | Use when |
| --- | --- |
| `orisun-pg-<os>-<arch>` | One node uses PostgreSQL. |
| `orisun-pg-cluster-<os>-<arch>` | Several nodes share one PostgreSQL database. |
| `orisun-sqlite-<os>-<arch>` | One node uses SQLite. |

For direct binary deployment:

- run the process under a supervisor that restarts it on failure
- persist `ORISUN_SQLITE_DIR` when using SQLite
- persist `ORISUN_NATS_STORE_DIR` when a cluster uses embedded NATS
- inject secrets through the platform's secret manager
- expose `ORISUN_GRPC_PORT` only to trusted clients unless TLS and auth policy are configured

Example systemd unit:

```ini
[Unit]
Description=Orisun event store
After=network-online.target
Wants=network-online.target

[Service]
User=orisun
Group=orisun
EnvironmentFile=/etc/orisun/orisun.env
ExecStart=/usr/local/bin/orisun-sqlite
Restart=always
RestartSec=3
LimitNOFILE=65535

[Install]
WantedBy=multi-user.target
```

The environment file contains the same settings shown in [Getting Started](../getting-started).

## Container deployments

Use the published Docker images when your platform already standardizes on containers, or when you want the simplest way to run the official release artifact.

Images are published to both Docker Hub and GitHub Container Registry. The Docker Hub tags mirror the binary flavors:

| Image | Backend |
| --- | --- |
| `orisunlabs/orisun:pg` | PostgreSQL, single node |
| `orisunlabs/orisun:pg-cluster` | PostgreSQL cluster |
| `orisunlabs/orisun:sqlite` | SQLite only |

The same tags are also available under `ghcr.io/orisunlabs/orisun`.

Persist the same directories you would persist for a binary deployment. Containers do not change the storage model.

## Standalone SQLite

SQLite is the simplest production-capable single-node setup. It does not need a separate database container.

Use this profile when:

- one active Orisun node is enough
- deployment simplicity matters
- the event store should be embedded or edge-friendly

Operational notes:

- Persist `/var/lib/orisun` or the configured `ORISUN_SQLITE_DIR`.
- Run exactly one active Orisun writer node.
- Back up every `{boundary}.db` file, every `{boundary}_metadata.db` file using a consistent backup of both databases for each boundary.
- Treat the admin boundary files as mandatory: its event log contains the
  boundary catalog. Restoring application files without the matching admin
  boundary requires an explicit `CreateBoundary` call before those files are usable.

## Scaling SQLite

SQLite has no clustered mode, but a single boundary file goes further than most workloads need, and Orisun's boundary model gives you a sharding path before you have to change backends. Scale in this order.

### 1. Vertical headroom first

Each boundary file already runs WAL mode with a CPU-based read pool (overridable with `ORISUN_SQLITE_READ_POOL_SIZE`) and a single serialized writer. The [published benchmarks](./benchmarks.mdx#sqlite-results) reached tens of
thousands of events per second on their stated machine and workload; those
historical measurements are not a capacity guarantee for this release. Before adding infrastructure:

- batch writes, because the per-transaction cost dominates the per-event cost
- keep `ORISUN_SQLITE_DIR` on local NVMe, never on NFS or other network filesystems (file locking is unreliable there)
- raise `LimitNOFILE` and give the node enough memory for the page cache

The per-boundary write ceiling is fundamental: one writer per file, and subscription reads require stable position order per boundary. This same per-boundary ordering ceiling exists in PostgreSQL mode; the measured ceiling depends on storage, durability, and workload.

### 2. Shard by boundary

A boundary is a complete, independent event-log unit: its own database file, metadata file, and position counter. Orisun has no cross-boundary transactions, so boundaries shard cleanly across nodes with no coordination:

- run N independent single-node Orisun deployments
- place a disjoint set of `{boundary}.db` files in each node's `ORISUN_SQLITE_DIR`
- route client requests by boundary to the owning node (client-side routing table, or a gRPC proxy that switches on the boundary field)

Each node remains a normal standalone SQLite deployment. There is no shared storage, consensus, or rebalancing protocol. Moving a boundary to another node is a maintenance operation:

1. Stop the source node and run a final WAL checkpoint.
2. Copy `{boundary}.db` and `{boundary}_metadata.db` into the target node's
   `ORISUN_SQLITE_DIR`.
3. Start the target and call `CreateBoundary` with backend `sqlite` and a namespace equal to
   the boundary name.
4. Wait for `GetBoundary` to report `ACTIVE`, then update routing.

The source catalog still contains its old immutable definition; do not restart
the source against its old copy after traffic moves. Orisun does not currently
provide a delete or ownership-transfer RPC.

If one boundary alone outgrows a node, sharding cannot help. Split the domain into more boundaries or move that deployment to PostgreSQL.

### 3. Durability and failover

The gap in a single-node deployment is availability, not throughput. Two complementary tools:

**[Litestream](https://litestream.io)** continuously replicates SQLite WAL segments to S3-compatible storage. It can run alongside Orisun. Replicate every `{boundary}.db` and
`{boundary}_metadata.db` in `ORISUN_SQLITE_DIR`, including the admin catalog.
Replication is asynchronous; measure recovery-point and restore-time objectives
and verify consistency between each event file and its metadata file. This
repository does not provide a tested Litestream deployment profile.

**[LiteFS](https://fly.io/docs/litefs/)** replicates the files to warm standby machines with lease-based primary election. Failover time depends on the host deployment.
This repository does not provide a tested LiteFS deployment profile. Run Orisun only on the current primary: Orisun is not read-only-aware (event and projector writes require an active writer), so a second Orisun process must not run against a replica copy. Standbys hold warm files; on failover, the new primary starts Orisun. LiteFS adds operational moving parts (FUSE, a lease backend), so adopt it only when restore-time recovery is too slow.

Do not copy live database files with `cp` or filesystem snapshots alone; under WAL a bare file copy can be torn. Use Litestream, the SQLite backup API, or stop the node first.

What does not work: multi-writer SQLite replication (cr-sqlite, marmot, and similar eventually-consistent or CRDT systems). Orisun's consistency check must be serializable with the insert in one transaction on one writer; concurrent writers on different replicas would each pass their local check and merge conflicting histories. Only single-writer topologies preserve Orisun's guarantees.

### 4. Graduate to PostgreSQL

When a deployment needs multi-node availability or write scale beyond boundary sharding, move to the PostgreSQL backend rather than building a distributed SQLite. The public API is identical; see [Migrating between backends](../concepts/storage-backends#migrating-between-backends). Create and activate each empty target boundary before replaying its events in order with unconditional `SaveEventsV2` calls. Positions are regenerated on write, so consumers must restart subscriptions from the new positions.

### Analytics on the side

SQLite boundary files are readable by [DuckDB's sqlite extension](https://duckdb.org/docs/extensions/sqlite), so a restored backup or standby copy doubles as a zero-ETL analytics source. Point DuckDB at a copy of `{boundary}.db` and run columnar SQL over the event log without touching the write path. Always use a copy or a Litestream restore, never the live file.

## Standalone PostgreSQL

Use one `orisun-pg` node when you want the event log in PostgreSQL but do not need Orisun clustering.

This profile is useful when:

- PostgreSQL is already part of the platform
- the database needs independent backup and operational controls
- you may later add more Orisun nodes

The node itself is stateless; all durable state is in PostgreSQL.

### One server per database

`orisun-pg` claims its database at startup and refuses to start while another
Orisun server holds it. Cluster nodes share a claim among themselves and exclude
`orisun-pg`. The claim covers one installation, identified by
`ORISUN_PG_ADMIN_SCHEMA` and `ORISUN_ADMIN_BOUNDARY`, so separate installations can
share a database.

- A starting server waits up to 15 seconds for a stopping one, then exits with an
  error. Deploy by stopping the old server first; in Kubernetes, use the
  `Recreate` strategy.
- The claim is an advisory lock in a transaction that stays open on one extra
  connection. That session shows as `idle in transaction` in `pg_stat_activity`.
  It holds no snapshot or table lock, so it does not hold back vacuum. Exclude it
  from any job that ends idle transactions.
- If that connection drops, subscriptions end, new ones are refused, and health
  reports `NOT_SERVING` until the server regains the claim, which it retries every
  500 ms. Saves stay consistent throughout, because PostgreSQL orders them.

Servers older than this release do not take part in the claim. Stop all of them
before upgrading.

## PostgreSQL Major Upgrades

For Orisun's event-envelope storage upgrade, use the separate
[event-envelope upgrade guide](./upgrading-event-envelope). The procedure below
addresses PostgreSQL server upgrades.

Current Orisun releases store public `commit_position` values as logical
event-store positions and do not store PostgreSQL's internal transaction IDs.

Recommended upgrade sequence:

1. Stop all Orisun nodes cleanly.
2. Back up PostgreSQL.
3. Confirm Orisun storage is current or from `0.13.0`. Older formats require
   the [export/import procedure](./upgrading-event-envelope), not a direct startup upgrade.
4. Upgrade PostgreSQL using your platform's normal process.
5. Start one Orisun node first and wait for every catalogued boundary to
   initialize.
6. Confirm notification relays and projectors are healthy, then start the rest of the Orisun nodes.

PostgreSQL transaction IDs do not need to be preserved for Orisun correctness. The supported
preceding storage versions upgrade automatically at startup, preserving positions
and projector checkpoints; see the
[storage upgrade policy](./upgrading-event-envelope) for the event rewrite this
release performs. Older formats are rejected.

## Clustered PostgreSQL

Run `orisun-pg-cluster` on every node. Nodes coordinate through NATS, which must be
shared by every process that uses the database:

- set `ORISUN_NATS_CLUSTER_ENABLED=true` to cluster the NATS server embedded in
  each node, or
- set `ORISUN_NATS_URL` on every node to use your own JetStream-enabled NATS.

`orisun-pg-cluster` refuses to start with neither setting. The rest of this section
describes embedded NATS clustering.

Each node should share:

- PostgreSQL database and schemas
- `ORISUN_PG_ADMIN_SCHEMA`
- `ORISUN_NATS_CLUSTER_NAME`
- NATS cluster credentials

Each node should have unique:

- `ORISUN_GRPC_PORT`
- `ORISUN_NATS_PORT`
- `ORISUN_NATS_CLUSTER_HOST`
- `ORISUN_NATS_SERVER_NAME`
- `ORISUN_NATS_STORE_DIR`

Every node also takes part in the [database claim](#one-server-per-database), so a
single-node `orisun-pg` cannot join a running cluster by mistake.

Core NATS routes transient hints across the cluster without notification replicas.
JetStream remains enabled for leases and admin messaging. The runtime currently
creates the `ORISUN_LOCKS` KV bucket with memory storage and **one replica**;
adding three nodes does not replicate that lease state. Do not assume automatic
lease availability after losing its hosting node. Test NATS recovery before relying
on a clustered deployment for availability.

Expected notification relay behavior:

- Each node publishes a hint for its own commits, and NATS carries it to every node.
- If a node exits between a commit and its hint, subscription idle watchdogs trigger delivery after the idle threshold; healthy NATS is required.
- Processes that share a database but use separate NATS servers do not wake each other. They see each other's events only after the idle threshold.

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
- Each server keeps one transaction open for its
  [database claim](#one-server-per-database). It occupies one pooled server
  connection, so size the pool for it, and leave `idle_transaction_timeout` at its
  default of `0`.

## Runtime Tuning

| Variable | Recommendation |
| --- | --- |
| `GOMAXPROCS` | Auto-set from cgroup CPU quota through `automaxprocs`. |
| `GOMEMLIMIT` | Set to about 80 percent of container memory. |
| `GOGC` | Tune upward for lower GC frequency if memory allows. |

Effective values are logged at startup.

## Limits and sizing

| Limit | Value | Notes |
| --- | --- | --- |
| gRPC request message size | `ORISUN_GRPC_MAX_RECEIVE_MESSAGE_SIZE` (default 64 MB) | Caps one gRPC request, including `SaveEventsV2`; it therefore bounds event payload plus consistency observations. Split very large batches. |
| Event `data` / `metadata` | JSON string per field | No separate field cap; the whole request must fit the message-size limit above. |
| Subscription read batch | 100 events | Inclusive forward reads discard the cursor event; memory remains bounded per subscription. |
| `GetEvents` page | `count` per request, valid range 1–10,000; larger counts are rejected | Page with `from_position`; see [Positions and Ordering](../concepts/positions#positions-and-paging). |
| Notification buffering (per subscription) | One pending drain wake-up; clusters add NATS client defaults | Hints have no history. Recovery reads the backend. |
| Subscription idle watchdog | `ORISUN_SUBSCRIPTION_IDLE_THRESHOLD` (default 10s) | Positive silence threshold since the last received hint. At expiry the subscription drains the backend; in a cluster, through a NATS hint. |

Sizing guidance:

- Keep batches comfortably under the configured gRPC receive limit. For bulk imports, chunk into many ordered, unconditional `SaveEventsV2` calls.
- Reuse one official client/channel per target for hot writes. The Node and Java clients set Orisun's high-throughput gRPC defaults and cache auth tokens after the first authenticated response.
- For bursty writers, use bounded concurrency and measure throughput and tail latency.
  More requests in flight can add HTTP/2 stream and scheduler overhead after the
  per-boundary write path is saturated.
- Measure backend read load as subscription counts grow. Every event is read
  from storage, whether historical or newly committed; notifications have no live
  retention window.
- Tune indexes, read pools, subscriber throughput, and the idle threshold against
  the actual workload. A shorter idle threshold increases backend read and, in clusters,
  NATS traffic even on quiet boundaries.

## Security Checklist

- Change `ORISUN_ADMIN_PASSWORD` before production use.
- Enable gRPC TLS in production-facing deployments.
- Protect PostgreSQL credentials and NATS cluster credentials.
- Use network policy or firewall rules for PostgreSQL, gRPC, and NATS cluster routes.

## Notification transport

Deploy one server version across a cluster. Stop older subscriptions and publishers
before starting this runtime. A cluster carries transient boundary hints over Core
NATS, and a single node carries them in memory; subscriptions read ordered events from durable storage and retain their own cursors. There is no
notification JetStream event stream, publisher checkpoint, or backup polling loop.

Fresh storage initializes directly. The immediately preceding storage version
upgrades automatically; older formats are rejected. Follow the
[storage upgrade policy](./upgrading-event-envelope) for the supported source versions
and the export/import procedure for older deployments. A current-format backup preserves positions and write contexts;
reconnect subscriptions using those retained positions after restoring the catalog.
