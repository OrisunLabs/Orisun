---
title: Release v0.17.0
description: A leaner PostgreSQL write path, simpler indexes on both backends, and automatic storage upgrades.
---

## Changes

**This release changes storage on both backends and removes some Go APIs and one
setting.** Storage upgrades run automatically at startup. Back up first, and stop
every old node before starting an upgraded one.

PostgreSQL:

- Saves with many events take time proportional to their size. They previously
  slowed quadratically: in local tests, writing one 4,000-event save dropped from
  about 2.2 s to 49 ms. The boundary's writer lock is held throughout, so
  other saves wait less too.
- Boundaries no longer queue behind each other at commit. `pg_notify`, which takes
  a server-wide lock, is gone. Each node now announces its own commits over NATS.
- Unrelated long-running transactions no longer delay subscriptions.
- The event envelope is stored in typed columns, and `data` keeps only application
  fields. Criteria, index definitions, and returned events are unchanged.
- Each boundary has its own write function, and consistency queries are compiled
  before the writer lock is taken.

Both backends:

- Events are read in `global_id` order alone, which is position order. Built-in
  and managed indexes no longer store `transaction_id`, so they are smaller.
- New positions continue after the highest one in the event and write tables, so
  removing event rows by hand no longer frees their positions. Never remove the
  newest row from both tables.
- Query tags with invalid UTF-8 are rejected with `INVALID_ARGUMENT`. gRPC clients
  already could not send them.

PostgreSQL also rejects direct prepared saves whose `data` sets reserved `__*`
fields, as SQLite already did. They were previously overwritten silently.

Server builds, container images, and CI use Go 1.27.5, which fixes standard
library vulnerabilities. Source builds require Go 1.27.5 or newer.

## Breaking changes

- `ORISUN_PG_LISTEN_ENABLED` is ignored. Remove it from your configuration.
- Processes that share a PostgreSQL database must also share NATS to wake each
  other's subscriptions promptly. Without shared NATS, events from another process
  arrive after the subscription idle threshold, 10 seconds by default. Clusters
  configured as documented already share NATS.
- Go embedding API:
  - Removed `config.PostgresDBConfig.ListenEnabled`, `postgres.PGNotifyListener`,
    and `server.Backend.Start` and `Close`.
  - `DatabaseRuntime.Listener` is replaced by `SignalProvider`.
  - `sqlite.SqliteEventNotifier` is now `orisun.CommitNotifier`.
  - `orisun.StartNotificationRelays` no longer takes a lock provider.

The gRPC API is unchanged.

## Upgrade

Startup upgrades storage from v0.13.0 through v0.16.0. Older formats are rejected.
Positions, write contexts, application values, metadata, and managed index
definitions are preserved, so external consumers keep their stored positions.

| Backend | From | To | Work |
| --- | --- | --- | --- |
| PostgreSQL | Schema versions `4` and `5` | `6` | Copies every event and rebuilds indexes |
| SQLite | Event versions `6` to `8` (v0.13.0 to v0.14.3) | `11` | Copies every event and rebuilds indexes |
| SQLite | Event versions `9` and `10` (v0.15.0, v0.16.0) | `11` | Rebuilds indexes; version `9` also drops `event_id` |

Before upgrading:

- Back up the complete installation. Earlier binaries reject the new versions, so
  rollback means restoring that backup.
- For PostgreSQL, keep free disk space of about twice the event table and its
  indexes. Each boundary's table is locked while it is copied. As a guide,
  1 million events of about 1.3 KB took about 22 seconds in local tests. Measure
  a copy of your largest boundary.
- Drop any managed index that reads `__eventId`. On PostgreSQL, also drop unmanaged
  indexes on reserved `__*` fields.
- On PostgreSQL, note grants and triggers on the event table, which must be
  reapplied. Drop views that depend on it and recreate them afterwards.

For a cluster, stop every old node, start one upgraded node, and wait for every
catalogued boundary to initialize before starting the rest. Do not run old and new
nodes together.

The upgrade refuses to run, changing nothing in that boundary, if stored events are
out of position order or cannot be represented in the new format.

Afterwards, recreate unmanaged indexes that end in `transaction_id, global_id`, or
reads that use them will sort. End them in `global_id DESC` on PostgreSQL. On
SQLite, list only the index's own fields.

See the
[storage upgrade policy](https://orisunlabs.github.io/Orisun/docs/operations/upgrading-event-envelope)
for the full procedure.

## Distribution

PostgreSQL-only and SQLite-only binaries are published for Linux, macOS, and
Windows. Docker Hub and GHCR publish `0.17.0-pg` and `0.17.0-sqlite` images,
alongside the `pg` and `sqlite` channel tags.
