---
title: Release v0.16.0
description: Events no longer carry an event_id; identity is the event position.
---

## Changes

`EventToSave` and `Event` no longer have an `event_id` field. Protobuf field `1`
and the name `event_id` are reserved in both messages. The store never enforced
or deduplicated the value: it only stored it and returned it on reads.

- An event's identity within its boundary is its position
  (`commit_position`, `prepare_position`). `write_id` identifies the atomic save.
- Domain identifiers belong in event `data`, where criteria and indexes can
  reach them. For retry safety, keep a command-stable ID in the data and include
  it in the command's context query. See
  [Idempotency & Retry](https://orisunlabs.github.io/Orisun/docs/patterns/idempotency-and-retry).
- Projectors deduplicate at-least-once delivery by position, or by a domain ID
  held in event data.
- `__eventId` is no longer an envelope field. It is not a supported key for
  criteria, subscription filters, or index definitions.
- Clients that still send field `1` keep working: the server ignores it.

## Upgrade

SQLite event version `9` (v0.15.0) upgrades automatically to version `10` at
startup, inside one savepoint, by dropping the `event_id` column. SQLite
rewrites the event table to drop the column, so upgrade time grows with
boundary size. Event versions `6` to `8` (v0.13.0 to v0.14.3) still upgrade
directly. Positions, write contexts, application values, metadata, and index
definitions are preserved. Metadata remains at version `2`.

The SQLite upgrade refuses to run, changing nothing, while any index reads
`__eventId`. Drop such indexes with `DropIndex` on v0.15.0 before upgrading.

PostgreSQL needs no data migration:

- New writes no longer store `__eventId`.
- Events written earlier keep a legacy `__eventId` key in stored `data`. Reads
  strip it with the other top-level `__*` fields.
- Boundary initialization replaces the read functions `get_matching_events_v4`
  and `get_latest_by_criteria_v2` with `get_matching_events_v5` and
  `get_latest_by_criteria_v3`. Older nodes cannot read once an upgraded node
  has started.

Back up the complete installation before upgrading. For clustered PostgreSQL
deployments, stop every old node, then start one upgraded node and wait for
every catalogued boundary to initialize before starting the rest. External
consumers keep their stored positions; no cursor remapping is needed. Earlier
binaries reject SQLite event version `10`, so rollback requires restoring the
pre-upgrade backup. See the
[storage upgrade policy](https://orisunlabs.github.io/Orisun/docs/operations/upgrading-event-envelope)
for the full procedure.

## Distribution

PostgreSQL-only and SQLite-only binaries are published for Linux, macOS, and
Windows. Docker Hub and GHCR publish `0.16.0-pg` and `0.16.0-sqlite` images,
alongside the `pg` and `sqlite` channel tags.
