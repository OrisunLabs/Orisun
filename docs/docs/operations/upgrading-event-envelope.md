---
title: Storage Upgrade Policy
description: Upgrade seamlessly from the immediately preceding storage version.
---

## Supported upgrade

Startup upgrades storage from every release since `0.13.0` automatically.
Stop all old server nodes first, retain a backup, then start one upgraded node and
wait for every catalogued boundary to initialize before starting the remaining nodes.
The upgrade preserves event documents, positions, write contexts, index definitions,
and projector checkpoints. No export/import or cursor reset is
needed for this upgrade.

| Backend | Previous release | Current storage marker |
| --- | --- | --- |
| PostgreSQL | v0.13.0: per-boundary schema version `4`; v0.14.0 to v0.16.0: version `5`; v0.17.x and v0.18.0: version `6`. | Schema version `7`; moves [index definitions into the log](#index-definitions-move-into-the-log), and, from version `4` or `5`, moves envelope fields into typed columns, discards the legacy `__eventId` key and the internal `pg_xact_id` column and `global_id` sequence, and removes the obsolete publisher checkpoint table when upgrading from version `4`. |
| SQLite | v0.13.0: event version `6`, metadata version `1`; v0.14.0: event version `7`, metadata version `2`; v0.14.1 to v0.14.3: event version `8`; v0.15.0: event version `9`; v0.16.0: event version `10`; v0.17.x and v0.18.0: event version `11`. | Event version `12`, metadata version `3`; moves [index definitions into the log](#index-definitions-move-into-the-log), and, from earlier versions, moves envelope fields into typed columns, drops the `event_id` column, rebuilds indexes without stored positions, and removes the obsolete publisher checkpoint table when upgrading metadata version `1`. Metadata version `3` recomputes event counts from the log. |

PostgreSQL upgrades commit with boundary initialization. SQLite upgrades commit
inside a savepoint.
Interrupted transactions leave the previous markers intact, so startup can retry.
PostgreSQL schema versions `4` and `5` and SQLite event versions `6`, `7`, and `8`
upgrade atomically to the current version. These upgrades rewrite every
event: envelope fields move to typed columns, and `data` keeps only application
fields. Positions, write contexts, application values, and metadata are
preserved, and criteria on reserved fields select the same events. All indexes
are rebuilt, with managed indexes regenerated from their stored definitions.

PostgreSQL schema version `6` and SQLite event versions `9`, `10`, and `11` upgrade
without copying events. Version
`9` first drops its `event_id` column as described in
[Event ID removal](#event-id-removal). Versions `9` and `10` then drop the separate position index
and rebuild the event-type and managed indexes, which no longer store positions.
Unmanaged SQLite indexes are left as they are, but one ending in
`transaction_id, global_id` no longer avoids a sort; recreate it with only its own
fields.

PostgreSQL copies each boundary's event table in position order inside that
boundary's initialization transaction, holding an exclusive lock on the table,
and builds its indexes after the copy. Plan for:

- Positions continue after the last one the previous release issued, even if
  newer event rows were removed by hand.
- Free disk space of about twice the event table and its indexes. The old and
  new tables coexist until commit, and the new table is written to the WAL;
  size archiving and replication slots for that volume. The old table's space
  is released when the transaction commits; no `VACUUM FULL` is needed.
- Upgrade time that grows linearly with boundary size. As a guide, 1 million
  events of roughly 1.3 KB each (a 1.6 GB table with its indexes) took about 22
  seconds with PostgreSQL 13 in Docker on an Apple M1 Pro, leaving a 1.0 GB
  table. Measure a copy of your largest boundary before planning the
  maintenance window.
- Objects attached to the event table itself. Unmanaged indexes are recreated
  from their definitions. Reads now order by `global_id` alone, so an unmanaged
  index ending in `transaction_id, global_id` no longer avoids a sort; recreate
  it ending in `global_id DESC`. Invalid indexes left by a failed concurrent build
  are not carried over; retry a managed one with `CreateIndex`. Privileges granted directly on the table and triggers
  on it are not carried over; reapply them afterwards. A view or other object
  that depends on the table makes the upgrade fail without changing data; drop
  it first and recreate it against the new columns.

SQLite upgrade time grows linearly with boundary size and runs before the server
accepts traffic. The figures below are for the full rewrite from versions `6` to
`8`; versions `9` and `10` need less. As a guide, 5 million events of roughly 1 KB each (a 3.4 GB
event database) took about two minutes on an Apple M1 Pro SSD. Measure a copy of
your largest boundary before planning the maintenance window.

Disk and memory during the SQLite upgrade:

- Keep free disk space of about 2.5 times the event database size on its volume.
  Old and new tables coexist until commit, and the rewrite passes through the WAL.
- Index rebuilds sort on disk. The upgrade temporarily overrides
  `ORISUN_SQLITE_TEMP_STORE` with `FILE`, so memory stays small regardless of
  boundary size, then restores the configured value. The sort files go to
  SQLite's temporary directory: `SQLITE_TMPDIR`, else `TMPDIR`, else `/var/tmp`,
  else `/tmp`. If that directory is a memory-backed `tmpfs`, as in many
  containers, the sort consumes memory again; point `SQLITE_TMPDIR` at a
  disk-backed directory for the first start.
- The database file does not shrink afterward, growing to about 1.5 times its
  previous size; run `VACUUM` offline to reclaim the space.

The upgrade refuses to run, changing nothing, if an event holds an unknown
top-level `__*` field or a write ID that disagrees with its position, or if stored
events are out of position order. Both
backends refuse a managed index that reads `__eventId`, and PostgreSQL also
refuses an index not managed by Orisun whose definition references reserved
`__*` fields; drop such an index first and recreate it on the envelope columns
afterwards. Earlier binaries reject the current versions, so rollback requires restoring the pre-upgrade
backup.

The runtime uses only the current format; it does not resume unfinished old
conversion jobs or serve multiple event formats.

Events saved before write-context recording retain their missing evidence: their
`write_id` is empty, and no consistency observations are fabricated. New writes
always persist their actual context.

## Index definitions move into the log

This applies to every upgrade to PostgreSQL schema version `7` or SQLite event
version `12`. In one transaction per boundary, startup:

1. Refuses to continue, changing nothing, if an event already has a type that starts
   with `$`, which are now [system events](../concepts/rules#system-events). Events that
   Orisun itself saved in the admin boundary are fine.
2. Saves the five rules that keep index events in order.
3. Saves `$IndexDefined` for each managed index, followed by `$IndexReady` if the
   database index is valid and matches its definition, or `$IndexFailed` if it
   does not.
4. Drops the `orisun_boundary_index_metadata` table.

No index is built or dropped. Existing events keep their positions, and the new
events take the positions after them. Queries, subscriptions, and event counts
leave them out unless a criterion names their type.

After the upgrade:

- Check `ListIndexes`. Call `CreateIndex` for an index that is not `READY`.
- An index that Orisun did not create is no longer adopted by `CreateIndex` or
  removed by `DropIndex`.
- A new boundary starts with the five rules, so its first application event is
  not at the first position.

## Event ID removal

Events no longer carry an `event_id`. This is a breaking API contract change:
`EventToSave` and `Event` reserve protobuf field `1` and the name `event_id`.
Clients send `event_type`, `data`, and `metadata`; reads return `event_type`,
`data`, `metadata`, `position`, `date_created`, and `write_id`.

- An event's identity within its boundary is its position
  (`commit_position`, `prepare_position`); `write_id` identifies the atomic save.
  Projectors deduplicate at-least-once delivery by position or by a domain ID
  carried in event data.
- Move domain identifiers your application relied on into event `data`, for
  example `moneyDebitedId`, where criteria and indexes can address them. For
  retry safety, carry a command-stable ID in the data and in the command's
  context query; see [Idempotency & Retry](../patterns/idempotency-and-retry).
- Older clients that still send field `1` have it ignored by the server. Update
  clients so application code stops relying on the field.
- `__eventId` is no longer an envelope field and is not a supported criteria or
  index key. Remove it from queries, subscription filters, and index definitions.

SQLite boundary files at event version `9` upgrade automatically,
dropping the `event_id` column. A managed index built on `__eventId` must be
dropped with `DropIndex` before upgrading; otherwise the upgrade refuses to
start and changes nothing.

In v0.16.0, PostgreSQL events written before that release keep a legacy
`__eventId` key inside stored `data`; reads strip it with the other top-level
`__*` fields, and new writes no longer store it. The schema version `6` upgrade
discards the key when it moves the envelope into typed columns. v0.16.0 replaces the read
functions `get_matching_events_v4` and `get_latest_by_criteria_v2` with
`get_matching_events_v5` and `get_latest_by_criteria_v3`, so older nodes cannot
read once any upgraded node starts. Stop every node, then start the upgraded
binary on all of them.

## Older stores

Older versions and unversioned PostgreSQL/SQLite stores are rejected without rewriting their events. For these stores,
use the export/import procedure below.

Do not change version markers to bypass validation. The marker certifies the
physical schema and document format; changing it does not convert the data.

For an older deployment, retain its backup and use its matching binary to export
application events. Initialize a fresh store with this release, create boundaries
and indexes through the current APIs, then import those application events using
supported client write methods. Include event types, application data, and
metadata; do not submit storage-owned top-level `__*` fields as application data.

An API import assigns new positions and write IDs. Rebuild projections and their
checkpoints, obtain fresh CCC observations, and establish new subscription cursors.
This export/import procedure is only needed for storage older than the supported upgrade source.

Restoring a backup already in the supported format retains its positions and
write contexts. Restore the admin catalog alongside the application boundaries;
startup installs active placements from that catalog. `CreateBoundary` can attach
current-format storage restored into a new deployment.

Client `SaveEvents` remains supported with its existing single-query shape. Updated
clients translate it into the same `SaveEventsV2` RPC used for multi-observation
writes. The old server write RPC and deprecated annotations are removed.

## Rollout and verification

1. Record every catalogued boundary, its placement, counts, representative events
   and positions, managed indexes, and application/projector checkpoints.
2. Stop all servers and embedded stores sharing the databases. Take a restorable
   backup of the admin catalog and every application boundary. For SQLite, back
   up both the event file and metadata file consistently; do not copy a live WAL
   database file alone.
3. Update clients before traffic resumes. SDK `SaveEvents` remains available,
   but old SDK binaries still invoke the removed server RPC. Stop older server
   nodes; a mixed-version notification rollout is unsupported.
4. Start one upgraded node. Verify gRPC readiness, active catalog entries, and
   absence of storage initialization failures before adding the other nodes.
5. Compare events, positions, write contexts, indexes, and checkpoints with the
   recorded baseline. Test a valid CCC save and a stale observation rejection,
   then reconnect a consumer from a retained checkpoint and verify ordered replay.
6. Confirm Core NATS and JetStream are healthy. All subscription events now come
   from backend reads; tune the read pools and explicit indexes for that load.

## Failure recovery and rollback

Initialization is transactional per PostgreSQL boundary and per SQLite database;
there is no installation-wide migration transaction. A failure may leave some
boundaries upgraded and others on the supported previous marker. Fix the cause
and restart this release; successfully upgraded databases reopen normally.

Older binaries reject the new markers. To roll back, stop every upgraded node
and restore the complete pre-upgrade backup, including the admin catalog and
application databases. Do not lower markers manually. Restoring the backup
also discards writes accepted after the backup; decide how to preserve or replay
those application events before resuming traffic.
