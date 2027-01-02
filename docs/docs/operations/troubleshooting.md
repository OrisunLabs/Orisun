---
title: Troubleshooting
description: Diagnose startup, API, consistency, and subscription issues.
---

Start with the symptom table, then use the focused sections below.

| Symptom | Check |
| --- | --- |
| `Start` fails with a PostgreSQL error | The error says whether connecting, creating the schema, or a migration failed. Check the address and credentials, and that the user may create schemas. |
| `Start` says the SQLite directory is in use | Another process, or another store in this one, has it open. Close that store first. |
| `Start` fails with a NATS error | `ORISUN_NATS_CLUSTER_PORT` is taken, the cluster password is missing or differs between nodes, or the other cluster members are not running. |
| `CodeAlreadyExists` from a save | Expected conflict: read the context again and retry only if the command is still valid. |
| `CodeAlreadyExists` from `SubscribeToEvents` | Another subscription holds that subscriber name. After a crash, it is released within 15 seconds. |
| `CodeFailedPrecondition` | The boundary does not exist or is not active in this process yet. |
| Boundary stays `PROVISIONING` or becomes `FAILED` | Inspect `LastError` from `GetBoundary`, the placement, and the logs. |
| Slow criteria queries | Missing JSON field indexes for the selected backend. |
| Subscription lag | Backend query cost, handler/checkpoint progress, NATS health and connectivity between nodes, and idle threshold. |
| Duplicate delivery | Expected when resuming from an application checkpoint that trails delivered events; deduplicate by event `position` or by a domain ID carried in event data. |
| Cluster instability | NATS quorum, routes, unique ports, persistent store directories. |

## Boundary not active

Calls for unknown or not-yet-installed boundaries fail with
`CodeFailedPrecondition`. Look at the catalog first:

```go
boundaries, err := store.ListBoundaries(ctx)
```

- If the definition is absent, call `CreateBoundary`; set
  the matching placement for storage that already uses the current format.
- If it is `PROVISIONING`, wait; the definition is saved but its storage is not
  ready yet.
- If it is `FAILED`, inspect `LastError`. Verify that backend and namespace
  match the running backend: PostgreSQL uses a schema, SQLite requires the
  boundary name.
- Do not call create again for a failed definition. Its immutable name
  already exists and Orisun is retrying it.

If startup reports an unsupported storage version or an existing admin store
without its catalog, stop and verify the restored backup and source version.
Only `0.13.0` upgrades in place. Older and unversioned stores require export
with their matching version and import into fresh storage; see the
[storage upgrade policy](./upgrading-event-envelope). Do not change version markers
or assume that restoring application tables restores the admin catalog.

For SQLite, verify both `{boundary}.db` and `{boundary}_metadata.db` are in
`ORISUN_SQLITE_DIR` before registration.

## Subscription Lag

Boundary notifications are hints. If lag persists:

1. Check the backend is reachable and the subscription query can read its stable ascending prefix.
2. Check handler latency and application/projector checkpoint progress.
3. Check `ORISUN_SUBSCRIPTION_IDLE_THRESHOLD` and backend read-pool contention.
4. Check NATS health, and that processes sharing a database share NATS.

Publisher checkpoints and legacy event-stream retention no longer control
subscription delivery. Healthy NATS is required for live delivery. Idle watchdog hints recover missed
relay signals after the configured threshold.

## Duplicate Events

Orisun delivery is at least once. Consumers should be idempotent and deduplicate by event position (`commit_position`, `prepare_position`) or by a domain ID carried in event data.

## Slow criteria queries

Criteria queries read JSON fields from event `data`. On PostgreSQL and SQLite,
create indexes for high-volume keys used in command contexts,
`GetLatestByCriteria`, or projector filters. See
[Indexing](../concepts/indexing).
