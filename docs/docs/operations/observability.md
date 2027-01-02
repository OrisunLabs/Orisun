---
title: Observability
description: Metrics, logs, and boundary state to watch in an embedded store.
---

An embedded store reports through your application. It records metrics with your
OpenTelemetry provider and writes structured logs. It has no endpoints, health
service, or exporter of its own.

## Metrics

Metrics are off until you enable them. Set the global OpenTelemetry meter provider
first, then call:

```go
otel.SetMeterProvider(provider)

if err := store.EnableOpenTelemetryMetrics(); err != nil {
	return err
}
```

| Metric | Meaning |
| --- | --- |
| `orisun.eventstore.commits` | Event batches committed successfully. |
| `orisun.eventstore.events` | Events committed successfully. |
| `orisun.eventstore.payload.size` | Uncompressed event data and metadata bytes committed successfully. |
| `orisun.eventstore.commit.duration` | Save-attempt duration in seconds, including queue wait, backend commit, and failed attempts. |
| `orisun.ccc.conflicts` | Writes rejected because their Command Context Consistency context changed. |

Write metrics include `orisun.boundary.name`. Commit duration also includes
`orisun.eventstore.commit.status`; failures add the bounded `error.type`
status. CCC conflicts include a bounded `orisun.ccc.criterion_shape` value:
`unscoped`, `multiple_queries`, `empty_criterion`,
`single_criterion_single_tag`, `single_criterion_multiple_tags`, or
`multiple_criteria`. Criterion keys and values and raw error messages are
never metric attributes.

The commit, event, and payload counters advance only after durable storage
accepts the batch. Payload size is the byte length of the normalized event
data and metadata JSON; it excludes transport framing and event type fields
outside the data document.

## Health

Include Orisun in your application's readiness check:

- `store.RequireBoundaryActive(name)` returns `nil` once this process can use a
  boundary. It reads local state only.
- A small read, such as `GetEvents` with `Count: 1`, also proves that the database
  answers.
- `store.NATSConnection().IsConnected()` reports whether live delivery can work.

## Logging

Set the level with `ORISUN_LOGGING_LEVEL` (`DEBUG`, `INFO`, `WARN`, `ERROR`; default
`INFO`). You can also pass `Start` your own `logging.Logger`. The embedded NATS
server writes its own log lines.

Useful log lines include admin boundary bootstrap and catalog replay, provisioning
failures and retries, and notification publish errors.

## Profiling

Orisun runs in your process, so your application's own Go profiles cover it.

## What to watch

- **Boundary readiness.** Alert when `ListBoundaries` keeps showing `PROVISIONING` or
  `FAILED`, and include `LastError` and `Placement`.
- **Subscription lag.** Compare the position your consumer saved with the newest
  event in the boundary. See [Troubleshooting](./troubleshooting#subscription-lag).
- **Consistency conflicts.** A high `orisun.ccc.conflicts` rate marks a contended
  part of the domain, not a storage error. Check that the queries describe the rule
  you mean before narrowing them. An [index](../concepts/indexing) makes the check
  cheaper but does not reduce real contention.
