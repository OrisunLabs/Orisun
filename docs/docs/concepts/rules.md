---
title: Save, Query, and Rules
description: The two operations behind Orisun, and how a boundary enforces its own rules.
---

Orisun is a log with two operations:

- **Save** appends events if every check holds.
- **Query** reads matching events, once or continuously.

Rules and indexes are events in the same log. A boundary's history therefore
shows what it enforces as well as what happened.

## Two kinds of check

Every check is a statement about the latest event that matches a query.

| Check | Supplied by | Statement | When it fails |
| --- | --- | --- | --- |
| [CCC observation](./command-context-consistency) | The caller, with each save | The latest match is still at the position I read | `ALREADY_EXISTS`: read again and decide again |
| Rule | The log | The latest match is, or is not, one of these events | `FAILED_PRECONDITION`: the event is not allowed in the current state |

Use an observation to protect one command's decision. Use a rule to protect a
fact from every writer, including one that sends no observation.

## Define a rule

A rule is the data of a `$RuleDefined` event. This one allows a username to be
registered again only after it was deregistered:

```json
{
  "rule": "username-registered-once",
  "on": "UserRegistered",
  "latest": [
    {"__eventType": "UserRegistered", "username": {"$event": "username"}},
    {"__eventType": "UserDeregistered", "username": {"$event": "username"}}
  ],
  "reject_if": [
    {"__eventType": "UserRegistered"}
  ]
}
```

When a `UserRegistered` event is saved, Orisun finds the latest registration or
deregistration of the same username. It rejects the save if that event was a
registration.

| Field | Meaning |
| --- | --- |
| `rule` | Name of the rule. The latest event for a name wins. |
| `on` | Event type that the rule judges. |
| `latest` | Criteria combined with OR. Fields inside one criterion are combined with AND. |
| `reject_if` | Reject when the latest match also satisfies one of these criteria. |
| `reject_unless` | Reject when the latest match satisfies none of these criteria, or when nothing matches. |

`{"$event": "username"}` stands for that field of the event being saved. Give a
rule either `reject_if` or `reject_unless`, not both. Rules compare by equality
only.

Save the rule like any other event:

```bash
grpcurl -plaintext -d @ localhost:5005 orisun.EventStore/SaveEventsV2 <<'EOF'
{
  "boundary": "users",
  "events": [{
    "event_type": "$RuleDefined",
    "data": "{\"rule\":\"username-registered-once\",\"on\":\"UserRegistered\",\"latest\":[{\"__eventType\":\"UserRegistered\",\"username\":{\"$event\":\"username\"}},{\"__eventType\":\"UserDeregistered\",\"username\":{\"$event\":\"username\"}}],\"reject_if\":[{\"__eventType\":\"UserRegistered\"}]}",
    "metadata": "{}"
  }]
}
EOF
```

- Save `$RuleDefined` with the same name to replace a rule.
- Save `$RuleRetired` with `{"rule": "username-registered-once"}` to end it.
- A rule judges the events saved after it, including later ones in the same save.
  It never judges events that already exist.
- If one event breaks a rule, the whole save is rejected. The gRPC error carries
  the reason `RULE_VIOLATION` and the rule's name.
- An event that lacks a field the rule refers to is rejected, because it cannot
  be shown to obey the rule.
- An unreadable `$RuleDefined` is rejected. Storing it would leave a rule that
  protects nothing.

Send decimal values that a rule compares as strings, such as `"10.50"`. Rules
accept JSON numbers only when they are plain 64-bit integers, because backends
can render other numbers differently.

## What a rule costs

An event type with no rules costs one lookup in memory. Each rule adds lookups of
the latest match while the boundary's write lock is held.

:::warning Index the fields in `latest` first
Without a suitable [index](./indexing), every save that the rule judges can scan
the boundary's history while other writers wait. In one SQLite benchmark with a
history of 10,000 to 23,000 events, one rule cost about 14 ms per save without an
index and 0.03 ms with one.
:::

Go applications can test a rule
against existing events and list the indexes it lacks with
[`DryRunRule`](../embedding/go#dry-run-a-rule).

## What a rule cannot do

- A rule sees one boundary.
- A rule sees only the latest match. It cannot count or add. Keep limits such as
  "at most 30 enrollments" in a command with a CCC observation.
- Rules are not access control. Anyone who can save to a boundary can define and
  retire its rules. See [Security](../operations/security).

## System events

Rule and index events share the log with application events, but queries do not
return them by accident. A criterion matches one only when it requires that type
by name:

```json
{"criteria": [{"tags": [{"key": "__eventType", "value": "$RuleDefined"}]}]}
```

This applies to reads, subscriptions, and consistency checks alike, and event
counts leave them out. The hidden types are `$RuleDefined`, `$RuleRetired`,
`$IndexDefined`, `$IndexReady`, `$IndexFailed`, `$IndexDropRequested`, and
`$IndexDropped`.

System events do take positions. Every boundary starts with five rules about its
index events, so the first application event is not at the first position.
Positions are ordered but not a count of the events you can read.
