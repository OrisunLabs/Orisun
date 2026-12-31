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

| Check | Supplied by | Question | When it fails |
| --- | --- | --- | --- |
| [CCC observation](./command-context-consistency) | The caller, with each save | Is the latest match still at the position I read? | `ALREADY_EXISTS`: read again and decide again |
| Rule | The log | Is this event allowed, given what has happened? | `FAILED_PRECONDITION`: the event is not allowed in the current state |

Use an observation to protect a decision that your application makes. Use a rule
to let the boundary decide, for every writer, including one that sends no
observation.

## Define a rule

A rule is the data of a `$RuleDefined` event. This one allows a username to be
registered again only after it was deregistered:

```json
{
  "rule": "username-registered-once",
  "on": "UserRegistered",
  "find": {
    "last": [{
      "__eventType": ["UserRegistered", "UserDeregistered"],
      "username": {"$": "event.username"}
    }]
  },
  "require": {
    "username is free": {
      "$not": {"$equal": [{"$": "last.__eventType"}, "UserRegistered"]}
    }
  }
}
```

When a `UserRegistered` event is saved, Orisun finds the latest registration or
deregistration of the same username. It refuses the save if that event was a
registration.

Save the rule like any other event:

```bash
grpcurl -plaintext -d @ localhost:5005 orisun.EventStore/SaveEventsV2 <<'EOF'
{
  "boundary": "users",
  "events": [{
    "event_type": "$RuleDefined",
    "data": "{\"rule\":\"username-registered-once\",\"on\":\"UserRegistered\",\"find\":{\"last\":[{\"__eventType\":[\"UserRegistered\",\"UserDeregistered\"],\"username\":{\"$\":\"event.username\"}}]},\"require\":{\"username is free\":{\"$not\":{\"$equal\":[{\"$\":\"last.__eventType\"},\"UserRegistered\"]}}}}",
    "metadata": "{}"
  }]
}
EOF
```

- Save `$RuleDefined` with the same name to replace a rule.
- Save `$RuleRetired` with `{"rule": "username-registered-once"}` to end it.
- A rule judges the saves that come after it. It does not judge events that
  already exist, or other events in the save that defines it.
- An unreadable `$RuleDefined` is refused with `INVALID_ARGUMENT`. Storing it
  would leave a rule that protects nothing.

## Check a running total

A rule compares an event with the latest earlier ones, so a limit needs an event
that already holds the total. The caller works out the new total and saves it in
the event. The rule checks it:

```json
{
  "rule": "enroll",
  "on": "Enrolled",
  "find": {
    "course": [{
      "__eventType": ["CourseOpened", "Enrolled"],
      "course": {"$": "event.course"}
    }],
    "enrollment": [{
      "__eventType": "Enrolled",
      "course": {"$": "event.course"},
      "student": {"$": "event.student"}
    }]
  },
  "require": {
    "student is not enrolled": {
      "$not": {"$equal": [{"$": "enrollment.student"}, {"$": "event.student"}]}
    },
    "a seat is free": {
      "$less_than": [{"$": "course.taken"}, {"$": "course.capacity"}]
    },
    "capacity stays the same": {
      "$equal": [{"$": "event.capacity"}, {"$": "course.capacity"}]
    },
    "total is right": {
      "$equal": [{"$": "event.taken"}, {"$add": [{"$": "course.taken"}, 1]}]
    }
  }
}
```

Suppose the course was opened with
`{"course": "go", "capacity": 30, "taken": 0}`. The first caller saves `Enrolled`
with `{"course": "go", "student": "ada", "capacity": 30, "taken": 1}`. Any other
value of `taken` is refused, whoever sends it.

If two callers both read `"taken": 1` and save `"taken": 2`, only the first save is
accepted. To tell this case from an enrollment that is not allowed, send a
[CCC observation](./command-context-consistency) of the course with the save.
Observations are checked before rules, so the second caller gets
`ALREADY_EXISTS`: read again and decide again.

## Parts of a rule

| Part | Question it answers |
| --- | --- |
| `rule` | What is the rule called? The latest definition of a name wins. |
| `on` | Which event type is it for? |
| `each` | Does it run once per item of a list? See [Lists](#lists). |
| `find` | Which earlier events matter? |
| `when` | Does the rule apply? If this condition is false, the rule is skipped and nothing is refused. |
| `require` | What must be true? Each condition has a name, which the error reports. |

`rule`, `on`, and `require` are required. A definition with a part that is not in
this table is refused.

### References

`{"$": "name.field"}` stands for a field of something the rule has a name for:

- `event` is the event being saved.
- Each name in `find` is the event which that lookup found.
- The name in `each` is the current item.

`__eventType` and `__dateCreated` can be read from any event. All events of one
save share a `__dateCreated`, which Orisun sets. An embedding application can
[supply the clock](../embedding/go.md#supplying-the-clock).

### Lookups

Each entry of `find` returns the latest event that matches any of its criteria.
All fields in one criterion must be equal. A list of event types matches any of
them.

A lookup can use what another lookup found, for example to go from a proposal to
its loan. If the first one found nothing, neither does the second.

### Expressions

| Expression | Result |
| --- | --- |
| `{"$equal": [a, b]}` | True if both values are equal |
| `{"$less_than": [a, b]}`, `{"$at_most": [a, b]}` | True if `a < b`, or `a <= b` |
| `{"$not": condition}` | True if the condition is false |
| `{"$any": [condition, ...]}` | True if at least one condition is true |
| `{"$add": [a, b]}`, `{"$subtract": [a, b]}` | Sum, or difference |
| `{"$min": [a, b]}` | The smaller number |
| `{"$sum": "event.lines.amount"}` | Total of a field over a list or group |

All conditions in `require` must hold, so there is no "and" operator.

**Missing values.** A missing field, a `null`, and a field of a lookup that found
nothing all equal nothing. `$equal` is then false, and `$not` around it is true.
Comparing the size of a missing value, or calculating with one, refuses the save,
because the event cannot be shown to obey the rule.

**Numbers.** Calculations use whole numbers and are exact. A number can be JSON,
such as `1050`, or text, such as `"1050"`. If any input is text, the result is
text. Results in JSON numbers must fit 64 bits; text can hold up to 1,000 digits.
Express money in its smallest unit, such as cents.

Decimals can be compared for equality only, and must be sent as text, such as
`"10.50"`.

## Lists

`each` runs a rule for every item of a list in the event. With `by`, it runs once
for every group of items that share a field. These three rules guard a journal
with any number of lines:

```json
{
  "rule": "journal-balances",
  "on": "JournalPosted",
  "require": {
    "debits equal credits": {
      "$equal": [{"$sum": "event.lines.debit"}, {"$sum": "event.lines.credit"}]
    }
  }
}
```

```json
{
  "rule": "line-amounts",
  "on": "JournalPosted",
  "each": {"line": {"in": "event.lines"}},
  "require": {
    "debit is not negative": {"$at_most": [0, {"$": "line.debit"}]},
    "credit is not negative": {"$at_most": [0, {"$": "line.credit"}]}
  }
}
```

```json
{
  "rule": "enough-money",
  "on": "JournalPosted",
  "each": {"line": {"in": "event.lines", "by": "account"}},
  "find": {
    "account": [{
      "__eventType": ["AccountOpened", "AccountPosted"],
      "account": {"$": "line.account"}
    }]
  },
  "require": {
    "enough money": {
      "$at_most": [
        {"$sum": "line.debit"},
        {"$add": [{"$": "account.balance"}, {"$sum": "line.credit"}]}
      ]
    }
  }
}
```

The last rule runs once for each account, even when several lines name it. It
reads the balance from the account's latest `AccountPosted`, which the caller saves
with the journal and another rule checks as a running total.

Inside a group, a rule can read only the `by` field and totals, because other
fields can differ between items. An empty list runs the rule zero times; a missing
one refuses the save.

## Several rules and several events

- Every rule for an event sees the log as it was before that event, so the order
  of rules never matters.
- Events in one save are judged in the order sent. Each sees the ones before it.
- If any event is refused, nothing in the save is stored.

## When a rule refuses a save

The gRPC status is `FAILED_PRECONDITION` with the reason `RULE_VIOLATION`. The
error's metadata holds `rule` and `event_type`, plus `requirement` when a named
condition did not hold. Repeating the save does not help unless the state changes.

After a lost reply, the first attempt may have been stored. A rule can then refuse
the second one, for example because the student is already enrolled. See
[Idempotency and retry](../patterns/idempotency-and-retry) for how to tell.

## What a rule costs

An event type with no rules costs one lookup in memory. Rules look up earlier
events while the boundary's write lock is held.

:::warning Index the fields in `find` first
Without a suitable [index](./indexing), every save that the rule judges can scan
the boundary's history while other writers wait. In one SQLite benchmark, a rule
with one lookup cost about 10 ms per save without an index and 0.025 ms with one.
:::

On PostgreSQL, saves that are committed together share their lookups. Two things
add database round trips while the lock is held: lookups that depend on other
lookups, and events that depend on an earlier save in the same group. If a
PostgreSQL index has a [condition](./indexing#partial-index), put the condition on the event
type. An index with a condition on another looked-up field may not be used.

Go applications can test a rule against existing events and list the indexes it
lacks with [`DryRunRule`](../embedding/go#dry-run-a-rule).

## What a rule cannot do

- See more than one boundary.
- Count or add up earlier events. Store a [running total](#check-a-running-total)
  in each event instead.
- Look ahead. A rule sees earlier events only, so it cannot require that another
  event follows.
- Add events or change them. The caller sends every event that is stored.
- Compare times, or calculate with fractions or percentages.
- Start work by itself. Rules run only when a caller saves an event.
- Control access. Anyone who can save to a boundary can define and retire its
  rules. See [Security](../operations/security).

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
