---
title: Save, Query, and Rules
description: The two operations behind Orisun, and how a boundary enforces its own rules.
---

Orisun is a log with two operations:

- **Save** appends events if every check holds.
- **Query** reads matching events, once or continuously.

Rules, functions, [event types](./event-types), [views](./views), [reactions](./reactions), and
indexes are events in the same log. A boundary's history therefore shows what it enforces as well as what happened.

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
  "require": [
    {"username is free": {
      "$not": {"$equal": [{"$": "last.__eventType"}, "UserRegistered"]}
    }}
  ]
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
    "data": "{\"rule\":\"username-registered-once\",\"on\":\"UserRegistered\",\"find\":{\"last\":[{\"__eventType\":[\"UserRegistered\",\"UserDeregistered\"],\"username\":{\"$\":\"event.username\"}}]},\"require\":[{\"username is free\":{\"$not\":{\"$equal\":[{\"$\":\"last.__eventType\"},\"UserRegistered\"]}}}]}",
    "metadata": "{}"
  }]
}
EOF
```

You can also write rules as [short text](./rule-notation) and turn it into this JSON.
[Definition Format](./definition-format) lists every part of it.

- Save `$RuleDefined` with the same name to replace a rule.
- Save `$RuleRetired` with `{"rule": "username-registered-once"}` to end it.
- A rule judges later saves. It never judges events that already exist, or other
  events in the save that defines it.
- An unreadable `$RuleDefined` is refused with `INVALID_ARGUMENT`. Storing it
  would leave a rule that protects nothing.

## Requests and facts

A rule can also decide what happened. The caller then saves a **request**, such as
`Enroll`, and rules record **facts**, such as `Enrolled`:

```json
{
  "rule": "enroll",
  "on": "Enroll",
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
  "require": [
    {"student is not enrolled": {
      "$not": {"$equal": [{"$": "enrollment.student"}, {"$": "event.student"}]}
    }},
    {"a seat is free": {
      "$less_than": [{"$": "course.taken"}, {"$": "course.capacity"}]
    }}
  ],
  "record": [{
    "__eventType": "Enrolled",
    "course": {"$": "event.course"},
    "student": {"$": "event.student"},
    "capacity": {"$": "course.capacity"},
    "taken": {"$add": [{"$": "course.taken"}, 1]}
  }]
}
```

Suppose the course was opened with
`{"course": "go", "capacity": 30, "taken": 0}`. A caller saves `Enroll` with
`{"course": "go", "student": "ada"}`, and the log then holds two new events in one
save: the request exactly as sent, and an `Enrolled` fact with `"taken": 1`. The
caller needs no read and no observation. Each fact carries the running total, so
the next request needs only the latest one.

- If no rule applies to a request, it is stored like any other event, and nothing
  else happens. Callers in Go can [have it refused](#requests-that-need-a-rule).
- Callers cannot save a type that a rule records. This stays true after the rule
  is replaced or retired; otherwise retiring a rule would let callers forge facts.
- A rule cannot be `on` a type that a rule records. Facts trigger no rules.
- The metadata of a fact is the metadata of its request plus `$recorded_by`, which
  holds the rule's name and the position that defined it. Callers cannot send metadata
  fields that start with `$`.

:::warning Recording a type is permanent
As soon as a rule that records `Enrolled` is saved, every caller that still saves
`Enrolled` itself is refused, and this cannot be undone.
:::

## Parts of a rule

| Part | Question it answers |
| --- | --- |
| `rule` | What is the rule called? The latest definition of a name wins. |
| `on` | Which event type is it for? |
| `id` | Which field makes a repeated request the same request? See [Safe retries](#safe-retries). |
| `each` | Does it run once per item of a list? See [Lists](#lists). |
| `find` | Which earlier events matter? |
| `let` | Which values does the rule work out? See [Named steps](#named-steps). |
| `when` | Does the rule apply? If this condition is false, the rule is skipped and nothing is refused. |
| `require` | What must be true? This is a list of conditions, each with a name. They are checked in order, and the error names the first that does not hold. |
| `record` | Which facts follow? |
| `takes_over` | Which definitions does it record? See [Rules that record definitions](#rules-that-record-definitions). |

`rule` and `on` are required, along with at least one of `require`, `record`, or
`id`.

### References

`{"$": "name.field"}` stands for a field of something the rule has a name for:

- `event` is the event being saved.
- Each name in `find` is the event which that lookup found.
- The name in `each` is the current item.
- Each name in `let` is a value that the rule works out.

More names lead into objects: `event.customer.address.city`. If a field's own name
contains dots, such as `scopes.accountId`, the longest name that exists wins. Such
fields can also be read as the object that they spell. With `"fees.card"` and
`"fees.cash"` in an event, `event.fees` is an object with the fields `card` and `cash`.
Without a field, `{"$": "event"}` is the whole event.

`__eventType` and `__dateCreated` can be read from any event. All events of one
save share a `__dateCreated`, which Orisun sets. An embedding application can
[supply the clock](../embedding/go.md#supplying-the-clock).

### Lookups

Each entry of `find` returns the latest event that matches any of its criteria.
Every field in one criterion must match. A list of event types matches any of
them.

A field can have limits instead of one value. This finds the rate that was set
last among those that start on or before the day:

```json
{
  "rate": [{
    "__eventType": "RateSet",
    "from": {"$at_most": {"$": "event.day"}}
  }]
}
```

`$at_most` and `$at_least` can be combined. Limits must be dates, such as
`"2026-12-31"`, or JSON numbers, because databases cannot order numbers in text.
"Latest" always means saved last, not closest to the limit.

A lookup can use what another lookup found, for example to go from a proposal to
its loan. If the first one found nothing, neither does the second.

### Named steps

`let` names values that the rule works out itself. They can be used in every other
part, and a step can use other steps in any order:

```json
{
  "rule": "pay",
  "on": "PayDebt",
  "find": {
    "debt": [{"__eventType": "DebtChanged", "debt": {"$": "event.debt"}}]
  },
  "let": {
    "journal": {"$new_id": "uuid"},
    "to_interest": {"$min": [{"$": "event.amount"}, {"$": "debt.interest"}]}
  },
  "record": [
    {
      "__eventType": "DebtPaid",
      "debt": {"$": "event.debt"},
      "journal": {"$": "journal"},
      "interest": {"$": "to_interest"}
    },
    {
      "__eventType": "JournalPosted",
      "journal": {"$": "journal"},
      "amount": {"$": "event.amount"}
    }
  ]
}
```

A step has one value wherever it is used, so both facts above hold the same
journal id. `{"$new_id": "uuid"}` can be used only in `let` and `record`, and no
lookup can depend on it.

### Expressions

Conditions and values are [expressions](./rule-expressions): they compare,
calculate, work with dates and lists, and call functions that the application
defines.

## Lists

`each` runs a rule for every item of a list in the event. With `by`, it runs once
for every group of items that share a field. These three rules post a journal with
any number of lines:

```json
{
  "rule": "journal-balances",
  "on": "PostJournal",
  "id": "journal",
  "require": [
    {"debits equal credits": {
      "$equal": [{"$sum": "event.lines.debit"}, {"$sum": "event.lines.credit"}]
    }}
  ]
}
```

```json
{
  "rule": "line-amounts",
  "on": "PostJournal",
  "each": {"line": {"in": "event.lines"}},
  "require": [
    {"debit is not negative": {"$at_most": [0, {"$": "line.debit"}]}},
    {"credit is not negative": {"$at_most": [0, {"$": "line.credit"}]}}
  ]
}
```

```json
{
  "rule": "post-account",
  "on": "PostJournal",
  "each": {"line": {"in": "event.lines", "by": "account"}},
  "find": {
    "account": [{
      "__eventType": ["AccountOpened", "AccountPosted"],
      "account": {"$": "line.account"}
    }]
  },
  "require": [
    {"enough money": {
      "$at_most": [
        {"$sum": "line.debit"},
        {"$add": [{"$": "account.balance"}, {"$sum": "line.credit"}]}
      ]
    }}
  ],
  "record": [{
    "__eventType": "AccountPosted",
    "journal": {"$": "event.journal"},
    "account": {"$": "line.account"},
    "balance": {
      "$subtract": [
        {"$add": [{"$": "account.balance"}, {"$sum": "line.credit"}]},
        {"$sum": "line.debit"}
      ]
    }
  }]
}
```

The last rule records one `AccountPosted` for each account, even when several
lines name it. Inside a group, a rule can read only the `by` field and totals,
because other fields can differ between items. An empty list runs the rule zero
times; a missing one refuses the save.

## Several rules and several requests

- Every rule for a request sees the log as it was before that request, so the
  order of rules never matters.
- Requests in one save run in the order sent. Each sees the requests before it
  and their facts.
- If anything is refused, nothing in the save is stored.
- The save is refused if one lookup matches facts from two rules, or from two
  items or groups of one rule. Both would have started from the same state, and
  one change would be lost.
- That check covers only facts that a lookup of the same request matches. Give
  each kind of running total one rule that records it.

## Requests that need a rule

Orisun cannot tell a request from any other event. If a boundary lacks the rule for
`Enroll`, it stores the request, and nobody gets enrolled. To have the save refused
instead, set `needs_rule` on the event in [`SaveEventsV2`](../api/eventstore#saveeventsv2):

```json
{"event_type": "Enroll", "data": "{\"course\":\"go\",\"student\":\"ada\"}", "needs_rule": true}
```

When you [embed Orisun in Go](../embedding/go), it is `NeedsRule`:

```go
_, err := store.SaveEventsV2(ctx, []orisun.EventWithMapTags{{
    EventType: "Enroll",
    Data:      map[string]any{"course": "go", "student": "ada"},
    NeedsRule: true,
}}, "courses", nil)
```

The error has the code `FAILED_PRECONDITION` and the reason `RULE_MISSING`. A rule whose
`when` is false, or whose `each` list is empty, does not count.

:::warning Check the server first
Servers before v0.19.0 ignore `needs_rule` and store the request. Make sure that
[`GetServerInfo`](../api/eventstore#getserverinfo) reports `SERVER_CAPABILITY_DEFINITIONS`.
:::

## Safe retries

A caller that loses the reply cannot know whether its save was stored. Name the
field that identifies the request in `id`, as `journal-balances` does above. The
caller can then send the same save again:

- If that `id` is already in the log and the events are the same, the save
  succeeds with the position of the original. Nothing is stored twice.
- If the events differ, the save is refused.

All events in the save are compared, in order. Metadata is not, because trace ids
change between attempts. This check runs before CCC observations, so a retry can
carry the same observation as the original.

## Rules that record definitions

A fact can be a definition, such as `$RuleDefined`. This way, a change to your rules can need
the approval of a second person. Suppose `ProposeChange` records a `ChangeProposed` fact with
the new rule in its `definition` field. Then this rule answers the approval:

```json
{
  "rule": "approve-rule",
  "on": "ApproveChange",
  "id": "change",
  "find": {
    "proposal": [{"__eventType": "ChangeProposed", "change": {"$": "event.change"}}]
  },
  "require": [
    {"a second person approves": {"$not": {"$equal": [{"$": "proposal.by"}, {"$": "event.by"}]}}}
  ],
  "record": [{"__eventType": "$RuleDefined", "$fields": {"$": "proposal.definition"}}],
  "takes_over": ["$RuleDefined"]
}
```

- `$fields` gives all fields of the definition at once. Only definitions have it.
- The definition is checked as if a caller had saved it. If it does not fit, the approval is
  refused.
- It applies to saves after this one.
- Every definition and retirement of a rule, function, type, view, or reaction can be recorded.
  Index events cannot.

A rule can also write the definition itself. Put it in `$quote`, which keeps its expressions as
they are, and use `$unquote` for what comes from the request:

```json
{
  "rule": "set-limit",
  "on": "SetLimit",
  "record": [{"__eventType": "$RuleDefined", "$fields": {"$quote": {
    "rule": {"$unquote": {"$join": [["limit", {"$": "event.account"}], "/"]}},
    "on": "Withdraw",
    "when": {"$equal": [{"$": "event.account"}, {"$unquote": {"$": "event.account"}}]},
    "require": [
      {"the amount is within the limit": {"$at_most": [{"$": "event.amount"}, {"$unquote": {"$": "event.limit"}}]}}
    ]
  }}}],
  "takes_over": ["$RuleDefined"]
}
```

A `SetLimit` for account `a` with the limit `100` records the rule `limit/a`. Its condition is still
`{"$at_most": [{"$": "event.amount"}, 100]}`, and is checked for each `Withdraw`. Without `$quote`, the
condition would be worked out once, for the `SetLimit`, so Orisun refuses such a rule.

:::danger Nobody can save these definitions directly again
This is permanent, and it includes you. If the rule has a mistake that lets nobody approve
anything, the boundary's rules can never change again. So `takes_over` has to name each
definition that the rule records, as a confirmation. Try the whole flow in another boundary
first.
:::

Take over everything that matters in one save. If callers can still save `$FunctionDefined`,
for example, they can change a function that your rules call. If they can still save
`$RuleRetired`, they can end any rule except the last one that records a definition, which
Orisun keeps.

Orisun does not know who sent a request. In the example, your application has to make sure that
`by` is true.

## When a rule refuses a save

The gRPC status is `FAILED_PRECONDITION` with the reason `RULE_VIOLATION`. The
error's metadata holds `rule` and `event_type`, plus `requirement` when a named
condition did not hold. Repeating the save does not help unless the state changes.

When you embed Orisun in Go, read both from the error:

```go
var refusal interface {
    Reason() string
    Metadata() map[string]string
}
if errors.As(err, &refusal) && refusal.Reason() == "RULE_VIOLATION" {
    fmt.Println(refusal.Metadata()["requirement"])
}
```

A request without the form of its [event type](./event-types) is refused with
`INVALID_ARGUMENT` instead, because no change of state would make it acceptable.

## What a rule costs

An event type with no rules costs one lookup in memory. Calculations have a
[limit](./rule-expressions#limits). Rules look up earlier
events while the boundary's write lock is held.

:::warning Index the fields in `find` and `id` first
Without a suitable [index](./indexing), every save that the rule judges can scan
the boundary's history while other writers wait. In one SQLite benchmark, a rule
with one lookup cost about 10 ms per save without an index and 0.025 ms with one.
:::

On PostgreSQL, saves that are committed together share their lookups. Two things
add database round trips while the lock is held: lookups that depend on other
lookups, and requests that depend on an earlier save in the same group. If a
PostgreSQL index has a [condition](./indexing#partial-index), put the condition on the event
type. An index with a condition on another looked-up field may not be used.

Test a rule against existing events, and list the indexes it lacks, with `DryRunRule` over
[gRPC](../api/eventstore#try-a-definition) or [in Go](../embedding/go#dry-run-a-rule).

## What a rule cannot do

- See more than one boundary.
- Count or add up earlier events. Record a running total in each fact instead, as
  `taken` and `balance` do above.
- Leave a field out of a fact when its value is missing, unless the fact has an
  [event type](./event-types) that makes the field optional. Otherwise, give it another
  value with [`$default`](./rule-expressions#choices-and-missing-values).
- Start work by itself. Rules run only when an event is saved. A [reaction](./reactions)
  can save one.
- Control access. Anyone who can save to a boundary can define and retire its
  rules, functions, types, views, and reactions, unless a rule
  [took that over](#rules-that-record-definitions). See [Security](../operations/security).

## System events

Rule, function, type, view, reaction, and index events share the log with application events, but
queries do not return them by accident. A criterion matches one only when it requires that type
by name:

```json
{"criteria": [{"tags": [{"key": "__eventType", "value": "$RuleDefined"}]}]}
```

This applies to reads, subscriptions, and consistency checks alike, and event
counts leave them out.

Every event type that starts with `$` is a system event. Callers can save only these:

- `$RuleDefined`, `$FunctionDefined`, `$TypeDefined`, `$ViewDefined`, and `$ReactionDefined`
- `$RuleRetired`, `$FunctionRetired`, `$TypeRetired`, `$ViewRetired`, and `$ReactionRetired`
- `$IndexDefined` and `$IndexDropRequested`

Only Orisun itself saves the others, which report what it did: `$ViewReady`, `$ViewFailed`,
`$ReactionBlocked`, `$IndexReady`, `$IndexFailed`, `$IndexDropped`, and, in the admin boundary,
`$BoundaryCreated`, `$BoundaryActivated`, and `$BoundaryProvisioningFailed`. Callers can also not
use `$` at the start of a definition's name or of a metadata field. The names of Orisun's own rules
start with it.

System events do take positions. Every boundary starts with five rules about its
index events, so the first application event is not at the first position.
Positions are ordered but not a count of the events you can read.
