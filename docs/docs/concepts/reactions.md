---
title: Reactions
description: Have Orisun save a request by itself for each row of a view, at once or on a date.
---

A reaction does work that nobody asks for, such as charging a monthly fee. It follows a
[view](./views) whose rows are work to do, and saves a request for each row that is due.
The request goes through the [rules](./rules) like any other. The facts that follow change
the view, and so take the row off the list or move it to its next date.

## Define a reaction

Suppose the view `fees-to-charge` has a row for each account, with the next fee to charge.
As [short text](./rule-notation):

```text
view fees-to-charge by account
  index due
  on AccountOpened
    set where account == event.account {
      charge: event.firstCharge
      period: event.firstPeriod
    }
  on FeeCharged
    set where account == event.account {
      charge: event.nextCharge
      period: event.nextPeriod
    }
  on AccountClosed
    remove where account == event.account
  derive due = add_days(row.period, 1)

reaction charge-fees for fees-to-charge
  due due in "Africa/Lagos"
  save ChargeFee {
    charge: row.charge
    account: row.account
    period: row.period
  }
```

The reaction becomes the data of a `$ReactionDefined` event:

```json
{
  "reaction": "charge-fees",
  "for": "fees-to-charge",
  "due": "due",
  "time_zone": "Africa/Lagos",
  "save": {
    "__eventType": "ChargeFee",
    "charge": {"$": "row.charge"},
    "account": {"$": "row.account"},
    "period": {"$": "row.period"}
  }
}
```

| Part | Meaning |
| --- | --- |
| `reaction` | The name. The latest definition of a name wins. |
| `for` | The view to follow. |
| `due` | The field that says when a row is due. Without it, every row is due at once. |
| `time_zone` | Where a date begins. Without it, UTC. |
| `save` | The request. Its fields are [expressions](./rule-expressions) that use `row`. |
| `to`, `then` | Another boundary that gets the request, and what to save here afterwards. See [Another boundary](#another-boundary). |

`due` can hold a date, which is due when that day begins, or a moment, such as
`"2026-12-31T17:30:00Z"`. A row without the field, or with something else in it, is never
due. An index of the view must start with the field.

:::warning A new reaction begins with every row that is due
That can be years of work. [Preview](#preview) a reaction before you save it.
:::

- Save `$ReactionDefined` with the same name to replace a reaction.
- Save `$ReactionRetired` with `{"reaction": "charge-fees"}` to end it. Nothing is saved
  for it afterwards.

## A request counts once

Orisun can send the same request again, for example if a server stops before it learns
that a save succeeded. So the request needs a rule with an
[`id`](./rules#safe-retries), which recognizes the repetition. That id has to come from
the row. In the example, the rule for `ChargeFee` has `id charge`, and each `FeeCharged`
fact carries a new id for the next charge:

```text
rule charge-fee on ChargeFee
  id charge
  find last = last AccountOpened or FeeCharged where account == event.account
  require "it is the next charge":
    default(last.nextCharge, last.firstCharge) == event.charge
  record FeeCharged {
    account: event.account
    period: event.period
    nextPeriod: add_days(add_months(add_days(event.period, 1), 1), -1)
    nextCharge: new_id(uuid)
  }
```

Orisun refuses a reaction without such a rule. It also refuses to retire the rule or the
view while a reaction needs them.

If a server was off for three months, each charge makes the next one due at once, until
the account has caught up.

## Another boundary

A reaction can save its request to another boundary. Suppose a bank keeps its customers in
`bank` and its ledger in `ledger`. In `bank`, a view lists the postings that the ledger does
not have yet:

```text
view to-send by posting
  on PostingOrdered
    set where posting == event.posting {
      lines: event.lines
    }
  on PostingSent
    remove where posting == event.posting

reaction send-postings for to-send
  save PostJournal to ledger {
    journal: row.posting
    lines: row.lines
  }
  then PostingSent {
    posting: row.posting
  }

rule posting-sent on PostingSent
  id posting
```

Once `ledger` has accepted `PostJournal`, Orisun saves `PostingSent` in `bank`, which takes
the row off the list. In JSON, `to` holds the name of the boundary and `then` has the same
form as `save`.

Nothing covers both boundaries at once:

- The two saves happen one after the other. If a server stops in between, the request is sent
  again. So both types need a rule with an `id` that comes from the row, each in the
  boundary that gets it.
- A rule sees only its own boundary. If a decision needs something from the other one, send it
  along with the request.
- Orisun cannot check the rules of the other boundary when you save the reaction.
  [Preview](#preview) does check them. If they do not fit, or no longer do, the rows are
  blocked until they fit again.
- A request that is already on its way when you retire the reaction can still arrive.

To get an answer, define the same in the other direction. The rules of `ledger` record
`JournalPosted`, or a fact such as `PostingRefused` with the reason. A view lists those
facts, and a reaction sends each one to `bank`. Record an expected failure as a fact here,
too. A refusal only blocks the row, and `bank` never learns why.

## When a request is refused

The row stays, and the other rows go on. Orisun saves one `$ReactionBlocked` event for
each refused request:

```json
{
  "reaction": "charge-fees",
  "definition": {"commit_position": 41, "prepare_position": 40},
  "row": ["a-17"],
  "event_type": "ChargeFee",
  "request": {"account": "a-17", "charge": "0198...", "period": "2026-01-31"},
  "reason": "rule \"charge-fee\" refuses ChargeFee: ..."
}
```

It tries again after a second, then after twice as long each time, up to an hour. It tries
at once when the row changes, or when a rule, function, or type does.

A request is also blocked if it was saved and the row still asks for the same one. Some
event has to change the row. That can be a fact, or the request itself. With `to`, it can only be `then` or a fact that follows from it.

Everything about a reaction, including `$ReactionBlocked`, is saved in its own boundary. If the
other boundary does not exist or is not active, its rows are blocked after 30 seconds.

A refusal is for what should not happen. If a failure is expected, such as an account
without enough money, have the rule record it as a fact and let the view decide what
comes next.

## How it runs

- One server works on the reactions of a boundary at a time. If it stops, another one
  takes over.
- Requests are sent in order of their due date, several at once, so do not rely on their
  order.
- The time is that of the events, which an embedding application can
  [supply](../embedding/go#supplying-the-clock).
- Each request has the metadata `{"$sent_by": {"reaction": "charge-fees"}}`, and its facts have
  it, too. If the reaction saves to another boundary, `$sent_by` also has the `boundary` that it
  is defined in. Callers cannot send this metadata themselves.
- A reaction never ends by itself. If each request makes a new row that is due at once, it
  goes on until you retire it.

## Preview

You can see what a reaction would do before it does it: which requests it would save now, and
how many. Call `PreviewReaction` over [gRPC](../api/eventstore#try-a-definition) or
[in Go](../embedding/go#preview-views-and-reactions).
