---
title: Views
description: Define lists and lookups as events, and let Orisun keep their rows up to date from the log.
---

A view is a set of rows that Orisun works out from the events of a boundary, such as
every account with its balance. You save a definition, and Orisun builds the rows from
the whole history, then keeps them up to date. There is no projector to run and no
checkpoint to store.

Any client can define a view, and read it with `Query` over [gRPC](../api/eventstore#read-a-view)
or [in Go](../embedding/go#reading-a-view).

## Define a view

As [short text](./rule-notation):

```text
view accounts by account
  index customer, opened_on
  on AccountOpened
    find customer = last CustomerRegistered where customer == event.customer
    set where account == event.account {
      customer: event.customer
      customer_name: customer.name
      opened_on: event.day
      balance: 0
    }
  on AccountPosted
    set where account == event.account {
      balance: row.balance + event.amount
    }
  on CustomerRenamed
    set where customer == event.customer { customer_name: event.name }
  on AccountClosed or AccountMerged
    remove where account == event.account
  derive overdrawn = row.balance < 0
```

The text becomes the data of a `$ViewDefined` event:

```json
{
  "view": "accounts",
  "key": ["account"],
  "indexes": [["customer", "opened_on"]],
  "on": {
    "AccountOpened": {
      "find": {
        "customer": [{
          "__eventType": "CustomerRegistered",
          "customer": {"$": "event.customer"}
        }]
      },
      "rows": {"account": {"$": "event.account"}},
      "set": {
        "customer": {"$": "event.customer"},
        "customer_name": {"$": "customer.name"},
        "opened_on": {"$": "event.day"},
        "balance": 0
      }
    },
    "AccountPosted": {
      "rows": {"account": {"$": "event.account"}},
      "set": {"balance": {"$add": [{"$": "row.balance"}, {"$": "event.amount"}]}}
    },
    "CustomerRenamed": {
      "rows": {"customer": {"$": "event.customer"}},
      "set": {"customer_name": {"$": "event.name"}}
    },
    "AccountClosed": {"rows": {"account": {"$": "event.account"}}, "remove": true},
    "AccountMerged": {"rows": {"account": {"$": "event.account"}}, "remove": true}
  },
  "derive": {"overdrawn": {"$less_than": [{"$": "row.balance"}, 0]}}
}
```

- Save `$ViewDefined` with the same name to replace a view.
- Save `$ViewRetired` with `{"view": "accounts"}` to remove it.
- [Preview](../api/eventstore#try-a-definition) a view to see its rows, and the
  event indexes it lacks, before you save it.
- A definition that cannot work is refused when you save it, for example if it reads a
  field that an [event type](./event-types) does not have.

## Parts of a view

| Part | Meaning |
| --- | --- |
| `view` | The name. The latest definition of a name wins. |
| `key` | The fields that identify a row. |
| `indexes` | Lists of up to 16 fields that rows are often found or put in order by. |
| `on` | What each type of event does. One type can have a list of several handlers, which run in order. |
| `derive` | Fields worked out from the row after every change. They read `row`, but not each other. |

Each handler in `on` has these parts:

| Part | Meaning |
| --- | --- |
| `each`, `find`, `let` | As in a [rule](./rules#parts-of-a-rule). |
| `rows` | Which rows the event is about: fields and what they equal. Required. |
| `when` | Whether a row is changed. It is tested for each row. |
| `set` | The fields to change. All others stay as they are. |
| `remove` | `true` to remove the rows instead of changing them. |

Either `set` or `remove` is required. `when` and `set` can use `row`, which is the row
before the change. `rows` and `find` cannot.

### Which rows change

If `rows` gives the whole key, it names one row. `set` creates that row if it does not
exist yet. In the example, an `AccountPosted` for an account that was never opened would
therefore create a row. To prevent that, test for a field that every row has:

```text
  on AccountPosted
    when row.account == event.account
    set where account == event.account { balance: row.balance + event.amount }
```

If `rows` gives other fields, it names every existing row that matches and never
creates one. An index, or the key, must start with those fields.

### Missing values

A missing value is treated the same way everywhere:

- In a lookup, it finds nothing.
- In `rows`, it names no row, so nothing changes.
- In `set`, it takes the field away.

Calculating with a missing value is an error. Give it a value with
[`default`](./rule-expressions#choices-and-missing-values), such as
`default(row.count, 0) + 1`.

### Lookups

A lookup sees only the events before the one being applied. The rows are therefore the
same whether they were built as the events arrived or later from history. For the same
reason, a view cannot create new ids.

:::warning Index the fields in `find` first
Each lookup searches the log. Without a suitable [index](./indexing) on events, building
the view can scan the boundary's history once for every event.
:::

## Building

Saves never wait for views. Events that save successfully reach the rows shortly
afterwards, in order, and each one is applied exactly once. A reader that needs its own
write can [wait for it](../api/eventstore#read-a-view).

When you save a definition, Orisun builds its rows beside those of the earlier one.
Readers see the earlier rows until the new ones are complete. Then `$ViewReady` is saved
and the earlier rows are deleted.

A view uses the [functions](./rule-expressions#functions) that existed when it was
defined. To use a changed function, save the view again.

### When a view stops

If an event cannot be applied, for example because it adds a number to text, the view
stops for good, and Orisun saves a `$ViewFailed` event with the event's position and the
reason. Saves continue as normal.

- If an earlier definition is being read, it stays readable.
- If the view that is being read stops, reads are refused with `FAILED_PRECONDITION`
  and the reason.

To continue, save a definition that can apply the event.

## Storage

Rows are not part of the log and can always be built again.

- **SQLite** keeps them in `{boundary}.views.db`. Backups do not need this file. You can
  delete it while Orisun is stopped, and views are then built again.
- **PostgreSQL** keeps them in tables of the boundary's schema whose names start with
  `orisun_view_`. Do not change them.

## What a view cannot do

- See more than one boundary.
- Start work by itself. A [reaction](./reactions) can do that for each row.
- Take part in a rule. Rules look up events, because the rows can be slightly behind.
- Serve as the observation of a save. Use a [query for
  events](./command-context-consistency) for that.
