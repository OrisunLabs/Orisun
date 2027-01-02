---
title: Writing Rules as Text
description: A short notation for rules, functions, event types, views, and reactions, and the tool that turns it into events.
---

Rules, functions, event types, views, and reactions are stored as JSON, which gets long. You
can write them as text instead, and turn the text into the events to save:

```text title="courses.rules"
# One seat for each student.
rule enroll on Enroll
  find course = last CourseOpened or Enrolled where course == event.course
  find enrollment = last Enrolled where course == event.course and student == event.student
  require "student is not enrolled": enrollment.student != event.student
  require "a seat is free": course.taken < course.capacity
  record Enrolled {
    course: event.course
    student: event.student
    capacity: course.capacity
    taken: course.taken + 1
  }

function daily-interest(principal, rate) = round(principal * rate / 365, 2, half_even)
```

Orisun itself reads only the JSON. Text is never stored, and adds nothing that
[rules](./rules), [expressions](./rule-expressions), [types](./event-types),
[views](./views), and [reactions](./reactions) cannot do.

## Convert

From a checkout of Orisun:

```bash
go run ./cmd/orisun-rules json courses.rules > courses.jsonl
go run ./cmd/orisun-rules text courses.jsonl
```

`json` writes one event per line, with its `event_type` and `data`. Save them like any
other event. `text` turns such lines back into text. The result defines exactly the same,
but comments and your own layout are gone, so keep the text file under version
control.

Each definition is checked as it would be when saved, and mistakes are reported with
their line. Whether a called function exists, and whether rules and views fit the types, is only checked
when you save.

Go applications can call `notation.Read` and `notation.Print` from
`github.com/OrisunLabs/Orisun/rules/notation` instead.

## Rules

A rule starts with its name and the event type it is for. Its parts can come in any
order:

| Text | Part |
| --- | --- |
| `id journal` | `id` |
| `each line in event.lines` or `each line in event.lines by account` | `each` |
| `find name = last ...` | One lookup |
| `let name = expression` | One named step |
| `when condition` | `when` |
| `require "what must be true": condition` | One requirement |
| `record EventType { field: expression }` | One fact |
| `record $RuleDefined = expression` | A definition, with all its fields from one object |
| `takes_over $RuleDefined, $RuleRetired` | `takes_over` |

A lookup names event types, then what must match. `any` stands for every type, and
another `or last` adds a criterion:

```text
find rate = last RateSet where from <= event.day
find item = last any where item == event.item
find change = last AccountOpened or AccountClosed where account == event.account
  or last BankClosed where bank == event.bank
```

The left side of `==`, `<=`, and `>=` is a field of the event to find. The right side is
an expression.

## Event types

An [event type](./event-types) lists its fields, then what it requires:

```text
type JournalPosted {
  journal: uuid version 7
  kind: "payment" or "reversal"
  note: optional text trimmed at most 200
  lines: list of {
    account: text at least 1
    amount: decimal places 2 at least "0.01"
  } at least 2
  tags: list of (text at most 20) at most 5
  rates: map of decimal
}
  require "a reversal has a note": event.kind != "reversal" or event.note != ""
```

Details follow the form they belong to. In `list of text at most 20`, each text has at
most 20 characters. With parentheses, as for `tags`, what follows them is about the list.

## Views

A [view](./views) starts with its name and its key. `index` and `derive` can be repeated:

```text
view open-orders by order
  index customer, placed_at
  on OrderPlaced
    set where order == event.order {
      customer: event.customer
      placed_at: event.at
      lines: 0
    }
  on LineAdded
    each line in event.lines
    when row.order == event.order
    set where order == event.order { lines: row.lines + 1 }
  on OrderShipped or OrderCancelled
    remove where order == event.order
  derive size = if row.lines < 10 then "small" else "large"
```

Each `on` is one handler. It can have `each`, `find`, `let`, and `when`, written as in a
rule, and ends with what it does:

| Text | Parts |
| --- | --- |
| `set where field == value and ... { field: expression }` | `rows` and `set` |
| `remove where field == value and ...` | `rows` and `remove` |

`on A or B` gives both types the same handler. If one event must do two things, write
two `on` parts for its type. They run in that order.

## Reactions

A [reaction](./reactions) names the view that it follows, when a row is due, and what to
save:

```text
reaction charge-fees for fees-to-charge
  due due in "Africa/Lagos"
  save ChargeFee {
    charge: row.charge
    account: row.account
  }
```

`due` is followed by a field of the row. Leave out `in` for UTC, and the whole line if every
row is due at once.

To save to another boundary, name it after `to`, and say what to save here `then`:

```text
reaction send-postings for to-send
  save PostJournal to ledger {
    journal: row.posting
  }
  then PostingSent {
    posting: row.posting
  }
```

## Expressions

| Text | JSON |
| --- | --- |
| `event.amount` | `{"$": "event.amount"}` |
| `"text"`, `12`, `true` | The same |
| `[a, b]`, `{name: a}` | A list, or an object |
| `a + b`, `a - b`, `a * b`, `a / b` | `$add`, `$subtract`, `$multiply`, `$divide` |
| `a == b`, `a != b` | `$equal`, and `$not` around it |
| `a < b`, `a <= b`, `a > b`, `a >= b` | `$less_than` and `$at_most`, with the sides swapped for the last two |
| `a and b`, `a or b`, `not a` | `$all`, `$any`, `$not` |
| `if a then b else c` | `$if` |
| `fold item in list from start next expression` | `$fold` |
| `round(a, 2, half_even)` | `$round` |
| `sum(event.lines.amount)` | `$sum` |
| `new_id(uuid)` | `$new_id` |
| `quote({limit: unquote(event.limit)})` | `$quote` and `$unquote` |
| `min(a, b)`, `add_days(date, 1)`, and so on | The operation with that name |
| `daily-interest(a, b)` | `$call` of your own function |

`*` and `/` bind tightest, then `+` and `-`, comparisons, `not`, `and`, and `or`.
`if` and `fold` reach as far as they can, so put them in parentheses inside another
operation.

Names can be given to steps before the value that uses them:

```text
function late-fee(owed, days) =
  weeks = round(days / 7, 0, up)
  fee = owed * "0.01" * weeks
  round(min(fee, 50), 2, half_up)
```

## Details

- Inside `quote(...)`, write JSON, not the short text. Fields need no quotes, and those with `$`
  need backticks: ``quote({`$`: "event.amount"})``.
- Line breaks and indentation have no meaning, except that fields of an object need
  a comma if they share a line. `#` starts a comment.
- Write decimals in quotes, such as `"0.01"`. They are text in JSON, too.
- Put spaces around `-` to subtract. Without them, `daily-interest` is one name.
- Write a name in backticks if it has other characters, such as `` `first name` ``, or if
  it could be taken for something else. For example, `` `min`(a, b) `` calls your own
  function `min`.
- The `(` of a call follows its name directly.
- Retiring a rule, function, type, view, or reaction has no text. Save the
  [retirement event](./rules#define-a-rule).
