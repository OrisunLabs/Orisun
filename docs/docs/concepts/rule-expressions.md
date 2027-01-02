---
title: Rule Expressions
description: How rules compare, calculate, work with dates and lists, and call functions that an application defines.
---

An expression is JSON that stands for a value. [Rules](./rules) use expressions in
every part, and functions are made of them. For example, this is the interest of
one day, rounded to cents:

```json
{
  "$round": [
    {"$divide": [{"$multiply": [{"$": "loan.principal"}, {"$": "loan.rate"}]}, 365]},
    2,
    "half_even"
  ]
}
```

- An object with one key that starts with `$` is an operation, or a
  [reference](./rules#references).
- Any other object or list is written as itself, and can contain expressions.
- Strings, numbers, and booleans stand for themselves.

Larger expressions are easier to write and review as [short text](./rule-notation),
where the same one is `round(loan.principal * loan.rate / 365, 2, half_even)`.

A definition is refused with `INVALID_ARGUMENT` if an operation could never work,
such as adding a condition to a number.

## Conditions

| Expression | True if |
| --- | --- |
| `{"$equal": [a, b]}` | Both single values are equal |
| `{"$less_than": [a, b]}`, `{"$at_most": [a, b]}` | `a < b`, or `a <= b`, for numbers, dates, or moments |
| `{"$not": condition}` | The condition is false |
| `{"$any": [condition, ...]}` | At least one condition is true |
| `{"$all": [condition, ...]}` | Every condition is true |

A condition is a value, `true` or `false`, so it can be named or recorded.

## Choices and missing values

| Expression | Result |
| --- | --- |
| `{"$if": [condition, a, b]}` | `a` if the condition is true, otherwise `b` |
| `{"$default": [a, b]}` | `a`, or `b` if `a` is missing |

A field that does not exist, a `null`, and a field of a lookup that found nothing
are all missing. A missing value equals nothing: `$equal` is false, and `$not`
around it is true. Any other use of a missing value refuses the save, because the
event cannot be shown to obey the rule.

## Numbers

| Expression | Result | Decimal places |
| --- | --- | --- |
| `{"$add": [a, b]}`, `{"$subtract": [a, b]}` | Sum, or difference | The larger of both |
| `{"$multiply": [a, b]}` | Product | Those of `a` plus those of `b` |
| `{"$divide": [a, b]}` | Exact quotient | None until it is rounded |
| `{"$min": [a, b]}`, `{"$max": [a, b]}` | The smaller, or larger; also for dates and moments | Those of the result |
| `{"$round": [a, places, how]}` | `a` rounded | `places` |
| `{"$sum": "event.lines.amount"}` | Total of a field over a list or group | The largest of all |

`how` is `half_up`, `half_even`, `down`, or `up`. Halves and directions are counted
from zero: `half_up` rounds `-2.5` to `-3`, and `down` cuts digits off.

- Calculations are exact. Nothing is rounded unless you say so, and the result of
  `$divide` must be rounded before it can be recorded, even if it divides evenly.
- Send decimals as text, such as `"10.50"`. A JSON number must be a whole number
  that fits 64 bits.
- A result is text if an input was text or if it has decimal places. Otherwise it
  is a JSON number.
- `$equal` compares amounts if one side is calculated or is a number in the definition.
  So `{"$equal": [{"$": "event.amount"}, 0]}` is true for `"0.00"`. Write numbers
  without quotes there: `"0"` is text and equals only `0` and `"0"`.
- Otherwise, `$equal` compares what was sent, as every query does. Two fields with `"1.0"`
  and `"1"` are not equal. Add `0` to one of them to compare their amounts.
- Lookups in `find` are queries, so `"amount": 0` does not find `"0.00"`.
- A number has at most 1,000 digits.

## Dates

| Expression | Result |
| --- | --- |
| `{"$date": [year, month, day]}` | A date |
| `{"$date_in": [moment, "Africa/Lagos"]}` | The date of a moment in a time zone |
| `{"$year": date}`, `{"$month": date}`, `{"$day": date}` | One part of a date |
| `{"$add_days": [date, n]}` | The date `n` days later |
| `{"$add_months": [date, n]}` | The same day `n` months later, or the last day of a shorter month |
| `{"$days_between": [from, to]}` | Number of days, below zero if `to` is earlier |

A date is text such as `"2026-12-31"`. A moment is text such as
`"2026-12-31T18:30:00Z"`; `event.__dateCreated` is one. Rules cannot read a clock:
the time of the save is the only current time.

## Lists and objects

| Expression | Result |
| --- | --- |
| `{"$fold": {"in": list, "as": "item", "start": a, "next": b}}` | The last `b`, worked out once per item |
| `{"$range": [first, last]}` | The whole numbers from `first` to `last` |
| `{"$append": [list, item]}` | The list with one more item |
| `{"$get": [object, name]}` | A field whose name is worked out |
| `{"$set": [object, name, value]}` | The object with one field changed |
| `{"$merge": [object, changes]}` | The object with every field of `changes` |
| `{"$entries": object}` | A list with the `name` and `value` of each field |

`$fold` goes through a list and carries a result along. In `next`, `so_far` is the
result up to the item before, and the name in `as` is the current item. This adds
up the lines that are fees:

```json
{
  "$fold": {
    "in": {"$": "event.lines"},
    "as": "line",
    "start": 0,
    "next": {
      "$if": [
        {"$equal": [{"$": "line.kind"}, "fee"]},
        {"$add": [{"$": "so_far"}, {"$": "line.amount"}]},
        {"$": "so_far"}
      ]
    }
  }
}
```

## Quoted JSON

`{"$quote": json}` gives the JSON as it is, without working out anything in it. Use it for code: a
definition that a rule [records](./rules#rules-that-record-definitions) or that a request proposes. In it,
`{"$unquote": expression}` is replaced by the result of the expression:

```json
{"$quote": {"$at_most": [{"$": "event.amount"}, {"$unquote": {"$": "event.limit"}}]}}
```

If the limit of the event is `100`, this gives `{"$at_most": [{"$": "event.amount"}, 100]}`.

## Text

`{"$join": [list, separator]}` puts single values together as text, with the separator
between them. This makes a key out of an account, a fee, and a date:

```json
{"$join": [[{"$": "event.account"}, {"$": "event.fee"}, {"$": "event.period"}], "/"]}
```

- As [short text](./rule-notation), it is
  `join([event.account, event.fee, event.period], "/")`.
- With `""`, nothing is put between the values. An empty list gives empty text.
- A missing value refuses the save, as it does elsewhere. Use `$default` if a value can be
  missing.
- Different values can give the same text if they contain the separator. For a key, use
  one that they cannot contain.
- The result has at most 65,536 bytes.

## Names within an expression

`{"$let": {"name": a, ...}, "in": b}` gives names to values that `b` uses. The names
can use each other in any order. A rule can also share names between its parts with
[`let`](./rules#named-steps).

## Functions

A function names a calculation, so that definitions can call it instead of repeating
it. It takes values and gives one result, and it saves nothing. Rules,
[event types](./event-types), [views](./views), [reactions](./reactions), and other
functions can call it.

A function is the data of a `$FunctionDefined` event. Orisun has no built-in
financial functions, because how a year is counted or a payment is split belongs to
the application:

```json
{
  "function": "daily-interest",
  "of": ["principal", "rate"],
  "is": {
    "$round": [
      {"$divide": [{"$multiply": [{"$": "principal"}, {"$": "rate"}]}, 365]},
      2,
      "half_even"
    ]
  }
}
```

This calls it by name:

```json
{"$call": ["daily-interest", {"$": "loan.principal"}, {"$": "rate.rate"}]}
```

- A function sees only the names in `of`. It cannot read the event or search the
  log.
- Save `$FunctionDefined` with the same name to replace it. Rules and event
  types use the new definition from the next save on. Recorded facts do not change. A view
  keeps the earlier one until you [save the view again](./views#building).
- Save `$FunctionRetired` with `{"function": "daily-interest"}` to remove it.
- A save is refused with `FAILED_PRECONDITION` if it would leave a call without its
  function, with the wrong number of values, or in a circle. Define functions before
  or together with the definitions that call them.

## Limits

One save can take up to 10 million steps, which is about a second of work, and is
refused beyond that. A step is roughly one operation or one item. Other writers wait
during this time, so keep calculations far below the limit.

Expressions can nest 64 levels deep, and function calls 100.
