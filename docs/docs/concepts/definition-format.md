---
title: Definition Format
description: Every part of the JSON that defines rules, functions, event types, views, and reactions, and the promise that it keeps its meaning.
---

Definitions are stored in the log as JSON trees, and nothing else is stored: the
[short text](./rule-notation) is turned into this JSON before you save it. Any language that
can write JSON can therefore write definitions. This page lists every part of the format.
The linked pages explain how to use them.

## What stays the same

A log keeps its definitions for good. So from v0.19.0 on:

- **A part never changes its meaning.** What an operation, field, or form on this page does,
  it does in every later version.
- **New abilities get new names.** A version that does not know a name refuses the
  definition. It never ignores the name.
- **Limits can be raised, not lowered.**
- **What was accepted stays accepted.** A later version may refuse a new definition that an
  earlier one allowed, but never one that is already in a log.
- **Names that start with `$` belong to Orisun.** A later version can therefore add names
  without touching yours.

Two things can change. Error messages are for people, so use the code, reason, and metadata of an
error instead. And governments change their time zones, which `$date_in` and `time_zone` follow
with each version of Orisun.

The repository holds [samples](https://github.com/OrisunLabs/Orisun/tree/main/internal/storagecontract/definitions)
of every part with the results they must have. Every change to Orisun is tested with them on
SQLite and PostgreSQL. They are plain JSON, so you can also use them to test your own tools.

## Common rules

- An unknown, repeated, or misspelled field is an error.
- The order of the fields of an object has no meaning. Where order matters, the format uses a list.
- *Name* means text that is not empty and does not start with `$`. The same goes for fields and
  event types, apart from Orisun's own [event types](./rules#system-events).
- Names that an expression can refer to contain no dot. They cannot be `event`, `row`, or
  `so_far`, which Orisun gives a meaning. Any other name that it adds will start with `$`.
- *Expression* is described [below](#expressions). A *condition* is an expression that gives
  `true` or `false`.

## Rule

The data of [`$RuleDefined`](./rules). `rule`, `on`, and at least one of `require`, `record`, and `id`
are required.

| Field | Value | Meaning |
| --- | --- | --- |
| `rule` | Name | The latest definition of a name wins |
| `on` | Event type | The requests that the rule answers |
| `id` | Field of the request | A request with the same value is the same request |
| `each` | `{"name": {"in": "event.field", "by": "field"}}` | Run once per item of a list, or with `by` once per group of items |
| `find` | `{"name": [criterion, ...]}` | The latest earlier event that matches any criterion |
| `let` | `{"name": expression}` | Values that the rule works out |
| `when` | Condition | If false, the rule does not apply |
| `require` | `[{"what must be true": condition}, ...]` | Checked in order; the first that does not hold is reported |
| `record` | `[{"__eventType": "Type", "field": expression}, ...]` | The facts that follow. A definition has `{"__eventType": "$RuleDefined", "$fields": expression}` instead, where the expression gives all fields: [quoted](#quoted-json), or from an event. |
| `takes_over` | `["$RuleDefined", ...]` | Every type of definition in `record` |

A criterion is an object. An event matches if every field does:

| Value of a field | The event matches if its field |
| --- | --- |
| Expression with a single value | has the same value, compared as text |
| `{"$at_most": a, "$at_least": b}`, or one of them | is within the limits, which are numbers or dates |
| `["A", "B"]`, only for `__eventType` | is one of these types |

## Function

The data of [`$FunctionDefined`](./rule-expressions#functions). All fields are required.

| Field | Value | Meaning |
| --- | --- | --- |
| `function` | Name | The latest definition of a name wins |
| `of` | `["name", ...]` | The values it is given, in order. Each must be used. |
| `is` | Expression | The result. It sees only the names in `of`. |

## Event type

The data of [`$TypeDefined`](./event-types). `type` and `fields` are required.

| Field | Value | Meaning |
| --- | --- | --- |
| `type` | Event type | The events that it describes |
| `fields` | `{"field": form}` | Every field that an event can have |
| `require` | As in a rule | Conditions that see only `event` |

| Form | The value must be | Details |
| --- | --- | --- |
| `{"is": "text"}` | Text | `at_least`, `at_most` (characters), `trimmed` |
| `{"is": "whole"}` | A whole JSON number | `at_least`, `at_most` |
| `{"is": "decimal"}` | A decimal in text | `at_least`, `at_most` (in text), `places` |
| `{"is": "true_or_false"}` | `true` or `false` | |
| `{"is": "date"}` | Text such as `"2026-12-31"` | |
| `{"is": "moment"}` | Text such as `"2026-12-31T17:30:00Z"`, in UTC and without needless zeros | |
| `{"is": "uuid"}` | A uuid in lowercase, but not the one of zeros | `version`, from 1 to 8 |
| `{"one_of": ["a", "b"]}` | One of these texts | |
| `{"list_of": form}` | A list of values with the form | `at_least`, `at_most` (items) |
| `{"map_of": form}` | An object whose values have the form | `at_least`, `at_most` (fields) |
| `{"fields": {"field": form}}` | An object with these fields | |

A field whose form has `"optional": true` can be missing or `null`.

## View

The data of [`$ViewDefined`](./views). `view`, `key`, and `on` are required.

| Field | Value | Meaning |
| --- | --- | --- |
| `view` | Name | The latest definition of a name wins |
| `key` | `["field", ...]` | The fields that identify a row |
| `indexes` | `[["field", ...], ...]` | Fields that rows are found or put in order by, up to 16 in each |
| `on` | `{"Type": handler}` or `{"Type": [handler, ...]}` | What an event does. Several handlers run in order. |
| `derive` | `{"field": expression}` | Fields worked out from `row` after every change |

A handler has `rows`, and either `set` or `remove`:

| Field | Value | Meaning |
| --- | --- | --- |
| `each`, `find`, `let` | As in a rule | `find` sees only the events before this one |
| `rows` | `{"field": expression}` | The rows to change. The whole key names one row, which `set` creates if needed. |
| `when` | Condition | Whether a row is changed. It can use `row`. |
| `set` | `{"field": expression}` | New values, which can use `row`. A missing value takes the field away. |
| `remove` | `true` | The rows are removed |

## Reaction

The data of [`$ReactionDefined`](./reactions). `reaction`, `for`, and `save` are required.

| Field | Value | Meaning |
| --- | --- | --- |
| `reaction` | Name | The latest definition of a name wins |
| `for` | Name of a view | Each of its rows is work to do |
| `due` | Field of the row | A date or moment. Without `due`, a row is due at once. |
| `time_zone` | Such as `"Africa/Lagos"` | Where a date begins. Without it, UTC. |
| `save` | `{"__eventType": "Type", "field": expression}` | The request, which can use `row` |
| `to` | Name of a boundary | Where the request goes. Without it, the reaction's own boundary. |
| `then` | As `save` | What to save in the reaction's own boundary afterwards. Required with `to`, and only then. |

## Retirement

`$RuleRetired`, `$FunctionRetired`, `$TypeRetired`, `$ViewRetired`, and `$ReactionRetired` end a
definition. Their data names it in the field `rule`, `function`, `type`, `view`, or `reaction`.
Any other fields are allowed here, for example to say why.

## Index

Indexes have a smaller format of their own. See
[Indexes are events](./indexing#indexes-are-events).

## Expressions

An expression is one of these:

| JSON | Value |
| --- | --- |
| Text, a whole number, `true`, `false` | Itself. A number stands for its amount, so `0` equals `"0.00"`. |
| `[expression, ...]` | A list |
| `{"field": expression}` | An object. No name can start with `$`; use `$quote` or `$set` for such a field. |
| `{"$operation": ...}` | The result of the operation, which is the only field of the object |

`null` and JSON numbers with decimal places are errors.

A field that does not exist and a field that is `null` are **missing**. So is a field of a lookup that
found nothing. `$default` replaces a missing value, `$equal` is false for one, and `$get` from a
missing object is missing. `$let` and `$call` pass one on. Operations that need the value refuse the
save, and so does recording it, unless the fact's type makes the field optional. In a criterion, a
missing value finds nothing.

### Names and choices

| Operation | Gives |
| --- | --- |
| `{"$": "name.field.field"}` | What the name stands for, or a field of it. The longest field name that exists wins. |
| `{"$let": {"name": a, ...}, "in": b}` | `b`, which can use the names. The names can use each other in any order. |
| `{"$call": ["function", a, ...]}` | The result of a function |
| `{"$if": [condition, a, b]}` | `a` if the condition is true, and otherwise `b`. The other one is not worked out. |
| `{"$default": [a, b]}` | `a`, or `b` if `a` is missing |
| `{"$new_id": "uuid"}` | A new uuid of version 7 with the time of the save. Only in `let` and `record` of a rule. |

### Quoted JSON

| Operation | Gives |
| --- | --- |
| `{"$quote": json}` | The JSON as it is. Nothing in it is worked out, whatever its fields are called. |
| `{"$unquote": expression}` | Only inside `$quote`: the result of the expression, in this place |

In a `$quote` within a `$quote`, an `$unquote` belongs to the inner one and stays as it is. An
`$unquote` directly in that `$unquote` belongs to the outer one. Nothing else has a meaning in
quoted JSON, and nothing will get one. Its numbers and texts follow the rules for expressions, so it
cannot hold `null`.

### Conditions

| Operation | True if |
| --- | --- |
| `{"$equal": [a, b]}` | Both are the same amount, if either is calculated or a number in the definition and both are numbers. Otherwise, if both are the same text. A missing value equals nothing. |
| `{"$less_than": [a, b]}` | `a` comes before `b`. Both are numbers, dates, or moments. |
| `{"$at_most": [a, b]}` | `a` comes before `b`, or is equal |
| `{"$not": a}` | `a` is false |
| `{"$all": [a, ...]}` | All are true. It stops at the first that is false. |
| `{"$any": [a, ...]}` | One is true. It stops there. |

### Numbers

Results are exact. A result is text if an input was text or if it has decimal places. Otherwise it is a
JSON number, which must fit 64 bits.

| Operation | Gives | Decimal places |
| --- | --- | --- |
| `{"$add": [a, b]}` | `a + b` | The larger of both |
| `{"$subtract": [a, b]}` | `a - b` | The larger of both |
| `{"$multiply": [a, b]}` | `a × b` | Those of `a` plus those of `b` |
| `{"$divide": [a, b]}` | `a ÷ b`, exactly | None: it must be rounded before it can be stored |
| `{"$min": [a, b]}`, `{"$max": [a, b]}` | The smaller or larger number, date, or moment. If equal, `a`. | Its own |
| `{"$round": [a, places, "half_up"]}` | `a` rounded; halves away from zero | `places` |
| `{"$round": [a, places, "half_even"]}` | `a` rounded; halves to the even digit | `places` |
| `{"$round": [a, places, "down"]}` | `a` rounded toward zero | `places` |
| `{"$round": [a, places, "up"]}` | `a` rounded away from zero | `places` |
| `{"$sum": "name.list.field"}` | The total of a field of all items. For a group of `each`, `"name.field"`. An empty list gives `0`. | The largest of all |

### Dates

| Operation | Gives |
| --- | --- |
| `{"$date": [year, month, day]}` | A date, which must exist |
| `{"$date_in": [moment, "Africa/Lagos"]}` | The date of a moment in a time zone |
| `{"$year": a}`, `{"$month": a}`, `{"$day": a}` | A part of a date, as a number |
| `{"$add_days": [a, n]}` | The date `n` days later, or earlier if `n` is negative |
| `{"$add_months": [a, n]}` | The same day `n` months later, or the last day of a shorter month |
| `{"$days_between": [a, b]}` | The days from `a` to `b`, negative if `b` is earlier |

### Lists, objects, and text

| Operation | Gives |
| --- | --- |
| `{"$fold": {"in": list, "as": "item", "start": a, "next": b}}` | `a`, replaced by `b` once per item. In `b`, `so_far` is the result up to then. |
| `{"$range": [first, last]}` | The whole numbers from `first` to `last`, or an empty list |
| `{"$append": [list, a]}` | The list with one more item |
| `{"$get": [object, name]}` | The field with that name |
| `{"$set": [object, name, a]}` | The object with one field changed or added |
| `{"$merge": [object, changes]}` | The object with every field of `changes` |
| `{"$entries": object}` | A list of `{"name": ..., "value": ...}`, in order of name |
| `{"$join": [list, separator]}` | The single values of the list as one text |

## Limits

| What | Limit |
| --- | --- |
| Work for one save | 10 million steps |
| Nested expressions, or nested forms | 64 levels |
| Functions that call each other | 100 levels |
| Nested lists and objects in a result | 200 levels |
| Digits of a number | 1,000 |
| Text made by `$join` | 65,536 bytes |
| Dates | Years 1 to 9999 |
