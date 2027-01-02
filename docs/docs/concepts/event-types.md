---
title: Event Types
description: State which fields events of a type have, and have Orisun refuse events that differ.
---

An event type is optional. Without one, events can have any fields. With one, Orisun
refuses every new event that does not have the stated form, and checks your
[rules](./rules) for misspelled fields before they are stored.

## Define a type

A type is the data of a `$TypeDefined` event:

```json
{
  "type": "AccountFrozen",
  "fields": {
    "id": {"is": "uuid", "version": 7},
    "account": {"is": "uuid", "version": 7},
    "effect": {"one_of": ["debit_block", "full_block"]},
    "reason": {"is": "text", "trimmed": true, "at_least": 1, "at_most": 1000},
    "until": {"is": "date", "optional": true}
  },
  "require": [
    {"the freeze has its own id": {
      "$not": {"$equal": [{"$": "event.id"}, {"$": "event.account"}]}
    }}
  ]
}
```

The same type as [short text](./rule-notation):

```text
type AccountFrozen {
  id: uuid version 7
  account: uuid version 7
  effect: "debit_block" or "full_block"
  reason: text trimmed at least 1 at most 1000
  until: optional date
}
  require "the freeze has its own id": event.id != event.account
```

- Save `$TypeDefined` with the same name to replace a type.
- Save `$TypeRetired` with `{"type": "AccountFrozen"}` to remove it.
- A type judges later saves. Events that already exist are never checked again, and
  neither are other events in the save that defines it.

## Forms

| Form | What the value must be | Details |
| --- | --- | --- |
| `{"is": "text"}` | Text | `at_least` and `at_most` characters, `trimmed` |
| `{"is": "whole"}` | A whole JSON number, such as `12` | `at_least`, `at_most` |
| `{"is": "decimal"}` | A decimal in text, such as `"12.50"` | `at_least` and `at_most` (also in text), `places` |
| `{"is": "true_or_false"}` | `true` or `false` | |
| `{"is": "date"}` | A date, such as `"2026-12-31"` | |
| `{"is": "moment"}` | A time in UTC without needless zeros, such as `"2026-12-31T17:30:00Z"` | |
| `{"is": "uuid"}` | A uuid in lowercase, with at least one digit that is not zero | `version` |
| `{"one_of": ["a", "b"]}` | One of these texts | |
| `{"list_of": form}` | A list whose items all have the form | `at_least` and `at_most` items |
| `{"map_of": form}` | An object with any field names, whose values all have the form | `at_least` and `at_most` fields |
| `{"fields": {...}}` | An object with these fields | |

- `"trimmed": true` refuses text that starts or ends with space.
- `places` is the most decimal places, so `"1.5"` is fine with `"places": 2`.
- A field must be present unless it has `"optional": true`. `null` counts as missing.
- A field that the type does not name is refused, and so is a field that is sent
  twice. This also finds misspelled field names.
- A field name can contain dots, such as `scopes.account`.

Conditions in `require` compare fields of one event with each other. They are
[expressions](./rule-expressions) that can use `event` and call functions, but cannot
look up earlier events. That is what rules are for.

## What a type checks

**Events that callers save.** An event without the form of its type is refused with
`INVALID_ARGUMENT` and the reason `TYPE_VIOLATION`. The error's metadata holds
`event_type`, and `field` or `requirement`. This check runs before the rules.

**Facts that rules record.** If a [fact](./rules#requests-and-facts) would not have
the form of its type, the rule refuses the save like any other broken rule. A type
also shapes facts:

- An optional field whose value is missing is left out.
- A number that a rule calculates or contains is written as the type asks: in text for a
  `decimal`, and as a JSON number for a `whole`.

**Rules, before they are stored.** A rule that uses a type is refused with
`FAILED_PRECONDITION` if it cannot work, for example if it:

- reads or looks up a field that the type does not have;
- compares a field with a value that it can never have, such as an effect that is not
  in `one_of`;
- adds up text, or records text in a `date`;
- records a fact with a field that is unknown, or without one that is required.

Every part must be able to work, even one that is rarely reached, such as the second
value of a `$default`. What happens inside functions is not checked in advance, and
neither is the value that a `$fold` carries along.

## Change a type

The same check runs when a type changes, so a type cannot be changed in a way that
breaks a rule. Save the new type and the new rules together if both must change.

Rules also read events from before a change. If older events have a field that new
ones no longer need, keep it in the type as optional. Rules can then still read it.

Adding an optional field is always safe for callers. Adding a required field, or
removing one, refuses callers that still send the old form.
