---
description: Reference for Query, Identifier, Literal and the SQL composition helpers.
---

# SQL composition

Use [`Identifier`][gres.Identifier] for names and [parameters][gres.QueryParams] for values. See [SQL composition](../guide/composition.md) for examples.

::: gres.Query

::: gres.SQLSource

Literal SQL text or, on Python 3.14+, a template string. For trusted SQL loaded at runtime, use [`raw_sql`][gres.raw_sql].

::: gres.QueryParams

::: gres.Identifier

::: gres.Literal

::: gres.raw_sql

::: gres.Predicate

One operand of `and_` or `or_`: a `Query`, a mapping of columns to values, `None` to omit the operand, or a template string on Python 3.14+.

::: gres.and_

::: gres.or_

::: gres.assignments

::: gres.cast

::: gres.insert

::: gres.join

::: gres.values
