---
description: Reference for Executor, Transaction, PreparedStatement, row selection, result objects and notifications.
---

# Queries and results

`Connection`, `Pool`, and `Transaction` all provide the [`Executor`][gres.Executor] methods. [Queries and transactions](../guide/queries.md) shows them in use.

::: gres.Executor

::: gres.Transaction
    options:
      merge_init_into_class: false
      inherited_members:
        - outcome
        - rollback
        - prepare

::: gres.PreparedStatement

::: gres.scalar

::: gres.Command

::: gres.BatchResult

::: gres.ArrowStream
    options:
      merge_init_into_class: false

::: gres.Notification

::: gres.INHERIT

::: gres.InheritType
