---
description: Reference for Executor, SyncExecutor, transactions, prepared statements, row selection, result objects and notifications.
---

# Queries and results

`Row` is the result type selected by [`row`](../guide/queries.md#row-shapes): `dict[str, object]` by default, `int` for `row=scalar(int)`, or `Station` for `row=Station`. A prepared statement uses the `row` passed to `prepare()`.

::: gres.Executor

::: gres.Transaction
    options:
      merge_init_into_class: false
      inherited_members:
        - outcome
        - rollback
        - prepare

::: gres.IsolationLevel

::: gres.TransactionOutcome

::: gres.PreparedStatement

::: gres.SyncExecutor

::: gres.SyncTransaction
    options:
      merge_init_into_class: false
      inherited_members:
        - outcome
        - rollback
        - prepare

::: gres.SyncPreparedStatement

::: gres.scalar

::: gres.Command

::: gres.BatchResult

::: gres.ArrowStream
    options:
      merge_init_into_class: false

::: gres.SyncArrowStream
    options:
      merge_init_into_class: false

::: gres.Notification

::: gres.INHERIT

::: gres.InheritType
