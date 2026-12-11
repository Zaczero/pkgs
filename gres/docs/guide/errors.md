---
description: Catch Gres and PostgreSQL errors, inspect server and local diagnostics, and determine when retrying is safe.
---

# Errors and retries

Every driver failure derives from `gres.errors.Error`. Catch by recovery action: fix the call, fix the data, retry the transaction, or replace the session. Cancelling the calling task raises `asyncio.CancelledError`, which is not a Gres error.

```text
Error
├── ConfigurationError            invalid or unsupported connection setting
├── InterfaceError                the handle cannot accept this call
├── PoolBusyError                 the pool's waiter queue is full
├── TimeoutError                  a deadline expired (a builtins.TimeoutError)
├── EncodingError                 a parameter cannot be encoded
├── DecodingError                 a result value cannot be represented
├── UnsupportedTypeError          no codec for the PostgreSQL type
├── QueryShapeError               the statement does not fit the method
├── CardinalityError              wrong row count for fetch_one/fetch_optional
├── NotificationOverflowError     a listener's buffer filled; messages lost
├── ConnectionError               session failed (a builtins.ConnectionError)
│   ├── SessionTerminatedError    PostgreSQL reported a fatal error; also a ServerError
│   ├── ProtocolError             an unexpected backend message
│   └── TransactionLostError      a managed transaction cannot continue
│       └── CommitOutcomeUnknownError  COMMIT sent; no conclusive reply arrived
└── ServerError                   PostgreSQL rejected the operation
    ├── IntegrityError            class 23
    │   ├── UniqueViolation       23505
    │   ├── ForeignKeyViolation   23503
    │   ├── NotNullViolation      23502
    │   ├── CheckViolation        23514
    │   └── ExclusionViolation    23P01
    ├── DataError                 classes 21, 22
    ├── ProgrammingError          classes 26, 3D, 3F, 42
    ├── OperationalError          classes 08, 28, 40, 53, 55, 57, 58
    │   ├── SerializationFailure  40001
    │   ├── DeadlockDetected      40P01
    │   ├── LockNotAvailable      55P03
    │   └── QueryCanceled         57014
    ├── NotSupportedError         class 0A
    └── InternalError             classes 25, XX
        └── ReadOnlySqlTransaction  25006
```

A SQLSTATE without a dedicated subclass raises its two-character class error, or `ServerError` itself. On an established session, a fatal response instead raises `SessionTerminatedError`, which is both a `ConnectionError` and a `ServerError`. Check `error.sqlstate` against the [PostgreSQL error codes](https://www.postgresql.org/docs/current/errcodes-appendix.html) for other conditions.

## Server diagnostics

`ServerError` exposes the fields PostgreSQL sent: `sqlstate`, `severity`, `message`, `detail`, `hint`, `position`, `internal_position`, `internal_query`, `context`, `schema_name`, `table_name`, `column_name`, `datatype_name`, and `constraint_name` (`None` when omitted). `position` is a one-based character offset in the submitted SQL; `internal_position` is a one-based character offset in `internal_query`. `context` can identify a COPY line or procedure stack. Gres does not append these fields to `str(error)`: it contains the server’s primary message only. PostgreSQL may include data in any diagnostic, including the primary message; log selectively.

```python
# Partial: tx is an open transaction; account, amount, and log are
# defined by the application.
from gres import errors

try:
    await tx.execute(
        'INSERT INTO account(id, balance) VALUES ($1, $2)', (account, amount)
    )
except errors.CheckViolation as error:
    log.warning('%s rejected by %s', error.sqlstate, error.constraint_name)
```

## Local diagnostics

Local errors identify where conversion or binding failed without retaining sensitive values:

| Attribute | Meaning |
| --- | --- |
| `phase` | `'pool_wait'` (waiting for a pool slot), `'connect'` (opening a pooled session), `'bind'` (placeholder lookup), `'describe'` (type resolution), `'encode'` (parameter conversion), or `'decode'` (result conversion) |
| `parameter_position`, `parameter_name` | One-based `$1` position or `$name` of the rejected parameter |
| `column_index`, `column_name` | Zero-based result column, or Arrow source field in a `COPY` |
| `python_type`, `postgres_type` | Rejected Python type and expected PostgreSQL type, when known |

`EncodingError` messages begin with the placeholder, e.g. `$n: integer parameter requires int or str`.

COPY row conversion errors identify the one-based input row and, for invalid fields, the selected column. Arrow value errors identify the source column and the zero-based row index within its record batch. For raw `copy_in()`, pass an iterable of buffers, not a single bytes-like object; an invalid chunk reports its zero-based index. Array element positions in input errors are one-based, independent of PostgreSQL lower bounds.

## Retry safety

These attributes on every `Error` report what is known about the failed call's effect:

| Attribute | Values |
| --- | --- |
| `dispatch_state` | `'not_sent'`: PostgreSQL did not accept the requested statement. `'possibly_sent'`: it may have executed. For `execute_many()`, this summarizes the whole batch, not just the failed input. `None` when dispatch was not tracked. |
| `connection_invalidated` | `True` when the physical session was discarded. A pool replaces it; a `Connection` is closed. |
| `transaction_aborted` | Whether the managed transaction or savepoint required rollback at the time of the operation error. `None` when not applicable or not known. |
| `transaction_outcome` | `'committed'`, `'rolled_back'`, `'released'` (savepoint only), or `'unknown'` when a failure ends a scope; `None` while such a scope has not ended or no transaction applies. |
| `batch_index` | Zero-based input position in `execute_many()` for an identified binding, encoding, or server error. `None` when no individual input is known, such as a transport failure during a pipelined batch. |

A PostgreSQL error includes `sqlstate`; a Gres error reporting a failed batch at scope exit also carries the original batch exception as its cause. A commit-time failure (for example a deferred constraint) has no batch index: it can apply to the transaction rather than one input. An error in raw multi-statement SQL has PostgreSQL's `position` when provided; Gres does not infer a statement number from the SQL text.

- **Gres never replays a statement.** After `'possibly_sent'`, a write may have taken effect: inside a transaction, roll back; outside one, reconcile state before retrying.
- **Safe server retries:** `SerializationFailure` and `DeadlockDetected` roll back the whole transaction; repeat it from the start (see [Retrying serialization failures](queries.md#retrying-serialization-failures)).
- **Not sent:** `dispatch_state == 'not_sent'` rules out an effect from that operation, not earlier work. A discarded connection and an aborted scope must still be replaced or rolled back before retrying.
- **Commit outcome:** on `CommitOutcomeUnknownError` (or any failure during commit), inspect `tx.outcome`. Bounded cleanup can still receive a late acknowledgment and move `tx.outcome` from `'unknown'` to `'committed'`. A confirmed `'committed'` remains committed even if the socket drops right after; never replay while `'unknown'`.
- **Timeouts and cancellation:** if the caller stops waiting on an executing statement, Gres tries to cancel it and waits up to `cleanup_timeout` to resynchronize the session. A synchronized server cancellation can leave an aborted transaction that must be rolled back. If cleanup fails, the session closes. Python task cancellation remains `asyncio.CancelledError`; inspect `tx.outcome` after the scope exits. See [Transactions and savepoints](queries.md#transactions-and-savepoints) for scope expiry.
- **Cache invalidation:** a server error clears cached unnamed input types on that session, not across a pool. After an external schema migration, call [`invalidate_types()`](types.md#refresh-type-metadata-after-a-migration) on each pool.
