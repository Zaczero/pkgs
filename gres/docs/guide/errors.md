---
description: Catch Gres and PostgreSQL errors, inspect server and local diagnostics, and determine when retrying is safe.
---

# Errors and retries

Gres exceptions derive from `gres.errors.Error`. Task cancellation raises `asyncio.CancelledError` outside this hierarchy.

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

Gres maps [PostgreSQL error codes](https://www.postgresql.org/docs/current/errcodes-appendix.html) to the most specific exception available: the full SQLSTATE, its two-character class, or `ServerError`. Check `error.sqlstate` for the exact code. A fatal response on an established session always raises `SessionTerminatedError`, both a `ConnectionError` and a `ServerError`.

## HTTP 503 for database failures

If the database call couldn't obtain or keep a usable connection, your app can
return HTTP 503 instead of a generic 500. Catch `errors.Error` around just the
database call and check `error.database_unavailable`. For example, in the
[FastAPI lookup](applications.md#asgi-lifespan) with an open pool:

```{.python .partial}
from fastapi import HTTPException
from gres import errors

try:
    row = await pool.fetch_optional(
        'SELECT id, name FROM station WHERE id = $1', (station_id,)
    )
except errors.Error as error:
    if not error.database_unavailable:
        raise
    raise HTTPException(503, 'Database unavailable') from error
```

The flag works the same way for `Pool` and `SyncPool`. It covers pool
exhaustion, open and checkout deadlines, transport loss and known PostgreSQL
startup refusals and shutdowns. It doesn't mean the whole cluster is down
or the failure is temporary: DNS and TLS failures can require configuration
changes. Authentication errors, statement timeouts and query cancellations
don't set it. A failure during ASGI lifespan startup can prevent the app from
serving any requests at all.

For writes, use `target_session_attrs='read-write'` to reject a read-only
endpoint at connection time. If the server switches to read-only after checkout,
a write can raise `ReadOnlySqlTransaction` (`25006`). This **doesn't** set the
flag: a transaction your app opened as read-only gives the same error. Treat it
as a 503 only if your app knows it expected a writable session.

A 503 **doesn't make a write safe to retry**. For example, losing a connection
during commit can give `CommitOutcomeUnknownError` with `database_unavailable`
true and `transaction_outcome == 'unknown'`. Check [retry safety](#retry-safety)
before replaying a write.

## Server diagnostics

`str(error)` contains only the server's primary message. Log selectively: PostgreSQL can include data in any field, including the message.

`ServerError` exposes the diagnostics PostgreSQL sent, with `None` for omitted fields:

- `sqlstate`, `severity`, `message`, `detail`, and `hint`.
- `position` in the submitted SQL and `internal_position` in `internal_query`, both one-based character offsets.
- `context`, which can identify a `COPY` line or procedure stack.
- `schema_name`, `table_name`, `column_name`, `datatype_name`, and `constraint_name`.

Run this inside the open transaction `tx`, where `account`, `amount`, and `log` are already defined:

```{.python .partial data-min-python="3.14"}
from gres import errors

try:
    await tx.execute(
        t'INSERT INTO account(id, balance) VALUES ({account}, {amount})'
    )
except errors.CheckViolation as error:
    log.warning('%s rejected by %s', error.sqlstate, error.constraint_name)
    raise
```

## Local diagnostics

Local diagnostics identify the failed step and field:

| Attribute | Meaning |
| --- | --- |
| [`phase`][gres.ErrorPhase] | `'pool_wait'` (waiting for a pool slot), `'connect'` (opening a pooled session), `'bind'` (placeholder lookup), `'describe'` (type resolution), `'encode'` (parameter conversion), or `'decode'` (result conversion). `None` if the step isn't known. |
| `parameter_position`, `parameter_name` | One-based position (`1` for `$1`) or name without the dollar sign (`'name'` for `$name`) |
| `column_index`, `column_name` | Zero-based result column, or Arrow source field in a `COPY` |
| `python_type`, `postgres_type` | Rejected Python type and expected PostgreSQL type, when known |

`EncodingError` messages begin with the placeholder, e.g. `$n: integer parameter requires int or str`.

For a template interpolation such as `{station_id}`, the message also names the
expression, e.g. `$1 {station_id}: unsupported parameter value`. Only simple ASCII
names or dotted names of up to 80 characters are shown. Other expressions, including
literals, calls, and multiline expressions, leave just the position. Gres does not
display the bound value. `parameter_name` still refers only to a `$name` mapping key.

Input errors use different offsets by source:

- `COPY` row conversion reports the one-based input row and, for invalid fields, the selected column.
- Arrow value errors report the source column and zero-based row index within the record batch.
- Raw `copy_in()` expects an iterable of buffers, not a single bytes-like object. An invalid chunk reports its zero-based index.
- Array element positions start at one regardless of PostgreSQL lower bounds.

## Retry safety

Gres never replays a statement. Before retrying a write, check the following attributes on `Error`:

| Attribute | Values |
| --- | --- |
| [`dispatch_state`][gres.DispatchState] | `'not_sent'` rules out execution. `'possibly_sent'` means the statement may have run. `None` means Gres didn't track dispatch. For `execute_many()`, the state covers the whole batch. |
| `connection_invalidated` | `True` when the physical session was discarded. A pool replaces it; a `Connection` is closed. |
| `transaction_aborted` | Whether the managed transaction or savepoint required rollback at the time of the operation error. `None` when not applicable or not known. |
| [`transaction_outcome`][gres.TransactionOutcome] | `'committed'`, `'rolled_back'`, `'released'` (savepoint only), or `'unknown'` when a failure ends a scope; `None` if no outcome was recorded. |
| `batch_index` | Zero-based input position in `execute_many()` for an identified binding, encoding, or server error. `None` when no individual input is known, such as a transport failure during a pipelined batch. |

**Statement failure.** Of the dispatch states, only `'not_sent'` rules out execution of this call. It says nothing about earlier statements. If a write may have run, confirm rollback or make the retry safe against duplicates, for example with a unique operation ID. A missing row on another connection isn't proof of rollback: the first write may still be in progress.

For `SerializationFailure` and `DeadlockDetected`, [retry the whole transaction](queries.md#retrying-serialization-failures).

**Commit failure.** On `CommitOutcomeUnknownError` or another error during commit, inspect `tx.outcome`. A late server reply can change it from `'unknown'` to `'committed'` or `'rolled_back'`. The exception's `transaction_outcome` records what Gres knew at block exit and doesn't change. Don't retry an unknown or confirmed commit.

**Batches.** If the transaction fails on exit because of an earlier batch error, its `__cause__` is the original exception. A deferred constraint can fail at commit without identifying a single input. For multi-statement SQL, PostgreSQL may provide a character `position`, not a statement number.

**Timeouts and cancellation.** Gres tries to cancel the statement and waits up to `cleanup_timeout` for the session to resynchronize. If cleanup fails, the session closes. Task cancellation propagates as `asyncio.CancelledError`; inspect `tx.outcome` after leaving the [transaction block](queries.md#transactions-and-savepoints).

`TimeoutError.transaction_aborted` describes the transaction after synchronization, before automatic rollback. `True` covers a server abort or an incomplete batch after Gres sent one or more statements. `False` doesn't rule out execution. With `timeout=0`, the flag reflects the transaction's existing state. It stays `None` outside a known transaction or during `COMMIT` and other transaction control.

A server error clears cached unnamed parameter types on that session, not across the pool. After an external schema migration, call [`invalidate_types()`](types.md#refresh-type-metadata-after-a-migration) on each pool.
