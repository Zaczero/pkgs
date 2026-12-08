/**
 * @name ASGI bridge calls pump-only event-loop operation
 * @description CPython's `_enter_task` re-entrancy guard requires task creation
 *              and duck-future resolution to run only inside the loop pump,
 *              never inline from ASGI `send()` or `receive()` calls.
 * @kind problem
 * @problem.severity error
 * @precision high
 * @id pkgs/rust/h2corn-bridge-reentrancy
 * @tags correctness
 *       external/cwe/cwe-664
 */

import PythonEffects

/** ASGI bridge callables invoked while an application coroutine task is executing. */
private predicate asgiBridgeEntry(Function entry) {
  entry.getCanonicalPath().matches("%::bridge::http::PyHttpSend>::__call__")
  or
  entry.getCanonicalPath().matches("%::bridge::http::PyHttpReceive>::__call__")
  or
  entry.getCanonicalPath().matches("%::bridge::websocket::PyWebSocketSend>::__call__")
  or
  entry.getCanonicalPath().matches("%::bridge::websocket::PyWebSocketReceive>::__call__")
}

/** Pump-affine operations that must not re-enter task stepping from app code. */
private predicate pumpOnlyOperation(Function function) {
  function.getCanonicalPath().matches("%::pyloop::future::RustFuture>::resolve")
  or
  function.getCanonicalPath().matches("%::pyloop::ShardHandle>::construct_task")
  or
  function.getCanonicalPath().matches("%::pyloop::ShardHandle>::ensure_future")
  or
  function.getCanonicalPath().matches("%::pyloop::pump::start_task")
  or
  function.getCanonicalPath().matches("%::pyloop::pump::spawn_awaitable")
}

from Function entry, Call call, Function target
where
  asgiBridgeEntry(entry) and
  callsInContext(entry, call) and
  target = resolvedFunction(call) and
  pumpOnlyOperation(target)
select call,
  "This pump-only event-loop operation is reachable from $@ while an application task is active.",
  entry, "this ASGI bridge call"
