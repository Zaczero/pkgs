/**
 * @name Tokio request path attaches directly to Python
 * @description H2Corn routes request-path Python work through the loop pump
 *              rather than calling `Python::attach` on Tokio worker threads.
 * @kind problem
 * @problem.severity error
 * @precision high
 * @id pkgs/rust/h2corn-hot-path-attach
 * @tags correctness
 *       efficiency
 *       external/cwe/cwe-664
 */

import PythonEffects

/** Tokio-side server entrypoints that serve live connections and requests. */
private predicate tokioServerEntry(Function entry) {
  entry.getCanonicalPath().matches("%::server::serve_listeners")
  or
  entry.getCanonicalPath().matches("%::server::serve_connection")
}

/** Deliberate cold-path boundaries permitted to attach once outside request serving. */
private predicate coldPathAttachBoundary(Function function) {
  function.getCanonicalPath().matches("%::server::format_failure")
  or
  function.getCanonicalPath().matches("%::server::shutdown_future")
}

/** Static calls reachable from `root` without crossing into cold-path attach helpers. */
private predicate callsOnHotPath(Callable root, Call call) {
  call.getEnclosingCallable() = root
  or
  exists(Call previous, Function callee |
    callsOnHotPath(root, previous) and
    callee = resolvedFunction(previous) and
    not coldPathAttachBoundary(callee) and
    call.getEnclosingCallable() = callee
  )
}

/** Direct interpreter attachment calls. */
private predicate attachesToPython(Function function) {
  function.getCanonicalPath() =
    [
      "<pyo3::marker::Python>::attach", "<pyo3::marker::Python>::attach_unchecked",
      "<pyo3::marker::Python>::try_attach"
    ]
}

from Function entry, Call call
where
  tokioServerEntry(entry) and
  callsOnHotPath(entry, call) and
  attachesToPython(resolvedFunction(call))
select call,
  "This Tokio-thread Python attachment is reachable from $@ outside the loop pump.", entry,
  "this server entrypoint"
