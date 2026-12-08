/**
 * @name Pending Python exception left unconsumed
 * @description Setting a CPython exception or failing a status-returning C API
 *              without fetching or clearing the error leaves a pending exception
 *              across subsequent Python calls or normal Rust return.
 * @kind problem
 * @problem.severity error
 * @precision high
 * @id pkgs/rust/pending-python-error
 * @tags correctness
 *       external/cwe/cwe-252
 */

import PythonEffects
import codeql.rust.controlflow.BasicBlocks
import codeql.rust.controlflow.CfgNodes
import codeql.rust.controlflow.ControlFlowGraph

/** True if the callable has an explicit foreign ABI (e.g. `extern "C"` CPython slot). */
private predicate isForeignAbiCallable(Callable callable) {
  exists(callable.(Function).getAbi())
}

/**
 * True if the callable is part of PyO3's own runtime or FFI compatibility layer,
 * where internal helpers intentionally install CPython errors for an enclosing boundary.
 */
private predicate isPyo3Internal(Callable callable) {
  callable.(Function).getCanonicalPath().matches(["pyo3::%", "pyo3_ffi::%", "<pyo3::%", "<pyo3_ffi::%"])
  or
  callable.getLocation().getFile().getRelativePath().matches("vendor/pyo3/%")
}

/** Error inspection or restoration APIs permitted while a Python exception is pending. */
private predicate allowedWithPendingError(Function function) {
  function.(CPythonFunction).getApiName() = ["PyErr_Occurred", "PyErr_Restore"]
  or
  function.getCanonicalPath() = "<pyo3::err::PyErr>::occurred"
}

/** A call that consumes or converts a pending CPython exception in-context. */
private predicate consumesOrConvertsError(Call call) {
  consumesPendingError(call)
  or
  resolvedFunction(call).getCanonicalPath() =
    ["pyo3::err::error_on_negative", "pyo3::err::error_on_negative_with_result"]
  or
  exists(Function callee, Call inner |
    callee = resolvedFunction(call) and
    callsInContext(callee, inner) and
    consumesPendingError(inner)
  )
}

/** A CFG node that clears or fetches CPython's thread-local exception. */
private predicate clearsErrorNode(CfgNode node) {
  exists(Call call |
    node.getAstNode() = call and
    consumesOrConvertsError(call)
  )
}

/** Reachable CFG nodes after `set` along paths that never clear the pending exception. */
private predicate reachesWithoutClearing(Call set, CfgNode node) {
  exists(CfgNode start |
    resolvedFunction(set) instanceof ErrorSetterFunction and
    not isForeignAbiCallable(set.getEnclosingCallable()) and
    not isPyo3Internal(set.getEnclosingCallable()) and
    start.getAstNode() = set and
    node = start.getASuccessor()
  )
  or
  exists(CfgNode mid |
    reachesWithoutClearing(set, mid) and
    not clearsErrorNode(mid) and
    node = mid.getASuccessor()
  )
}

/** Reachable CFG nodes after a status-returning C API call within the same callable. */
private predicate reachesFromStatusCall(Call statusCall, CfgNode node) {
  exists(CfgNode start |
    resolvedFunction(statusCall) instanceof ErrorOnNegativeFunction and
    not isForeignAbiCallable(statusCall.getEnclosingCallable()) and
    not isPyo3Internal(statusCall.getEnclosingCallable()) and
    start.getAstNode() = statusCall and
    node = start.getASuccessor()
  )
  or
  exists(CfgNode mid |
    reachesFromStatusCall(statusCall, mid) and
    node = mid.getASuccessor()
  )
}

from Call source, AstNode reportNode, string message
where
  // Case 1: Unconditional PyErr_Set* reaches another CPython call before clearing.
  exists(CfgNode sink, Call next, Function nextFn |
    reachesWithoutClearing(source, sink) and
    sink.getAstNode() = next and
    next != source and
    nextFn = resolvedFunction(next) and
    requiresAttachment(nextFn) and
    not consumesOrConvertsError(next) and
    not allowedWithPendingError(nextFn) and
    reportNode = next and
    message =
      "This CPython call runs while the exception set by $@ may still be pending."
  )
  or
  // Case 2: Unconditional PyErr_Set* reaches normal callable exit without clearing.
  exists(AnnotatedExitCfgNode exit |
    reachesWithoutClearing(source, exit) and
    exit.isNormal() and
    reportNode = source and
    message =
      "This $@ leaves a pending Python exception on a normal return path without fetching or clearing it."
  )
  or
  // Case 3: Negative-on-error C API call with no error-consumption path in the callable.
  resolvedFunction(source) instanceof ErrorOnNegativeFunction and
  not isForeignAbiCallable(source.getEnclosingCallable()) and
  not isPyo3Internal(source.getEnclosingCallable()) and
  not exists(CfgNode clearNode |
    reachesFromStatusCall(source, clearNode) and
    clearsErrorNode(clearNode)
  ) and
  reportNode = source and
  message =
    "This $@ can set a pending Python exception on negative return, but no reachable path fetches or clears it."
select reportNode, message, source, "CPython error-producing call"
