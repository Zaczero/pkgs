/**
 * @name Python suspension or dispatch during Arrow foreign-buffer capture
 * @description Arrow foreign-buffer capture relies on producer quiescence and
 *              must not detach from Python or invoke Python callbacks before
 *              owned snapshots complete.
 * @kind problem
 * @problem.severity error
 * @precision high
 * @id pkgs/rust/arrow-capture-suspension
 * @tags correctness
 *       external/cwe/cwe-664
 */

import PythonEffects

/** Entrypoints that borrow live producer Arrow shells/buffers during owned capture. */
private predicate arrowCaptureEntry(Function entry) {
  entry.getCanonicalPath().matches("gometry::py::arrow_c::%") and
  entry.getName().getText().matches("capture%")
  or
  entry.getCanonicalPath().matches("<gometry::py::arrow_c::%>::capture%")
  or
  exists(Call build |
    build.getEnclosingCallable() = entry and
    resolvedFunction(build).getCanonicalPath().matches("%ForeignArrowBuffer>::new")
  )
}

/** Operations that can release the GIL or re-enter arbitrary Python code. */
private predicate suspendsOrDispatchesPython(Function function) {
  function.getCanonicalPath() = "<pyo3::marker::Python>::detach"
  or
  dispatchesPython(function)
}

from Function entry, Call call, Function target
where
  arrowCaptureEntry(entry) and
  callsInContext(entry, call) and
  target = resolvedFunction(call) and
  suspendsOrDispatchesPython(target)
select call,
  "This Python suspension or dispatch runs inside $@, violating Arrow foreign-buffer quiescence.",
  entry, "this Arrow capture entrypoint"
