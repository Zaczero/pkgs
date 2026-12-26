"""Show how to call Gres without repeating its inference overloads."""

from __future__ import annotations

from typing import Any

import griffe

_NAMES = {
    '_E': 'E',
    '_T': 'T',
    '_T_co': 'T',
    '_Native': 'Native',
    '_Nested': 'Nested',
    '_R': 'Row',
    '_PwR': 'Result',
    '_KeyPwR': 'Result',
    '_OAuthR': 'Result',
}

_CONTEXT_MANAGERS = {
    'contextlib.asynccontextmanager': 'AbstractAsyncContextManager',
    'contextlib.contextmanager': 'AbstractContextManager',
}


def _names(annotation: griffe.Expr | str | None, *, row: bool = False) -> None:
    """Keep the expression tree so types still link to their definitions."""
    if isinstance(annotation, griffe.Expr):
        for node in annotation.iterate():
            if isinstance(node, griffe.ExprName) and node.name in _NAMES:
                node.name = 'Row' if row and node.name == '_T' else _NAMES[node.name]


class Signatures(griffe.Extension):
    """Use the public return type and the implementation's actual defaults."""

    def on_attribute(self, *, attr: griffe.Attribute, **kwargs: Any) -> None:
        if attr.package.name != 'gres':
            return
        _names(attr.annotation)
        _names(attr.value)

    def on_function(self, *, func: griffe.Function, **kwargs: Any) -> None:
        if func.package.name != 'gres' or (
            func.name.startswith('_') and func.name != '__init__'
        ):
            return
        if func.path == 'gres._rows.scalar':
            func.overloads = None
            func.parameters['target'].annotation = func.returns = None
        elif func.path == 'gres._query.Query.__init__':
            # Keep text and template forms. The union overload only helps
            # callers forwarding a variable that hasn't been narrowed.
            func.overloads = [
                form
                for form in func.overloads or ()
                if str(form.parameters['sql'].annotation) != 'SQLSource'
            ]
        elif func.path == 'gres._json.JsonDocument.decode':
            func.parameters['numbers'].annotation = func.module['_NumberMode'].value
        elif func.path == 'gres._sync_pool.SyncPool.__init__':
            # The TypedDict narrowing provider types is not a public name.
            func.parameters['settings'].annotation = None
        elif func.path == 'gres._config.ConnectionConfig.replace':
            # The overloads only distinguish which fields were omitted.
            func.overloads = None
            func.parameters['changes'].annotation = None
        elif func.path.startswith((
            'gres._lib.PreparedStatement.',
            'gres._lib.SyncPreparedStatement.',
        )):
            # The native signatures use Ellipsis for an omitted timeout.
            # Both guards translate it to the same default as Executor.
            if (
                'timeout' in func.parameters
                and func.parameters['timeout'].default == '...'
            ):
                func.parameters['timeout'].default = griffe.ExprName(
                    'INHERIT', parent=func.package
                )
        elif func.overloads and 'row' in func.parameters:
            # These differ by inferred result, not call shape. Keep row=dict
            # and timeout=INHERIT, not the ellipses from the typing overloads.
            (generic,) = (
                form
                for form in func.overloads
                if str(form.parameters['row'].annotation) == '_Scalar[_T]'
            )
            func.overloads = None
            func.parameters['row'].annotation = None
            func.labels = generic.labels.copy()
            func.returns = generic.returns
            _names(func.returns, row=True)
            return
        elif manager := next(
            (
                _CONTEXT_MANAGERS[d.callable_path]
                for d in func.decorators
                if d.callable_path in _CONTEXT_MANAGERS
            ),
            None,
        ):
            # The generator implements a context manager, not a public iterator.
            result = func.returns
            if not isinstance(result, griffe.ExprSubscript) or not isinstance(
                result.slice, griffe.ExprTuple
            ):
                raise TypeError(f'Expected a generator for {func.path}')
            func.returns = griffe.ExprSubscript(
                griffe.ExprName(manager), result.slice.elements[0]
            )
            func.labels.discard('async')
        _names(func.returns)
        for parameter in func.parameters:
            _names(parameter.annotation)
