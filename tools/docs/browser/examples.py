"""Select optional adapters and run documentation examples inside Pyodide."""

import ast
import inspect
import sys


def optional_packages(source: str, hints: dict[str, list[str]]) -> list[str]:
    """Follow adapter references, not example data, comments or output text."""
    names = set()
    for node in ast.walk(ast.parse(source, filename='<example>')):
        if isinstance(node, ast.Attribute) and isinstance(node.ctx, ast.Load):
            names.add(node.attr)
        elif isinstance(node, ast.Name) and isinstance(node.ctx, ast.Load):
            names.add(node.id)
        elif isinstance(node, ast.ImportFrom):
            names.update(alias.name for alias in node.names)
    return [pkg for pkg, methods in hints.items() if not names.isdisjoint(methods)]


def prepare_example(source, hints, arrow_installed):
    """Select the environment before running any part of the submitted code."""
    from pyodide.code import find_imports
    from pyodide.ffi import to_js

    packages = optional_packages(source, hints)
    # pandas decides if Arrow dtypes are available at import, not on first use.
    if (
        not arrow_installed
        and 'pandas' in sys.modules
        and ('pyarrow' in packages or 'pyarrow' in find_imports(source))
    ):
        return 'restart'
    return to_js(packages)


async def run_example(source, namespace, mode):
    """Run scripts as written, display edits like a cell and preserve console output."""
    from pyodide.code import eval_code_async

    svg = None

    def display(value):
        nonlocal svg
        if value is None:
            return
        render = getattr(value, '_repr_svg_', None)
        if callable(render):
            svg = render()
        else:
            print(repr(value))

    if mode != 'console':
        value = await eval_code_async(
            source,
            namespace,
            filename='<prelude>' if mode == 'prelude' else '<example>',
            return_mode='last_expr' if mode == 'cell' else 'none',
            dedent=False,
        )
        display(value)
        return svg

    # Console transcripts display every expression, including in loops.
    statements = ast.Interactive(body=ast.parse(source, filename='<example>').body)
    executable = compile(
        statements, '<example>', 'single', flags=ast.PyCF_ALLOW_TOP_LEVEL_AWAIT
    )
    previous_display = sys.displayhook
    try:
        sys.displayhook = display
        # The submitted program runs only in the reader's dedicated Python worker.
        pending = eval(executable, namespace)  # ruff: ignore[eval]
        if inspect.isawaitable(pending):
            await pending
    finally:
        sys.displayhook = previous_display
    return svg
