"""Python constructor facts for h2corn's generated configuration reference."""

from __future__ import annotations

import ast
import inspect
import types
from functools import cache
from pathlib import Path
from typing import Any, Literal, Union, get_args, get_origin, get_type_hints

from h2corn import _config
from h2corn._config import CONVENIENCE_KEYS, Config, ConfigOption, config_options


def format_type(annotation: Any) -> str:
    if annotation is Any:
        return 'Any'
    if annotation is type(None):
        return 'None'

    origin = get_origin(annotation)
    arguments = get_args(annotation)
    if origin in {Union, types.UnionType}:
        return ' | '.join(format_type(argument) for argument in arguments)
    if origin is Literal:
        return 'Literal[' + ', '.join(repr(argument) for argument in arguments) + ']'
    if origin is tuple and len(arguments) == 2 and arguments[1] is Ellipsis:
        return f'tuple[{format_type(arguments[0])}, ...]'
    if origin is not None:
        name = getattr(origin, '__qualname__', getattr(origin, '__name__', str(origin)))
        return (
            f'{name}['
            + ', '.join(format_type(argument) for argument in arguments)
            + ']'
        )
    if isinstance(annotation, type):
        return annotation.__qualname__
    return str(annotation).removeprefix('typing.')


@cache
def _stored_types() -> dict[str, Any]:
    return get_type_hints(Config)


def stored_type(name: str) -> Any:
    return _stored_types()[name]


@cache
def _python_inputs() -> dict[str, Any]:
    # The type checker sees the declaration under TYPE_CHECKING; runtime
    # inspection only sees the generated initializer's normalized field types.
    source = inspect.getsourcefile(Config)
    if source is None:
        raise RuntimeError('Config reference requires the shipped Python source')
    module = ast.parse(Path(source).read_text(encoding='utf-8'), source)
    cls = next(
        node
        for node in module.body
        if isinstance(node, ast.ClassDef) and node.name == 'Config'
    )
    checking = next(
        node
        for node in cls.body
        if isinstance(node, ast.If)
        and isinstance(node.test, ast.Name)
        and node.test.id == 'TYPE_CHECKING'
    )
    constructor = next(
        node
        for node in checking.body
        if isinstance(node, ast.FunctionDef) and node.name == '__init__'
    )
    args = constructor.args
    public_names = [arg.arg for arg in args.kwonlyargs]
    options = {option.name: option for option in config_options()}
    parameters = inspect.signature(Config).parameters
    if (
        [arg.arg for arg in args.posonlyargs + args.args] != ['self']
        or args.vararg is not None
        or args.kwarg is not None
        or set(public_names) != options.keys() | CONVENIENCE_KEYS
        or public_names != list(parameters)
        or any(
            param.kind is not inspect.Parameter.KEYWORD_ONLY
            for param in parameters.values()
        )
    ):
        raise RuntimeError(
            'Config constructor and option schema disagree on keyword-only options'
        )

    def annotations_source():
        pass

    annotations: dict[str, str] = {}
    for arg, default in zip(args.kwonlyargs, args.kw_defaults, strict=True):
        if arg.annotation is None or default is None:
            raise RuntimeError(
                f'Config constructor requires a type and default for {arg.arg}'
            )
        annotations[arg.arg] = ast.unparse(arg.annotation)
        declared = ast.literal_eval(default)
        option = options.get(arg.arg)
        effective = parameters[arg.arg].default if option is None else option.default
        if declared is not Ellipsis and (
            type(declared) is not type(effective) or declared != effective
        ):
            raise RuntimeError(
                f'Config constructor default for {arg.arg} disagrees with the option schema'
            )
    annotations_source.__annotations__ = annotations
    resolved = inspect.get_annotations(
        annotations_source, globals=vars(_config), eval_str=True
    )
    for name, option in options.items():
        annotation = resolved[name]
        if option.metadata.cli_choices is not None and (
            get_origin(annotation) is not Literal
            or get_args(annotation) != option.metadata.cli_choices
        ):
            raise RuntimeError(
                f'Config constructor and --help disagree on accepted values for {name}'
            )
    return resolved


def python_input_type(option: ConfigOption) -> Any:
    return _python_inputs()[option.name]


def python_constructor_description() -> str:
    _python_inputs()
    return '`Config(...)` takes keyword-only options.'
